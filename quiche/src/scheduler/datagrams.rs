//! The scheduler's view of the DATAGRAM send queue, and how a DATAGRAM token
//! takes datagrams from it.

use std::collections::HashMap;
use std::convert::TryInto;

use itertools::Itertools;

use crate::dgram::DatagramQueue;
use crate::dgram::DatagramQueueElem;
use crate::frame::Frame;

use super::AckedDgrams;
use super::DataToken;
use super::MPConnState;
use super::MPPath;
use super::TokenQueue;

/// Scheduler view of the DATAGRAM send queue.
#[derive(Clone, Debug, Default)]
pub struct MPDatagrams {
    count: usize,
    bytes: usize,
    flow_bytes: HashMap<u64, usize>,
    front_id: Option<u64>,
    next_id: u64,
}

impl MPDatagrams {
    pub(crate) fn new(queue: &DatagramQueue) -> Self {
        Self {
            count: queue.len(),
            bytes: queue.byte_size(),
            flow_bytes: queue.flow_byte_sizes.clone().unwrap_or_default(),
            front_id: queue.iter().next().map(|d| d.id),
            next_id: queue.next_id(),
        }
    }

    /// Returns the number of datagrams waiting to be sent.
    pub fn count(&self) -> usize {
        self.count
    }

    /// Returns the bytes waiting to be sent.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Returns the bytes waiting to be sent, per flow.
    pub fn flow_bytes(&self) -> &HashMap<u64, usize> {
        &self.flow_bytes
    }

    /// Returns the id of the oldest datagram waiting to be sent.
    pub fn front_id(&self) -> Option<u64> {
        self.front_id
    }

    /// Returns the id the next queued datagram gets.
    pub fn next_id(&self) -> u64 {
        self.next_id
    }
}

/// Iterates in id order over the datagrams a token bookmarked at `id` can send: those held from `id` on, without the acknowledged ones if `acked` is `Skip`.
fn sendable_from(
    queue: &DatagramQueue, id: u64, acked: AckedDgrams,
) -> impl Iterator<Item = &DatagramQueueElem> {
    queue
        .held_from(id)
        .filter(move |d| acked == AckedDgrams::Send || !d.acked)
}

/// Returns the id and length of the datagram a `Dgram { id, count, acked }` token sends next.
pub(crate) fn next_datagram(
    queue: &DatagramQueue, id: Option<u64>, count: Option<u64>,
    acked: AckedDgrams,
) -> Option<(u64, usize)> {
    if count == Some(0) {
        return None;
    }
    let d = match id {
        None => queue.iter().next(),
        Some(id) => sendable_from(queue, id, acked)
            .next()
            .filter(|d| d.id < range_end(id, count)),
    }?;
    Some((d.id, d.data.len()))
}

/// Returns what is left of a `Dgram { id, count, acked }` token once it sent or skipped datagram `sent`.
pub(crate) fn after_send(
    id: Option<u64>, count: Option<u64>, acked: AckedDgrams, sent: u64,
) -> Option<DataToken> {
    let count = count?;
    let remaining = match id {
        None => count.saturating_sub(1),
        Some(id) => range_end(id, Some(count)).saturating_sub(sent + 1),
    };
    (remaining > 0).then(|| DataToken::Dgram {
        id: id.map(|_| sent + 1),
        count: Some(remaining),
        acked,
    })
}

/// Returns whether a `Dgram { id, count }` token that found no datagram can find one once more are queued.
pub(crate) fn may_find_later(
    id: Option<u64>, count: Option<u64>, next_id: u64,
) -> bool {
    match (id, count) {
        (_, Some(0)) | (None, None) => false,
        (None, Some(_)) => true,
        (Some(id), count) => range_end(id, count) > next_id,
    }
}

/// Returns the bytes of the DATAGRAM frames a `Dgram { id, count, acked }` token would send now.
pub(crate) fn token_cost(
    queue: &DatagramQueue, id: Option<u64>, count: Option<u64>,
    acked: AckedDgrams,
) -> usize {
    let frame_len = |d: &DatagramQueueElem| {
        Frame::DatagramHeader {
            length: d.data.len(),
            id: None,
        }
        .wire_len()
    };
    match id {
        None => queue
            .iter()
            .take(count.unwrap_or(1).try_into().unwrap_or(usize::MAX))
            .map(frame_len)
            .sum(),
        Some(id) => sendable_from(queue, id, acked)
            .take_while(|d| d.id < range_end(id, count))
            .map(frame_len)
            .sum(),
    }
}

/// The level of standing DATAGRAM tokens (level 0 is left for interventions).
pub(crate) const STANDING_LEVEL: usize = 1;

/// Returns whether `path` holds a DATAGRAM token.
pub(crate) fn has_dgram_token(path: &MPPath) -> bool {
    path.token_queue.levels().into_iter().any(|level| {
        path.token_queue
            .iter_level(level)
            .map_or(false, |mut tokens| {
                tokens.any(|(_, token)| matches!(token, DataToken::Dgram { .. }))
            })
    })
}

/// Returns the lowest bookmark among the DATAGRAM tokens in `token_queues` that send acknowledged datagrams, or `None` if there is none.
pub(crate) fn lowest_send_bookmark<'a>(
    token_queues: impl Iterator<Item = &'a TokenQueue>,
) -> Option<u64> {
    token_queues
        .flat_map(|queue| {
            queue.levels().into_iter().flat_map(move |level| {
                queue.iter_level(level).into_iter().flatten()
            })
        })
        .filter_map(|(_, token)| match token {
            DataToken::Dgram {
                id: Some(id),
                acked: AckedDgrams::Send,
                ..
            } => Some(*id),
            _ => None,
        })
        .min()
}

/// Gives every path without a DATAGRAM token a standing one, bookmarked at the oldest datagram still waiting, which does `acked` with datagrams the peer has already acknowledged.
pub(crate) fn push_standing_dgram_tokens(
    state: &mut MPConnState, acked: AckedDgrams,
) -> crate::Result<()> {
    let start = state
        .datagrams
        .front_id()
        .unwrap_or_else(|| state.datagrams.next_id());
    let pids: Vec<usize> = state
        .paths
        .iter()
        .filter(|(_, path)| !has_dgram_token(path))
        .map(|(pid, _)| *pid)
        .collect();
    for pid in pids {
        let token = DataToken::Dgram {
            id: Some(start),
            count: Some(u64::MAX),
            acked,
        };
        state.push_back_token(pid, STANDING_LEVEL, token)?;
    }

    Ok(())
}

/// Appends the unassigned control frames to path `pid` if it exists, or else to the fastest path with congestion window left (or the fastest path).
pub(crate) fn assign_control_frames(state: &mut MPConnState, pid: Option<usize>) {
    let target = match pid {
        Some(pid) if state.paths.contains_key(&pid) => Some(pid),
        _ => state
            .paths
            .iter()
            .sorted_by_key(|(_, p)| (p.cwnd_available() <= 0, p.rtt()))
            .map(|(pid, _)| *pid)
            .next(),
    };
    if let Some(pid) = target {
        state
            .paths
            .get_mut(&pid)
            .unwrap()
            .control_queue
            .append(&mut state.unassigned_control_frames);
    }
}

fn range_end(id: u64, count: Option<u64>) -> u64 {
    id.saturating_add(count.unwrap_or(1))
}

#[cfg(test)]
pub(crate) mod testing {
    use std::net::SocketAddr;

    use crate::scheduler::SchedulerImpl;
    use crate::testing::Pipe;

    /// Returns the local and peer address of the client's second path.
    pub fn second_path() -> (SocketAddr, SocketAddr) {
        ("127.0.0.1:5678".parse().unwrap(), Pipe::server_addr())
    }

    /// Returns a `DgramPath` scheduler for path `pid`, which also takes every control frame.
    pub fn dgram_path(pid: usize) -> [SchedulerImpl; 1] {
        [SchedulerImpl::Frame(Box::new(
            crate::scheduler::dgrampath::DgramPath::new(pid),
        ))]
    }

    /// Returns a client and server with two active paths and DATAGRAMs on.
    pub fn two_path_pipe() -> Pipe {
        let mut config = crate::Config::new(crate::PROTOCOL_VERSION).unwrap();
        config
            .load_cert_chain_from_pem_file("examples/cert.crt")
            .unwrap();
        config
            .load_priv_key_from_pem_file("examples/cert.key")
            .unwrap();
        config
            .set_application_protos(&[b"proto1", b"proto2"])
            .unwrap();
        config.verify_peer(false);
        config.set_active_connection_id_limit(3);
        config.enable_dgram(true, 100, 100);
        config.set_multipath(true);

        let mut pipe = Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        let mut scid = [0; 16];
        crate::rand::rand_bytes(&mut scid);
        let scid = crate::ConnectionId::from_ref(&scid);
        pipe.client.new_source_cid(&scid, 1, false).unwrap();
        let mut scid = [0; 16];
        crate::rand::rand_bytes(&mut scid);
        let scid = crate::ConnectionId::from_ref(&scid);
        pipe.server.new_source_cid(&scid, 1, false).unwrap();
        pipe.advance().unwrap();

        let (local, peer) = second_path();
        pipe.client.probe_path(local, peer).unwrap();
        pipe.advance().unwrap();
        pipe.client.set_active(local, peer, true).unwrap();
        // As quicheperf's server does once a new path is validated.
        pipe.server.set_active(peer, local, true).unwrap();
        pipe.advance().unwrap();
        pipe
    }

    /// Queues `n` datagrams of 100 bytes on the client.
    pub fn queue_datagrams(pipe: &mut Pipe, n: u8) {
        for i in 0..n {
            pipe.client.dgram_send(&[i; 100]).unwrap();
        }
    }

    /// Sets the client's status of the second path, without telling the server.
    pub fn set_second_path_status(pipe: &mut Pipe, status: crate::PathStatus) {
        let (local, peer) = second_path();
        pipe.client
            .set_path_status(local, peer, status, false)
            .unwrap();
    }

    /// Sets the status of the client's second path and announces it to the server, as quicheperf's `--status` does.
    pub fn announce_second_path_status(
        pipe: &mut Pipe, status: crate::PathStatus,
    ) {
        let (local, peer) = second_path();
        pipe.client
            .set_path_status(local, peer, status, true)
            .unwrap();
    }

    /// Abandons the client's second path.
    pub fn abandon_second_path(pipe: &mut Pipe) {
        let (local, peer) = second_path();
        pipe.client
            .abandon_path(local, peer, 0, b"gone".to_vec())
            .unwrap();
    }

    /// Runs the client's schedulers and sends on every path until none has more, as quicheperf does, delivering each packet to the server.
    pub fn send_round(pipe: &mut Pipe, schedulers: &mut [SchedulerImpl]) {
        pipe.client.run_frame_schedulers(schedulers).unwrap();
        let mut out = [0; 1500];
        for _ in 0..1000 {
            let pid = match pipe.client.frame_scheduler_send_path_id() {
                Ok((pid, ..)) => pid,
                Err(_) => return,
            };
            match pipe.client.frame_scheduler_send(&mut out, pid) {
                Ok((len, info)) => {
                    let info = crate::RecvInfo {
                        from: info.from,
                        to: info.to,
                    };
                    pipe.server.recv(&mut out[..len], info).unwrap();
                },
                Err(crate::Error::Done) => (),
                Err(e) => panic!("frame_scheduler_send failed: {:?}", e),
            }
        }
        panic!("the send loop did not end");
    }

    /// Returns the datagrams the client sent on each path, by path id.
    pub fn sent_per_path(pipe: &Pipe) -> Vec<usize> {
        pipe.client.path_stats().map(|s| s.dgram_sent).collect()
    }

    /// Returns the number of datagrams the server received.
    pub fn received(pipe: &mut Pipe) -> usize {
        let mut buf = [0; 1500];
        std::iter::from_fn(|| pipe.server.dgram_recv(&mut buf).ok()).count()
    }
}

#[cfg(test)]
mod tests {
    use super::testing::two_path_pipe;
    use super::*;
    use crate::scheduler::MPConnState;

    #[test]
    fn token_after_send() {
        let skip = AckedDgrams::Skip;
        let token =
            |id, count, acked| Some(DataToken::Dgram { id, count, acked });

        assert_eq!(after_send(None, None, skip, 4), None);
        assert_eq!(
            after_send(None, Some(3), skip, 4),
            token(None, Some(2), skip)
        );
        assert_eq!(after_send(None, Some(1), skip, 4), None);
        assert_eq!(after_send(Some(2), None, skip, 2), None);
        assert_eq!(
            after_send(Some(2), Some(5), skip, 4),
            token(Some(5), Some(2), skip)
        );
        assert_eq!(
            after_send(Some(2), Some(u64::MAX), skip, 4),
            token(Some(5), Some(u64::MAX - 5), skip)
        );

        // A `Send` token stays `Send` when it is requeued.
        let send = AckedDgrams::Send;
        assert_eq!(
            after_send(Some(2), Some(u64::MAX), send, 4),
            token(Some(5), Some(u64::MAX - 5), send)
        );
    }

    #[test]
    fn view_and_cost_follow_the_queue() {
        let mut pipe = two_path_pipe();
        pipe.client.dgram_send_to_flow(&[0; 100], 7).unwrap();
        pipe.client.dgram_send_to_flow(&[0; 50], 8).unwrap();

        let mut state = MPConnState::new(&mut pipe.client);
        assert_eq!(state.datagrams.count(), 2);
        assert_eq!(state.datagrams.bytes(), 150);
        assert_eq!(state.datagrams.flow_bytes().get(&7), Some(&100));
        assert_eq!(state.datagrams.front_id(), Some(0));
        assert_eq!(state.datagrams.next_id(), 2);

        let pid = *state.paths.keys().next().unwrap();
        let before = state.paths[&pid].cwnd_available();
        let token = DataToken::Dgram {
            id: None,
            count: Some(u64::MAX),
            acked: AckedDgrams::Skip,
        };
        let after = state.push_back_token(pid, 1, token).unwrap();
        assert_eq!(before - after, 103 + 53);
    }
}
