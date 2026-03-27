use std::{net::SocketAddr, time::Duration};

use itertools::Itertools;

use crate::{
    packet::Epoch, path::Path, scheduler::DataToken, Connection, Error,
    SendInstructions,
};

const IDLE_PROBE_TIMEOUT: Duration = Duration::from_millis(100);
const DUP_ACK: bool = false;

#[derive(Debug, Default)]
pub struct MinRTT {}

impl super::PacketScheduler for MinRTT {
    fn get_best_path(
        &mut self, conn: &mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = super::get_probing_path(conn) {
            log::debug!("MinRTT: probe path {}", pid);
            // self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((
                p.local_addr(),
                p.peer_addr(),
                SendInstructions::all(),
            ));
        }

        if let Some(p) = super::probe_idle_paths(conn, IDLE_PROBE_TIMEOUT) {
            // self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_path = packet_get_best_path(conn);
        let acks_path = super::get_path_with_queued_acks(conn);

        let (pid, path, instr) = match (best_path, acks_path) {
            (Some((best_pid, _)), Some((acks_pid, p))) => {
                if best_pid == acks_pid {
                    (acks_pid, Some(p), SendInstructions::all())
                } else {
                    (acks_pid, Some(p), SendInstructions::only_acks())
                }
            },

            (Some((pid, p)), None) => (pid, Some(p), SendInstructions::all()),

            (None, Some((pid, p))) => {
                (pid, Some(p), SendInstructions::only_acks())
            },

            _ => (0, None, SendInstructions::all()),
        };

        if path.is_some() {
            // self.decisions[pid] += 1;
        }

        if log_enabled!(log::Level::Debug) {
            let best_pid = best_path.map(|(pid, _)| pid);
            let acks_pid = acks_path.map(|(pid, _)| pid);
            let decision = if path.is_some() {
                format!("{} {:?}", pid, instr)
            } else {
                "None".to_string()
            };
            log::debug!(
                "MinRTT: select P{} (best={:?} acks={:?})",
                decision,
                best_pid,
                acks_pid
            );
        }

        path.map(|p: &Path| (p.local_addr(), p.peer_addr(), instr))
    }

    fn pop_scheduling_decisions(&mut self) -> super::SchedulingDecisions {
        todo!()
    }
}

fn packet_get_best_path(conn: &Connection) -> Option<(usize, &Path)> {
    let mut consider_standby = false;
    loop {
        let next_dgram_len = conn.dgram_send_queue.peek_front_len();
        let min_cwnd = match (next_dgram_len, consider_standby) {
            // Usual overhead: 40 = 21 (QUIC header) + 3 (packet number) + 16 (crypto overhead)
            (Some(v), false) => v + 21 + 4 + 16 + 10,
            // Shouldn't this be higher since no valid packet can be constructed with this?
            // What impact does this have on "is_app_limited"?
            _ => 1,
        };
        log::trace!(
            "MinRTT: dgram_send_queue={}, min_cwnd={}",
            conn.dgram_send_queue_len(),
            min_cwnd
        );
        if let Some(p) = conn
            .paths
            .iter()
            .filter(|(id, p)| {
                log::trace!(
                    "path={} rtt={} cwnd={}/{} active={}, pto={}, lost_queued={}",
                    id,
                    p.recovery.rtt().as_millis(),
                    p.recovery.cwnd_available(),
                    p.recovery.cwnd(),
                    p.active(),
                    p.recovery.pto_count,
                    !p.recovery.lost[Epoch::Application].is_empty(),
                );
                (consider_standby || !p.is_standby())
                && p.active()
                && p.recovery.cwnd_available() >= min_cwnd
                // Don't send on PTOed paths unless loss probes are queued (that will be reinjected by send_single)
                && (p.recovery.pto_count == 0 || p.recovery.cwnd_available() == usize::MAX)
            })
            // Lowest-latency first.
            .min_by_key(|(_, p)| p.recovery.rtt())
        {
            return Some(p);
        }
        if consider_standby || !conn.paths.consider_standby_paths() {
            return None;
        } else {
            consider_standby = true;
        }
    }
}

impl super::FrameScheduler for MinRTT {
    fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
        // let mut ordered_paths: Vec<(usize, usize, Duration)> = state
        let mut ordered_paths: Vec<_> = state
            .paths
            .iter_mut()
            .sorted_by_key(|(_, p)| p.rtt)
            .collect();

        if ordered_paths.is_empty() {
            return Err(Error::Done);
        }

        // Schedule control frames on the fastest path
        ordered_paths
            .first_mut()
            .unwrap()
            .1
            .control_queue
            .append(&mut state.common_control_frames);

        let mut epoch = 0;
        for (_, path) in ordered_paths.iter_mut() {
            if path.cwnd_av == 0 {
                continue;
            }
            // TODO: reenable datagram support

            // Send as much data as possible from the highest-priority streams
            // on the paths in increasing order of RTT
            let token = DataToken::Stream {
                sid: None,
                off: None,
                len: Some(usize::MAX),
                epoch,
            };

            path.data_queue.push_back(token);
            epoch += 1;
        }

        Ok(())
    }
}

impl super::SimulatedPacketScheduler for MinRTT {
    fn next_path(
        &mut self, state: &mut super::MPConnState, epoch: usize,
    ) -> crate::Result<(usize, DataToken)> {
        let sid = state.highest_prio_stream();

        let control_frames_zero_size = state.control_frames_zero_size();

        if let Some((pid, path)) = state
            .paths
            .iter_mut()
            .filter(|(_, p)| p.cwnd_av > 0)
            .min_by(|(_, a), (_, b)| a.rtt.partial_cmp(&b.rtt).unwrap())
        {
            // Send all control frames on the fastest path
            path.control_queue.append(&mut state.common_control_frames);

            if let Some(sid) = sid {
                let token = DataToken::Stream {
                    sid: Some(sid),
                    len: Some(path.cwnd_av),
                    off: None,
                    epoch,
                };
                Ok((*pid, token))
            } else {
                Err(Error::Done)
            }
        } else if let Some((_, path)) = state
            .paths
            .iter_mut()
            .min_by(|(_, a), (_, b)| a.rtt.partial_cmp(&b.rtt).unwrap())
        {
            if control_frames_zero_size {
                path.control_queue.append(&mut state.common_control_frames);
            }

            Err(Error::Done)
        } else {
            Err(Error::Done)
        }
    }
}
