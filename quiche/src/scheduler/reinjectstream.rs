use std::{
    collections::{BinaryHeap, HashMap},
    time::{Duration, Instant},
};

use itertools::Itertools;

use crate::{
    frame,
    scheduler::{DataToken, RangeSet},
    Error,
};

#[derive(Debug, Default)]
pub struct ReinjectStream {
    stream_id: Option<u64>,
    // Maps path ids to previous check
    path_prev_check: HashMap<usize, Instant>,

    path_sent: HashMap<usize, RangeSet>,

    inflight: BinaryHeap<InflightFrame>,
}

#[derive(Debug)]
struct InflightFrame {
    check_time: Instant,
    off: u64,
    len: usize,
}

impl Ord for InflightFrame {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.check_time.cmp(&other.check_time).reverse()
    }
}

impl PartialOrd for InflightFrame {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for InflightFrame {
    fn eq(&self, other: &Self) -> bool {
        self.check_time == other.check_time
    }
}

impl Eq for InflightFrame {}

impl ReinjectStream {
    pub fn new(stream_id: u64) -> Self {
        Self {
            stream_id: Some(stream_id),
            path_prev_check: HashMap::new(),
            path_sent: Default::default(),
            inflight: BinaryHeap::new(),
        }
    }
}

impl super::FrameScheduler for ReinjectStream {
    fn schedule(
        &mut self, state: &mut crate::scheduler::MPConnState,
    ) -> crate::Result<()> {
        let target_stream_id = self.stream_id.ok_or(Error::Done)?;
        let stream = state.streams.get(&target_stream_id).ok_or(Error::Done)?;
        let ordered_pids: Vec<_> = state
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt)
            .map(|(pid, _)| *pid)
            .collect();
        let default_prev_sent = Instant::now() - Duration::from_secs(1);

        // Find STREAM frames of the tracked stream that are newly in-flight
        let newly_inflight: Vec<_> = state
            .paths
            .iter()
            .flat_map(|(pid, p)| {
                let prev_sent =
                    self.path_prev_check.get(pid).unwrap_or(&default_prev_sent);
                let iter = p
                    .inflight_rev()
                    .take_while(move |f| {
                        let res = f.time_sent > *prev_sent;
                        res
                    })
                    .filter_map(move |f| match &f.frame {
                        frame::Frame::StreamHeader {
                            stream_id,
                            offset,
                            length,
                            ..
                        } if target_stream_id == *stream_id => {
                            let check_time = f.time_sent + p.rtt + p.rttvar * 4;
                            Some((
                                *pid,
                                f.time_sent,
                                InflightFrame {
                                    check_time,
                                    off: *offset,
                                    len: *length,
                                },
                            ))
                        },
                        _ => None,
                    });

                iter
            })
            .collect();

        // Update state with newly in-flight frames
        for (pid, time_sent, element) in newly_inflight {
            // Track which stream ranges have been sent on this stream
            let path_sent = self.path_sent.entry(pid).or_default();
            path_sent.insert(element.off, element.off + element.len as u64);

            self.inflight.push(element);

            let entry = self.path_prev_check.entry(pid).or_insert(time_sent);
            if time_sent > *entry {
                *entry = time_sent;
            }
        }

        let now = Instant::now();
        let acked = stream.acked();
        while let Some(InflightFrame {
            check_time,
            off,
            len,
        }) = self.inflight.pop()
        {
            if check_time > now {
                self.inflight.push(InflightFrame {
                    check_time,
                    off,
                    len,
                });
                break;
            }

            // The frame should have been ACKed and should be reinjected now
            let frame_end = off + len as u64;
            let reinject = !acked.contains_range(off, frame_end);

            if reinject {
                let mut should_be_retried = false;
                for pid in &ordered_pids {
                    let path_sent = self.path_sent.entry(*pid).or_default();
                    let contains =
                        path_sent.contains_range(off, off + len as u64);
                    let cwnd_av = state.paths.get(pid).unwrap().cwnd_av > len;
                    if !contains && cwnd_av {
                        // Immediately mark as sent on this path to avoid multiple reinjections
                        // of the same range before it actually becomes in-flight.
                        path_sent.insert(off, off + len as u64);

                        let token = DataToken::Stream {
                            sid: Some(target_stream_id),
                            len: Some(len),
                            off: Some(off),
                            epoch: 0,
                        };
                        // TODO: prepend token
                        state.adjust_state(*pid, &token).unwrap();
                        state
                            .paths
                            .get_mut(pid)
                            .unwrap()
                            .data_queue
                            .push_front(token);
                        trace!("ReinjectStream-{target_stream_id}: do reinject {off}+{len}B on P{pid}, acked={:?}", acked.ranges());
                        should_be_retried = false;
                        break;
                    } else if !contains && !cwnd_av {
                        should_be_retried = true;
                    }
                }
                if should_be_retried {
                    self.inflight.push(InflightFrame {
                        check_time,
                        off,
                        len,
                    });
                    trace!("ReinjectStream-{target_stream_id}: could not reinject {off}+{len}B, requeue");
                    break;
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::FrameScheduler;

    #[test]
    fn test_reinjectstream_schedule_empty() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        let mut scheduler = ReinjectStream::new(0);
        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);

        // Should return Error::Done because stream 0 is not yet active/known to the state
        // (streams are added to state.streams if they are "opened but unfinished")
        assert_eq!(scheduler.schedule(&mut state), Err(crate::Error::Done));
    }

    #[test]
    fn test_reinjectstream_tracking() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();

        let stream_id = 0;
        let mut scheduler = ReinjectStream::new(stream_id);

        // Send data
        pipe.client.stream_send(stream_id, b"hello", false).unwrap();

        // Make it in-flight
        let mut out = [0u8; 1500];
        let _ = pipe.client.send(&mut out).unwrap();

        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // Should have 1 frame in the wheel
        assert_eq!(scheduler.inflight.len(), 1);

        // Second call should not add it again
        assert_eq!(scheduler.schedule(&mut state), Ok(()));
        assert_eq!(scheduler.inflight.len(), 1);
    }

    #[test]
    fn test_reinjectstream_reinjection() {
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
        config.set_initial_max_data(10000);
        config.set_initial_max_stream_data_bidi_local(10000);
        config.set_initial_max_stream_data_bidi_remote(10000);
        config.set_initial_max_streams_bidi(2);
        config.set_multipath(true);

        let mut pipe = crate::testing::Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        // Provide more CIDs to both sides to allow probing new paths
        let mut scid_bytes = [0; 16];
        crate::rand::rand_bytes(&mut scid_bytes);
        let scid = crate::ConnectionId::from_ref(&scid_bytes);
        pipe.client.new_source_cid(&scid, 0, false).unwrap();

        crate::rand::rand_bytes(&mut scid_bytes);
        let scid = crate::ConnectionId::from_ref(&scid_bytes);
        pipe.server.new_source_cid(&scid, 0, false).unwrap();
        pipe.advance().unwrap();

        let client_addr_2 = "127.0.0.1:5678".parse().unwrap();
        let server_addr = crate::testing::Pipe::server_addr();

        // Add second path
        pipe.client.probe_path(client_addr_2, server_addr).unwrap();
        pipe.advance().unwrap();

        let stream_id = 0;
        let mut scheduler = ReinjectStream::new(stream_id);

        // 1. Send data on path 0
        pipe.client.stream_send(stream_id, b"hello", false).unwrap();
        let mut out = [0u8; 1500];
        let (_len, _) = pipe.client.send(&mut out).unwrap();

        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);

        // Ensure path 1 has some cwnd and stable RTT for testing
        for p in state.paths.values_mut() {
            p.rtt = std::time::Duration::from_millis(100);
            p.rttvar = std::time::Duration::from_millis(0);
            if p.id == 1 {
                p.cwnd_av = 1000;
            }
        }

        // Track the frame
        assert_eq!(scheduler.schedule(&mut state), Ok(()));
        assert_eq!(scheduler.inflight.len(), 1);

        // 2. Wait for timeout (check_time = time_sent + 100ms)
        std::thread::sleep(std::time::Duration::from_millis(200));

        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // Wheel should be empty now
        assert_eq!(
            scheduler.inflight.len(),
            0,
            "Wheel should be empty after reinjection"
        );

        // Path 1 should have a token in its data_queue
        let p1_state = state.paths.get(&1).unwrap();
        assert_eq!(p1_state.data_queue.len(), 1);
        match p1_state.data_queue.front() {
            Some(crate::scheduler::DataToken::Stream {
                sid, off, len, ..
            }) => {
                assert_eq!(*sid, Some(stream_id));
                assert_eq!(*off, Some(0));
                assert_eq!(*len, Some(5));
            },
            _ => panic!("Expected Stream token"),
        }
    }

    #[test]
    fn test_reinjectstream_no_reinjection_after_ack() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();

        let stream_id = 0;
        let mut scheduler = ReinjectStream::new(stream_id);

        // 1. Send data on path 0
        pipe.client.stream_send(stream_id, b"hello", false).unwrap();
        let mut out = [0u8; 1500];
        let (len, _) = pipe.client.send(&mut out).unwrap();

        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // 2. Server ACKs the data
        let recv_info = crate::RecvInfo {
            from: crate::testing::Pipe::client_addr(),
            to: crate::testing::Pipe::server_addr(),
        };
        pipe.server.recv(&mut out[..len], recv_info).unwrap();
        let (len_ack, _) = pipe.server.send(&mut out).unwrap();

        let recv_info = crate::RecvInfo {
            from: crate::testing::Pipe::server_addr(),
            to: crate::testing::Pipe::client_addr(),
        };
        pipe.client.recv(&mut out[..len_ack], recv_info).unwrap();

        // Now stream 0 offset 0-5 is ACKed.

        // 3. Wait and schedule
        std::thread::sleep(std::time::Duration::from_millis(20));

        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // Wheel should be empty, and NO token should be in any data_queue
        assert_eq!(scheduler.inflight.len(), 0);
        for p in state.paths.values() {
            assert!(
                p.data_queue.is_empty(),
                "Path {} data_queue should be empty",
                p.id
            );
        }
    }
}
