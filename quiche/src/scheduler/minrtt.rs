use std::{collections::HashSet, net::SocketAddr, time::Duration};

use itertools::Itertools;

use crate::{
    packet::Epoch, path::Path, scheduler::DataToken, Connection, Error,
    SendInstructions,
};

const IDLE_PROBE_TIMEOUT: Duration = Duration::from_millis(100);
// const DUP_ACK: bool = false;

#[derive(Debug, Default)]
pub struct MinRTT {
    known_streams: HashSet<u64>,
    pid_order: Vec<usize>,
}

impl super::PacketScheduler for MinRTT {
    fn get_best_path(
        &mut self, conn: &mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        let timer = match conn.timestamp_log {
            Some(_) => Some(std::time::Instant::now()),
            None => None,
        };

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

        let return_value =
            path.map(|p: &Path| (p.local_addr(), p.peer_addr(), instr));

        if let Some(start_time) = timer {
            conn.log_timestamp_values(
                start_time.elapsed(),
                String::from("get_best_path()"),
                std::time::SystemTime::now(),
            );
        }

        return_value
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

/// A frame scheduler that prioritizes paths with the lowest RTT.
///
/// When scheduling, this implementation populates the token queues for *all*
/// available paths. The paths are ordered from lowest to highest RTT.
///
/// For each path in that order, it iterates through all stream priority groups
/// (from high priority to low) and assigns data tokens for all streams to the
/// path's queue. The level for these tokens is incremented for each priority
/// group and for each path.
///
/// The result is that for any given stream, the data token on the fastest path
/// will have the lowest (earliest) level. For a given path, streams with higher
/// priority (a lower priority value) will have lower levels than streams with
/// lower priority.
impl super::FrameScheduler for MinRTT {
    fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
        let ordered_pids: Vec<_> = state
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt())
            .map(|(pid, p)| (*pid, p.cwnd_available() > 0))
            .collect();

        if ordered_pids.is_empty() {
            return Err(Error::Done);
        }

        // Schedule control frames on the fastest path that has cwnd available
        // (or on the fastest path)
        let no_path_has_cwnd =
            !ordered_pids.iter().any(|(_, cwnd_av)| *cwnd_av);
        for (pid, cwnd_av) in ordered_pids.iter() {
            // Send the control frames on the path with free cwnd or one the fastest path.
            if *cwnd_av || no_path_has_cwnd {
                state
                    .paths
                    .get_mut(pid)
                    .unwrap()
                    .control_queue
                    .append(&mut state.unassigned_control_frames);
                break;
            }
        }

        let new_path = ordered_pids.len() != self.pid_order.len();

        let rtt_order_changed = ordered_pids
            .iter()
            .map(|(pid, _)| *pid)
            .zip(self.pid_order.iter())
            .any(|(pid_a, pid_b)| pid_a != *pid_b);

        let stream_ids: HashSet<_> = state.streams.keys().copied().collect();
        let streams_unchanged = self.known_streams.is_superset(&stream_ids);

        if streams_unchanged && !new_path && !rtt_order_changed {
            return Ok(());
        }

        // TODO: check how much work it is to inject the new stream
        // (closed streams are automatically garbage-collected)
        // Also, use data_tree.move_level

        // let new_stream = stream_ids
        trace!("MinRTT: recalculate schedule streams_unchanged={streams_unchanged} new_path={new_path} rtt_order_changed={rtt_order_changed}");

        self.pid_order =
            ordered_pids.iter().map(|(pid, _)| pid).copied().collect();

        state.clear_token_queue();

        let mut level = 0;
        for (pid, _) in ordered_pids.iter() {
            for (_, streams) in state
                .stream_priority_groups()
                .into_iter()
                .sorted_by_key(|(prio, _)| *prio)
            {
                level += 1;
                for stream in streams.iter() {
                    let token = DataToken::Stream {
                        stream_id: stream.id(),
                        offset: None,
                        length: Some(u64::MAX), // Send until the stream is finished
                    };
                    // Returns new estimated cwnd
                    state.push_back_token(*pid, level, token)?;
                    self.known_streams.insert(stream.id());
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
    use crate::scheduler::connstate::TokenQueue;
    use crate::testing::Pipe;
    use std::time::Duration;

    fn make_test_config() -> crate::Config {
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
        config.set_active_connection_id_limit(3); // >=2 for probing a 2nd path
        config.set_initial_max_data(100_000);
        config.set_initial_max_stream_data_bidi_local(100_000);
        config.set_initial_max_stream_data_bidi_remote(100_000);
        config.set_initial_max_streams_bidi(4);
        config
    }

    fn collect_stream_ids(tree: &TokenQueue) -> Vec<u64> {
        let mut tree = tree.clone();
        let mut ids = Vec::new();
        while let Some((_, tok)) = tree.pop_front() {
            if let DataToken::Stream { stream_id, .. } = tok {
                ids.push(stream_id);
            }
        }
        ids
    }

    fn collect_tokens(tree: &TokenQueue) -> Vec<(usize, DataToken)> {
        let mut tree = tree.clone();
        let mut tokens = Vec::new();
        while let Some((level, tok)) = tree.pop_front() {
            tokens.push((level, tok));
        }
        tokens
    }

    #[test]
    fn test_minrtt_schedule_single_path() {
        let mut config = make_test_config();
        let mut pipe = Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        pipe.client.stream_send(0, &[0u8; 10_000], false).unwrap();

        let mut scheduler = MinRTT::default();
        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        let path = state.paths.values().next().unwrap();
        assert!(!path.token_queue.levels().is_empty());
        assert!(scheduler.known_streams.contains(&0));
        assert_eq!(scheduler.pid_order.len(), 1);
    }

    #[test_log::test]
    fn test_minrtt_schedule_priority_groups() {
        let mut config = make_test_config();
        let mut pipe = Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        // Stream 0, default priority (127)
        pipe.client.stream_send(0, &[0u8; 1000], false).unwrap();
        // Stream 4, higher priority (100), not incremental
        pipe.client.stream_priority(4, 100, false).unwrap();
        pipe.client.stream_send(4, &[0u8; 1000], false).unwrap();

        let mut scheduler = MinRTT::default();
        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        let path = state.paths.values().next().unwrap();
        let tokens = collect_tokens(&path.token_queue);

        // MinRTT assigns levels based on priority groups. Lower priority value = higher prio.
        // So stream 4 (prio 100) should be in an earlier level than stream 0 (prio 127).
        let stream4_token = tokens
            .iter()
            .find(|(_, t)| matches!(t, DataToken::Stream { stream_id: 4, .. }))
            .unwrap();
        let stream0_token = tokens
            .iter()
            .find(|(_, t)| matches!(t, DataToken::Stream { stream_id: 0, .. }))
            .unwrap();

        assert!(
            stream4_token.0 < stream0_token.0,
            "Higher priority stream should have smaller level",
        );

        assert!(scheduler.known_streams.contains(&0));
        assert!(scheduler.known_streams.contains(&4));
    }

    #[test]
    fn test_minrtt_schedule_new_stream_invalidation() {
        let mut config = make_test_config();
        let mut pipe = Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        pipe.client.stream_send(0, &[0u8; 1000], false).unwrap();

        let mut scheduler = MinRTT::default();
        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);
        scheduler.schedule(&mut state).unwrap();

        let path = state.paths.values().next().unwrap();
        let stream_ids1 = collect_stream_ids(&path.token_queue);
        assert_eq!(stream_ids1, vec![0]);
        assert_eq!(scheduler.known_streams, [0].iter().cloned().collect());

        // The schedule should not change if nothing changes
        let mut state2 = crate::scheduler::MPConnState::new(&mut pipe.client);
        scheduler.schedule(&mut state2).unwrap();
        assert!(
            state2
                .paths
                .values()
                .next()
                .unwrap()
                .token_queue
                .levels()
                .is_empty(),
            "Schedule should not be recalculated"
        );

        // Open a new stream
        pipe.client.stream_send(4, &[0u8; 1000], false).unwrap();
        let mut state3 = crate::scheduler::MPConnState::new(&mut pipe.client);
        scheduler.schedule(&mut state3).unwrap();

        let path3 = state3.paths.values().next().unwrap();
        let stream_ids3 = collect_stream_ids(&path3.token_queue);

        // The schedule is fully recalculated, so it should contain both.
        assert!(stream_ids3.contains(&0));
        assert!(stream_ids3.contains(&4));
        assert!(scheduler.known_streams.contains(&0));
        assert!(scheduler.known_streams.contains(&4));
    }

    #[test]
    fn test_minrtt_schedule_rtt_change_invalidation() {
        let mut config = make_test_config();
        config.set_multipath(true);
        let mut pipe = crate::testing::Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        // Issue a second CID on each side so probing has identifiers to use.
        let mut scid_bytes = [0; 16];
        crate::rand::rand_bytes(&mut scid_bytes);
        pipe.client
            .new_source_cid(&crate::ConnectionId::from_ref(&scid_bytes), 1, false)
            .unwrap();
        crate::rand::rand_bytes(&mut scid_bytes);
        pipe.server
            .new_source_cid(&crate::ConnectionId::from_ref(&scid_bytes), 1, false)
            .unwrap();
        pipe.advance().unwrap();

        let server_addr = crate::testing::Pipe::server_addr();
        let client_addr_2 = "127.0.0.1:5678".parse().unwrap();
        pipe.client.probe_path(client_addr_2, server_addr).unwrap();
        pipe.advance().unwrap();
        assert_eq!(pipe.client.paths.len(), 2);

        pipe.client.stream_send(0, &[0u8; 10000], false).unwrap();

        let mut scheduler = MinRTT::default();

        // First run: path 1 is faster (20ms)
        let mut state1 = crate::scheduler::MPConnState::new(&mut pipe.client);
        let pids: Vec<_> =
            state1.paths.iter().map(|(p, _)| *p).sorted().collect();
        let path0_pid = pids[0];
        let path1_pid = pids[1];
        state1.paths.get_mut(&path0_pid).unwrap().set_rtt(Duration::from_millis(100));
        state1.paths.get_mut(&path1_pid).unwrap().set_rtt(Duration::from_millis(20));

        scheduler.schedule(&mut state1).unwrap();

        // pid_order should have faster path first, but it is re-sorted internally
        // so we need to check against the sorted pids from the state.
        let sorted_pids_in_sched: Vec<usize> = state1
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt())
            .map(|(p, _)| *p)
            .collect();
        assert_eq!(scheduler.pid_order, sorted_pids_in_sched);
        assert_eq!(scheduler.pid_order, vec![path1_pid, path0_pid]);

        // Both paths should have tokens.
        let path0_tokens1 =
            collect_tokens(&state1.paths.get(&path0_pid).unwrap().token_queue);
        let path1_tokens1 =
            collect_tokens(&state1.paths.get(&path1_pid).unwrap().token_queue);
        assert!(!path0_tokens1.is_empty());
        assert!(!path1_tokens1.is_empty());

        // Levels on the faster path (path1) should be smaller.
        let stream0_tok_path0 = path0_tokens1
            .iter()
            .find(|(_, t)| matches!(t, DataToken::Stream { stream_id: 0, .. }))
            .unwrap();
        let stream0_tok_path1 = path1_tokens1
            .iter()
            .find(|(_, t)| matches!(t, DataToken::Stream { stream_id: 0, .. }))
            .unwrap();
        assert!(
            stream0_tok_path1.0 < stream0_tok_path0.0,
            "Faster path should have smaller level"
        );

        // Second run: nothing changed, so scheduler should do nothing.
        let mut state2 = crate::scheduler::MPConnState::new(&mut pipe.client);
        // We need to apply the same RTT hacks to ensure the state is "unchanged" from the scheduler's perspective
        state2.paths.get_mut(&path0_pid).unwrap().set_rtt(Duration::from_millis(100));
        state2.paths.get_mut(&path1_pid).unwrap().set_rtt(Duration::from_millis(20));
        scheduler.schedule(&mut state2).unwrap();
        assert!(state2
            .paths
            .get(&path0_pid)
            .unwrap()
            .token_queue
            .levels()
            .is_empty());
        assert!(state2
            .paths
            .get(&path1_pid)
            .unwrap()
            .token_queue
            .levels()
            .is_empty());

        // Third run: make path 0 faster and see if schedule is invalidated.
        let mut state3 = crate::scheduler::MPConnState::new(&mut pipe.client);
        state3.paths.get_mut(&path0_pid).unwrap().set_rtt(Duration::from_millis(10));
        state3.paths.get_mut(&path1_pid).unwrap().set_rtt(Duration::from_millis(50));
        scheduler.schedule(&mut state3).unwrap();

        let sorted_pids_in_sched3: Vec<usize> = state3
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt())
            .map(|(p, _)| *p)
            .collect();
        assert_eq!(scheduler.pid_order, sorted_pids_in_sched3);
        assert_eq!(scheduler.pid_order, vec![path0_pid, path1_pid]);

        // Both paths should have tokens again.
        let path0_tokens3 =
            collect_tokens(&state3.paths.get(&path0_pid).unwrap().token_queue);
        let path1_tokens3 =
            collect_tokens(&state3.paths.get(&path1_pid).unwrap().token_queue);
        assert!(!path0_tokens3.is_empty());
        assert!(!path1_tokens3.is_empty());

        // Levels on the now-faster path (path0) should be smaller.
        let stream0_tok_path0_3 = path0_tokens3
            .iter()
            .find(|(_, t)| matches!(t, DataToken::Stream { stream_id: 0, .. }))
            .unwrap();
        let stream0_tok_path1_3 = path1_tokens3
            .iter()
            .find(|(_, t)| matches!(t, DataToken::Stream { stream_id: 0, .. }))
            .unwrap();
        assert!(
            stream0_tok_path0_3.0 < stream0_tok_path1_3.0,
            "Faster path should now have smaller level"
        );
    }
}
