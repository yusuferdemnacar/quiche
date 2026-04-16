use std::{
    collections::{BTreeMap, HashSet},
    fmt::Debug,
    rc::Rc,
};

use crate::{
    scheduler::{
        DataToken, MPConnState, MPPath, MPStream, SimulatedPacketScheduler,
    },
    Error,
};

const L: u64 = 1400;

#[derive(Debug, Default)]
pub struct SAECF {
    prev_stream_id: u64,
    waiting: HashSet<u64>,
}

impl super::FrameScheduler for SAECF {
    fn schedule(&mut self, state: &mut MPConnState) -> crate::Result<()> {
        state.clear_token_queue();

        // The fastest path by RTT
        let pf_pid = self.pf_pid(state)?;
        let mut ps_pid = self.ps_pid(state, pf_pid);

        // Schedule control frames on the fastest path
        state
            .paths
            .get_mut(&pf_pid)
            .unwrap()
            .control_queue
            .append(&mut state.unassigned_control_frames);

        // All streams with data to send
        // let mut streams = self.streams(state);

        let mut epoch = 0;
        loop {
            epoch += 1;
            let pf = state.paths.get(&pf_pid).unwrap();
            let ps = ps_pid.map(|pid| state.paths.get(&pid).unwrap());
            let result = self.ecf(&state.streams, self.prev_stream_id, &pf, &ps);
            if log_enabled!(log::Level::Trace) {
                let ps_str = match ps {
                    Some(ref v) => format!("Some({v})"),
                    None => "None".to_string(),
                };
                trace!("SAECF {epoch}: prev_id={}, pf={pf}, ps={ps_str} -> {result:?}", self.prev_stream_id);
            }
            if let Some((pid, stream_id)) = result {
                self.prev_stream_id = stream_id;

                let token = DataToken::Stream {
                    stream_id,
                    length: None,
                    offset: None,
                };

                state.push_back_token(pid, epoch, token)?;

                // Slow path can't send additional packets -> recompute it
                let path = state.paths.get(&pid).unwrap();
                if path.cwnd_available <= 0
                    && ps_pid.is_some()
                    && ps_pid.unwrap() == path.id
                {
                    ps_pid = self.ps_pid(state, pf_pid);
                }
            } else {
                break;
            }
        }

        Ok(())
    }
}

impl<'a> SAECF {
    fn pf_pid(&self, state: &MPConnState) -> crate::Result<usize> {
        state
            .paths
            .iter()
            .min_by(|a, b| a.1.rtt.cmp(&b.1.rtt))
            .map(|(pid, _)| *pid)
            .ok_or(Error::Done)
    }

    fn ps_pid(&self, state: &MPConnState, pf_pid: usize) -> Option<usize> {
        state
            .paths
            .iter()
            .filter(|(_, p)| p.cwnd_available > 0)
            .filter(|(pid, _)| pf_pid != **pid)
            .min_by(|a, b| a.1.rtt.cmp(&b.1.rtt))
            .map(|(pid, _)| *pid)
    }

    fn streams(
        &self, state: &MPConnState<'a>,
    ) -> BTreeMap<u64, Rc<MPStream<'a>>> {
        state.streams
            .iter()
            .filter(|(_, s)| s.buffered.get() > 0)
            .map(|(&k, v)| (k, v.clone())) // Destructure the references to copy the inner values
            .collect()
    }

    fn ecf(
        &mut self, streams: &BTreeMap<u64, Rc<MPStream>>, prev_stream_id: u64,
        pf: &MPPath, ps: &Option<&MPPath>,
    ) -> Option<(usize, u64)> {
        if streams.is_empty() {
            trace!("ECF: no stream available");
            return None;
        }

        // Round-robin: find next stream to send
        let mut stream = match streams.range((prev_stream_id + 1)..).next() {
            Some(v) => v.1,
            None => streams.first_key_value()?.1,
        };

        if pf.cwnd_available > 0 {
            return Some((pf.id, stream.id));
        }

        if ps.is_none() {
            trace!("ECF: no path available");
            return None;
        }
        let ps = ps.unwrap();

        // Maximum of the rttvars
        let delta = std::cmp::max(pf.rttvar, ps.rttvar).as_micros() as u64;

        for _ in 0..streams.len() {
            stream = match streams.range((stream.id + 1)..).next() {
                Some(v) => v.1,
                None => streams.first_key_value()?.1,
            };

            let bytes_left = stream
                .buffered
                .get()
                .saturating_sub(stream.bytes_pending.get());

            // Check if we need to schedule more packets for this stream
            if bytes_left == 0 {
                continue;
            }

            // Calculate k = BytesUntilCompletion(stream)
            let left = bytes_left / L;
            let k = if left == 0 {
                // stream_size is smaller than L, i.e., fits into a single packet
                bytes_left
            } else {
                let weight = 1.0 / streams.len() as f64; // Weight of all streams is equal
                let g = (1.0 - weight) / weight;
                (L as f64 * (g * (left - 1) as f64 + left as f64)) as u64
            };

            let n = 1 + (k / pf.cwnd as u64);
            let beta = if self.waiting.contains(&stream.id) {
                4
            } else {
                0
            };
            let pf_rtt = pf.rtt.as_micros() as u64;
            let ps_rtt = ps.rtt.as_micros() as u64;
            // trace!("ECF_fn: stream_id={} left={left} k={k} n={n} beta={beta} {} < {} -> {} >= {}",
            //     stream.id,
            //     n * pf_rtt < (1 + beta),
            //     (1 + beta) * (ps_rtt + delta),
            //     (k / ps.cwnd as u64) * ps_rtt,
            //     2 * pf_rtt + delta
            // );
            if n * pf_rtt < (1 + beta) * (ps_rtt + delta) {
                if ((k as f64 / ps.cwnd as f64) * ps_rtt as f64) as u64
                    >= 2 * pf_rtt + delta
                {
                    trace!(
                        "ECF: S{} waits for pf: {n}*pf_rtt < {}*ps_rtt",
                        stream.id,
                        1 + beta
                    );
                    self.waiting.insert(stream.id);
                    continue;
                } else {
                    trace!("ECF: S{} uses ps [A]", stream.id);
                    return Some((ps.id, stream.id));
                }
            } else {
                // trace!(
                //     "ECF: S{} uses ps [B]: {n}*pf_rtt < {} * (ps_rtt+delta)",
                //     stream.id,
                //     1 + beta
                // );
                self.waiting.remove(&stream.id);
                return Some((ps.id, stream.id));
            }
        }

        None
    }
}

impl SimulatedPacketScheduler for SAECF {
    fn next_path(
        &mut self, state: &mut MPConnState, epoch: usize,
    ) -> crate::Result<(usize, DataToken)> {
        // The fastest path by RTT
        let pf_pid = self.pf_pid(state)?;
        let ps_pid = self.ps_pid(state, pf_pid);

        // Schedule control frames on the fastest path
        state
            .paths
            .get_mut(&pf_pid)
            .unwrap()
            .control_queue
            .append(&mut state.unassigned_control_frames);

        // All streams with data to send
        let streams = self.streams(state);

        let pf = state.paths.get(&pf_pid).unwrap();
        let ps = ps_pid.map(|pid| state.paths.get(&pid).unwrap());
        let result = self.ecf(&streams, self.prev_stream_id, &pf, &ps);
        if log_enabled!(log::Level::Trace) {
            let ps_str = match ps {
                Some(ref v) => format!("Some({v})"),
                None => "None".to_string(),
            };
            let streams_str: Vec<_> =
                streams.iter().map(|(_, s)| s.to_string()).collect();
            trace!("ECF: streams={streams_str:?}, prev_id={}, pf={pf}, ps={ps_str} -> {result:?}", self.prev_stream_id);
        }

        match result {
            Some((pid, stream_id)) => {
                self.prev_stream_id = stream_id;

                let token = DataToken::Stream {
                    stream_id,
                    length: None,
                    offset: None,
                };

                Ok((pid, token))
            },
            None => Err(Error::Done),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{DataTokenTree, FrameScheduler};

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
        config.set_active_connection_id_limit(3);
        config.set_initial_max_data(100_000);
        config.set_initial_max_stream_data_bidi_local(100_000);
        config.set_initial_max_stream_data_bidi_remote(100_000);
        config.set_initial_max_streams_bidi(4);
        config
    }

    fn collect_stream_ids(tree: &DataTokenTree) -> Vec<u64> {
        let mut tree = tree.clone();
        let mut ids = Vec::new();
        while let Some((_, tok)) = tree.pop_front() {
            if let DataToken::Stream { stream_id, .. } = tok {
                ids.push(stream_id);
            }
        }
        ids
    }

    #[test]
    fn test_saecf_schedule_no_streams_is_ok() {
        let mut config = make_test_config();
        let mut pipe = crate::testing::Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        let mut scheduler = SAECF::default();
        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);

        assert_eq!(state.paths.len(), 1);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // No streams carry data, so `ecf` returns None on the first iteration
        // and the main scheduling loop exits without pushing any token.
        for (_, path) in state.paths.iter() {
            assert!(
                path.token_queue.epochs().is_empty(),
                "expected empty token queue, got {}",
                path.token_queue
            );
        }
    }

    #[test]
    fn test_saecf_schedule_fills_fastest_path() {
        let mut config = make_test_config();
        let mut pipe = crate::testing::Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        // Enough buffered data that we expect multiple tokens to fit into the
        // fastest path's congestion window.
        pipe.client.stream_send(0, &[0u8; 10_000], false).unwrap();

        let mut scheduler = SAECF::default();
        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);

        assert_eq!(state.paths.len(), 1);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        let path = state.paths.values().next().unwrap();
        let ids = collect_stream_ids(&path.token_queue);

        assert!(
            !ids.is_empty(),
            "expected tokens on fastest path, got {}",
            path.token_queue
        );
        for id in &ids {
            assert_eq!(*id, 0, "unexpected stream id {id} in {ids:?}");
        }
        assert!(ids.len() > 10);
        assert_eq!(scheduler.prev_stream_id, 0);

        // The scheduling loop stops once pf can't fit another packet: the
        // remaining headroom must be below one MTU of application bytes.
        let room =
            path.max_datagram_size as isize - path.packet_overhead as isize;
        assert!(path.cwnd_available < room);
    }

    #[test]
    fn test_saecf_schedule_round_robin_across_streams() {
        let mut config = make_test_config();
        let mut pipe = crate::testing::Pipe::with_config(&mut config).unwrap();
        pipe.handshake().unwrap();

        // Three client-initiated bidi streams: ids 0, 4, 8.
        pipe.client.stream_send(0, &[0u8; 500], false).unwrap();
        pipe.client.stream_send(4, &[0u8; 500], false).unwrap();
        pipe.client.stream_send(8, &[0u8; 500], false).unwrap();

        let mut scheduler = SAECF::default();
        let mut state = crate::scheduler::MPConnState::new(&mut pipe.client);

        assert_eq!(state.paths.len(), 1);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        let path = state.paths.values().next().unwrap();
        let ids = collect_stream_ids(&path.token_queue);

        assert!(
            ids.len() >= 3,
            "expected at least one token per stream, got {:?}",
            ids
        );

        // Default `prev_stream_id` is 0, so the round-robin scan starts just
        // past id 0 and visits streams in order 4, 8, 0.
        assert_eq!(&ids[..3], &[4u64, 8, 0]);
        assert_eq!(scheduler.prev_stream_id, ids[ids.len() - 1]);
    }
}
