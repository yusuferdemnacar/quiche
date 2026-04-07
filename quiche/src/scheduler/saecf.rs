use std::{
    collections::{BTreeMap, HashSet},
    fmt::Debug,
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
        // The fastest path by RTT
        let pf_pid = self.pf_pid(state)?;
        let mut ps_pid = self.ps_pid(state, pf_pid);

        // Schedule control frames on the fastest path
        state
            .paths
            .get_mut(&pf_pid)
            .unwrap()
            .control_queue
            .append(&mut state.common_control_frames);

        // All streams with data to send
        let mut streams = self.streams(state);

        let mut epoch = 0;
        while !streams.is_empty() {
            // it += 1;
            // trace!(
            //     "ecf <- streams={:?}, ids={:?}, prev_id={}, pf={:?}, ps={:?}",
            //     streams,
            //     stream_ids,
            //     conn.scheduler.ecf_state.prev_stream_id,
            //     pf,
            //     ps
            // );
            let pf = state.paths.get(&pf_pid).unwrap();
            let ps = ps_pid.map(|pid| state.paths.get(&pid).unwrap());
            let result = self.ecf(&streams, self.prev_stream_id, &pf, &ps);
            // if log_enabled!(log::Level::Trace) {
            //     let ps_str = match ps {
            //         Some(ref v) => format!("Some({v})"),
            //         None => "None".to_string(),
            //     };
            //     trace!("ECF {it}: streams={:?}, prev_id={}, pf={pf}, ps={ps_str} -> {result:?}", streams, self.prev_stream_id);
            // }
            if let Some((pid, stream_id)) = result {
                self.prev_stream_id = stream_id;

                let token = DataToken::Stream {
                    sid: Some(stream_id),
                    len: None,
                    off: None,
                    epoch,
                };

                state.push_token_and_adjust_state(pid, token)?;

                // We maintain a copy of non-empty streams
                let buffered_updated =
                    state.streams.get(&stream_id).unwrap().buffered;
                if buffered_updated == 0 {
                    streams.remove(&stream_id);
                } else {
                    streams.get_mut(&stream_id).unwrap().buffered =
                        buffered_updated;
                }

                // Slow path can't send additional packets -> recompute ti
                let path = state.paths.get(&pid).unwrap();
                if path.cwnd_av == 0
                    && ps_pid.is_some()
                    && ps_pid.unwrap() == path.id
                {
                    ps_pid = self.ps_pid(state, pf_pid);
                }

                epoch += 1;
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
            .filter(|(_, p)| p.cwnd_av > 0)
            .filter(|(pid, _)| pf_pid != **pid)
            .min_by(|a, b| a.1.rtt.cmp(&b.1.rtt))
            .map(|(pid, _)| *pid)
    }

    fn streams(&self, state: &MPConnState<'a>) -> BTreeMap<u64, MPStream<'a>> {
        state.streams
            .iter()
            .filter(|(_, s)| s.buffered > 0)
            .map(|(&k, v)| (k, v.clone())) // Destructure the references to copy the inner values
            .collect()
    }

    fn ecf(
        &mut self, streams: &BTreeMap<u64, MPStream>, prev_stream_id: u64,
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

        if pf.cwnd_av > 0 {
            return Some((pf.id, stream.id));
        }

        if ps.is_none() {
            trace!("ECF: no path available");
            return None;
        }
        let ps = ps.as_ref().unwrap();

        // Maximum of the rttvars
        let delta = std::cmp::max(pf.rttvar, ps.rttvar).as_micros() as u64;

        for _ in 0..streams.len() {
            stream = match streams.range((stream.id + 1)..).next() {
                Some(v) => v.1,
                None => streams.first_key_value()?.1,
            };

            // Calculate k = BytesUntilCompletion(stream)
            let left = stream.buffered / L;
            let k = if left == 0 {
                // stream_size is smaller than L, i.e., fits into a single packet
                stream.buffered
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
                trace!(
                    "ECF: S{} uses ps [B]: {n}*pf_rtt < {} * (ps_rtt+delta)",
                    stream.id,
                    1 + beta
                );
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
            .append(&mut state.common_control_frames);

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
                    sid: Some(stream_id),
                    len: None,
                    off: None,
                    epoch,
                };

                Ok((pid, token))
            },
            None => Err(Error::Done),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{scheduler::FrameScheduler, testing};

    use super::*;

    #[test_log::test]
    fn saecf_sim_fast_path() {
        let mut scheduler = SAECF::default();
        let mut state = MPConnState {
            paths: Default::default(),
            streams: Default::default(),
            common_control_frames: Default::default(),
            conn: None,
        };

        let mut ps = MPPath::default();
        ps.id = 0;
        ps.cwnd = 5000;
        ps.cwnd_av = 5000;
        ps.rtt = Duration::from_millis(20);
        state.paths.insert(ps.id, ps);

        let mut pf = MPPath::default();
        pf.id = 1;
        pf.cwnd = 5000;
        pf.cwnd_av = 5000;
        pf.rtt = Duration::from_millis(10);
        state.paths.insert(pf.id, pf);

        let mut s0 = MPStream::default();
        s0.id = 0;
        s0.buffered = 1000;
        state.streams.insert(s0.id, s0);

        let mut s1 = MPStream::default();
        s1.id = 4;
        s1.buffered = 1000;
        state.streams.insert(s1.id, s1);

        let (pid, token) = scheduler.next_path(&mut state, 0).unwrap();

        assert_eq!(pid, 1);
        if let DataToken::Stream { .. } = token {
            // assert_eq!(sid, Some(0));
        } else {
            panic!("no stream token");
        }
    }

    #[test_log::test]
    fn saecf_frame_fast_path() {
        let mut scheduler = SAECF::default();
        let mut state = MPConnState {
            paths: Default::default(),
            streams: Default::default(),
            common_control_frames: Default::default(),
            conn: None,
        };

        let mut ps = MPPath::default();
        ps.id = 0;
        ps.cwnd = 5000;
        ps.cwnd_av = 5000;
        ps.rtt = Duration::from_millis(20);
        state.paths.insert(ps.id, ps);

        let mut pf = MPPath::default();
        pf.id = 1;
        pf.cwnd = 5000;
        pf.cwnd_av = 5000;
        pf.rtt = Duration::from_millis(10);
        state.paths.insert(pf.id, pf);

        let mut s0 = MPStream::default();
        s0.id = 0;
        s0.buffered = 1000;
        state.streams.insert(s0.id, s0);

        let mut s1 = MPStream::default();
        s1.id = 4;
        s1.buffered = 1000;
        state.streams.insert(s1.id, s1);

        trace!("{state}");
        scheduler.schedule(&mut state).unwrap();
        trace!("{state}");

        let p0_tokens = &state.paths.get(&0).unwrap().data_queue;
        let p1_tokens = &state.paths.get(&1).unwrap().data_queue;
        assert_eq!(p0_tokens.len(), 0);
        assert_eq!(p1_tokens.len(), 2);
    }

    #[test_log::test]
    fn saecf_frame_wait_for_pf() {
        let mut scheduler = SAECF::default();
        let mut state = MPConnState {
            paths: Default::default(),
            streams: Default::default(),
            common_control_frames: Default::default(),
            conn: None,
        };

        // pf is full
        let mut pf = MPPath::default();
        pf.id = 1;
        pf.cwnd = 1400;
        pf.cwnd_av = 0;
        pf.rtt = Duration::from_millis(10);
        state.paths.insert(pf.id, pf);

        // ps is available
        let mut ps = MPPath::default();
        ps.id = 0;
        ps.cwnd = 1400;
        ps.cwnd_av = 1400;
        ps.rtt = Duration::from_millis(100);
        state.paths.insert(ps.id, ps);

        let mut s0 = MPStream::default();
        s0.id = 0;
        s0.buffered = 1400;
        state.streams.insert(s0.id, s0);

        // Expected: wait for pf
        let result = scheduler.next_path(&mut state, 0);
        assert!(result.is_err());
        assert!(scheduler.waiting.contains(&0));
    }

    #[test_log::test]
    fn saecf_use_ps_condition_a() {
        let mut scheduler = SAECF::default();
        let mut pipe = testing::Pipe::new().unwrap();
        let mut state = MPConnState {
            paths: Default::default(),
            streams: Default::default(),
            common_control_frames: Default::default(),
            conn: None,
        };

        // pf is full
        let mut pf = MPPath::default();
        pf.id = 1;
        pf.cwnd = 1400;
        pf.cwnd_av = 0;
        pf.rtt = Duration::from_millis(40);
        state.paths.insert(pf.id, pf);

        // ps is available with large CWND
        let mut ps = MPPath::default();
        ps.id = 0;
        ps.cwnd = 14000;
        ps.cwnd_av = 14000;
        ps.rtt = Duration::from_millis(100);
        state.paths.insert(ps.id, ps);

        let mut s0 = MPStream::default();
        s0.id = 0;
        s0.buffered = 1400;
        state.streams.insert(s0.id, s0);

        // Expected: use ps
        let (pid, _) = scheduler.next_path(&mut state, 0).unwrap();
        assert_eq!(pid, 0);
    }

    #[test_log::test]
    fn saecf_use_ps_condition_b() {
        let mut scheduler = SAECF::default();
        let mut pipe = testing::Pipe::new().unwrap();
        let mut state = MPConnState {
            paths: Default::default(),
            streams: Default::default(),
            common_control_frames: Default::default(),
            conn: None,
        };

        // pf is full
        let mut pf = MPPath::default();
        pf.id = 1;
        pf.cwnd = 1400;
        pf.cwnd_av = 0;
        pf.rtt = Duration::from_millis(10);
        state.paths.insert(pf.id, pf);

        // ps is available
        let mut ps = MPPath::default();
        ps.id = 0;
        ps.cwnd = 1400;
        ps.cwnd_av = 1400;
        ps.rtt = Duration::from_millis(20);
        state.paths.insert(ps.id, ps);

        let mut s0 = MPStream::default();
        s0.id = 0;
        s0.buffered = 14000;
        state.streams.insert(s0.id, s0);

        // Expected: use ps
        let (pid, _) = scheduler.next_path(&mut state, 0).unwrap();
        assert_eq!(pid, 0);
    }
}
