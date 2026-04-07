use std::{collections::BTreeMap, fmt::Debug};

use crate::{
    scheduler::{
        DataToken, MPConnState, MPPath, MPStream, SimulatedPacketScheduler,
    },
    Error,
};

#[derive(Debug, Default)]
pub struct ECF {
    prev_stream_id: u64,
    waiting: bool,
}

impl super::FrameScheduler for ECF {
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
            let pf = state.paths.get(&pf_pid).unwrap();
            let ps = ps_pid.map(|pid| state.paths.get(&pid).unwrap());
            let result = self.ecf(&streams, self.prev_stream_id, &pf, &ps);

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
            } else {
                break;
            }

            epoch += 1;
        }

        Ok(())
    }
}

impl SimulatedPacketScheduler for ECF {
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

impl<'a> ECF {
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
        state
            .streams
            .iter()
            .filter(|(_, s)| s.buffered > 0)
            .map(|(k, v)| (*k, v.clone()))
            .collect()
    }

    fn ecf(
        &mut self, streams: &BTreeMap<u64, MPStream>, prev_stream_id: u64,
        pf: &MPPath, ps: &Option<&MPPath>,
    ) -> Option<(usize, u64)> {
        if streams.is_empty() {
            return None;
        }

        // Round-robin: find next stream to send
        let stream = match streams.range((prev_stream_id + 1)..).next() {
            Some(v) => v.1,
            None => streams.first_key_value()?.1,
        };

        if pf.cwnd_av > 0 {
            return Some((pf.id, stream.id));
        }

        if ps.is_none() {
            return None;
        }
        let ps = ps.as_ref().unwrap();

        // Total data left to send (Connection-level for ECF)
        let k: u64 = streams.values().map(|s| s.buffered).sum();

        // Maximum of the rttvars
        let delta = std::cmp::max(pf.rttvar, ps.rttvar).as_micros() as u64;

        let n = 1 + (k / pf.cwnd as u64);
        let beta = if self.waiting { 4 } else { 0 };
        let pf_rtt = pf.rtt.as_micros() as u64;
        let ps_rtt = ps.rtt.as_micros() as u64;

        if n * pf_rtt < (1 + beta) * (ps_rtt + delta) {
            if ((k as f64 / ps.cwnd as f64) * ps_rtt as f64) as u64
                >= 2 * pf_rtt + delta
            {
                trace!("ECF: waits for pf: {n}*pf_rtt < {}*ps_rtt", 1 + beta);
                self.waiting = true;
                return None;
            } else {
                trace!("ECF: uses ps [A]");
                return Some((ps.id, stream.id));
            }
        } else {
            trace!("ECF: uses ps [B]");
            self.waiting = false;
            return Some((ps.id, stream.id));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{scheduler::FrameScheduler, testing};

    use super::*;

    #[test_log::test]
    fn ecf_sim_fast_path() {
        let mut scheduler = ECF::default();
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
    fn ecf_frame_fast_path() {
        let mut scheduler = ECF::default();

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
    fn ecf_frame_wait_for_pf() {
        let mut scheduler = ECF::default();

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
        assert!(scheduler.waiting);
    }
}
