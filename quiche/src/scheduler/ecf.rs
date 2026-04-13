use std::{collections::BTreeMap, fmt::Debug, rc::Rc};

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
            .append(&mut state.unassigned_control_frames);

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
                    stream_id,
                    length: None,
                    offset: None,
                };

                state.push_back_token(pid, epoch, token)?;

                // We maintain a copy of non-empty streams
                // TODO: is that fine with Rc<Stream>?!
                let buffered_updated =
                    state.streams.get(&stream_id).unwrap().buffered.get();
                if buffered_updated == 0 {
                    streams.remove(&stream_id);
                } else {
                    streams
                        .get_mut(&stream_id)
                        .unwrap()
                        .buffered
                        .set(buffered_updated);
                }

                // Slow path can't send additional packets -> recompute ti
                let path = state.paths.get(&pid).unwrap();
                if path.cwnd_capacity == 0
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
        todo!()
        // // The fastest path by RTT
        // let pf_pid = self.pf_pid(state)?;
        // let ps_pid = self.ps_pid(state, pf_pid);

        // // Schedule control frames on the fastest path
        // state
        //     .paths
        //     .get_mut(&pf_pid)
        //     .unwrap()
        //     .control_queue
        //     .append(&mut state.unassigned_control_frames);

        // // All streams with data to send
        // let streams = self.streams(state);

        // let pf = state.paths.get(&pf_pid).unwrap();
        // let ps = ps_pid.map(|pid| state.paths.get(&pid).unwrap());
        // let result = self.ecf(&streams, self.prev_stream_id, &pf, &ps);

        // match result {
        //     Some((pid, stream_id)) => {
        //         self.prev_stream_id = stream_id;

        //         let token = DataToken::Stream {
        //             stream_id,
        //             length: None,
        //             offset: None,
        //             epoch,
        //         };

        //         Ok((pid, token))
        //     },
        //     None => Err(Error::Done),
        // }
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
            .filter(|(_, p)| p.cwnd_capacity > 0)
            .filter(|(pid, _)| pf_pid != **pid)
            .min_by(|a, b| a.1.rtt.cmp(&b.1.rtt))
            .map(|(pid, _)| *pid)
    }

    fn streams(
        &self, state: &MPConnState<'a>,
    ) -> BTreeMap<u64, Rc<MPStream<'a>>> {
        state
            .streams
            .iter()
            .filter(|(_, s)| s.buffered.get() > 0)
            .map(|(k, v)| (*k, v.clone()))
            .collect()
    }

    fn ecf(
        &mut self, streams: &BTreeMap<u64, Rc<MPStream>>, prev_stream_id: u64,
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

        if pf.cwnd_capacity > 0 {
            return Some((pf.id, stream.id));
        }

        if ps.is_none() {
            return None;
        }
        let ps = ps.as_ref().unwrap();

        // Total data left to send (Connection-level for ECF)
        let k: u64 = streams.values().map(|s| s.buffered.get()).sum();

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
