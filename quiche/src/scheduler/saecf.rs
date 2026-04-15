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
        state.clear_frame_queue();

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

        let mut epoch = 1;
        while !streams.is_empty() {
            // TODO: infinite loop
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
                    stream_id,
                    length: None,
                    offset: None,
                };

                state.push_back_token(pid, epoch, token)?;

                // We maintain a copy of non-empty streams
                // TODO: correct sincve we don't copy streams anymore?
                let buffered =
                    state.streams.get(&stream_id).unwrap().buffered.get();
                let bytes_pending =
                    state.streams.get(&stream_id).unwrap().bytes_pending.get();

                if buffered.saturating_sub(bytes_pending) == 0 {
                    streams.remove(&stream_id);
                }
                // else {
                //     streams
                //         .get_mut(&stream_id)
                //         .unwrap()
                //         .buffered
                //         .set(buffered_updated);
                // }

                // Slow path can't send additional packets -> recompute ti
                let path = state.paths.get(&pid).unwrap();
                if path.cwnd_available == 0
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
            .filter(|(_, p)| p.cwnd_capacity > 0)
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

        if pf.cwnd_capacity > 0 {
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
            let left = stream.buffered.get() / L;
            let k = if left == 0 {
                // stream_size is smaller than L, i.e., fits into a single packet
                stream.buffered.get()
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
