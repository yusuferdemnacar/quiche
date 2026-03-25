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

// Usual overhead: 40 = 21 (QUIC header) + 3 (packet number) + 16 (crypto overhead)
const OVERHEAD: u64 = 21 + 4 + 16 + 10;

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

        // let mut it = -1;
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
            match result {
                Some((pid, stream_id)) => {
                    self.prev_stream_id = stream_id;

                    let packet_size = OVERHEAD + L;
                    let stream = streams.get_mut(&stream_id).unwrap();
                    stream.buffered = stream.buffered.saturating_sub(packet_size);
                    if stream.buffered == 0 {
                        streams.remove(&stream_id);
                    }

                    let path = state.paths.get_mut(&pid).unwrap();
                    path.cwnd_av =
                        path.cwnd_av.saturating_sub(packet_size as usize);

                    let token_sid = stream_id;
                    let token_len = L as usize;

                    // Try to merge into previous token; no difference in functionality
                    if let Some(prev_token) = path.data_queue.back_mut() {
                        if let DataToken::Stream {
                            sid: Some(sid),
                            len: Some(len),
                            off: None,
                        } = prev_token
                        {
                            if *sid == token_sid {
                                *len += token_len;
                            }
                        }
                    } else {
                        let token = DataToken::Stream {
                            sid: Some(token_sid),
                            len: Some(token_len),
                            off: None,
                        };
                        path.data_queue.push_back(token);
                    }

                    // Slow path can't send additional packets -> recompute ti
                    if path.cwnd_av == 0
                        && ps_pid.is_some()
                        && ps_pid.unwrap() == path.id
                    {
                        ps_pid = self.ps_pid(state, pf_pid);
                    }
                },
                None => break,
            };
        }

        Ok(())
    }
}

impl SAECF {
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

    fn streams(&self, state: &MPConnState) -> BTreeMap<u64, MPStream> {
        state.streams
            .iter()
            .filter(|(_, s)| s.buffered > 0)
            .map(|(&k, &v)| (k, v)) // Destructure the references to copy the inner values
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
        &mut self, state: &mut MPConnState,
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
        // if log_enabled!(log::Level::Trace) {
        //     let ps_str = match ps {
        //         Some(ref v) => format!("Some({v})"),
        //         None => "None".to_string(),
        //     };
        //     let streams_str: Vec<_> = streams.iter().map(|(_, s)| s.to_string()).collect();
        //     trace!("ECF: streams={streams_str:?}, prev_id={}, pf={pf}, ps={ps_str} -> {result:?}", self.prev_stream_id);
        // }

        match result {
            Some((pid, stream_id)) => {
                self.prev_stream_id = stream_id;

                let token = DataToken::Stream {
                    sid: Some(stream_id),
                    len: None,
                    off: None,
                };

                Ok((pid, token))
            },
            None => Err(Error::Done),
        }
    }
}
