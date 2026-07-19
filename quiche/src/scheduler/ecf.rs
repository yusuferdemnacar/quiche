use std::{collections::BTreeMap, rc::Rc, time::Duration};

use crate::{
    path::Path,
    scheduler::{DataToken, MPConnState, MPPath, MPStream},
    Connection, Error, SendInstructions,
};

const IDLE_PROBE_TIMEOUT: Duration = Duration::from_millis(100);

#[derive(Debug, Default)]
pub struct ECF {
    prev_stream_id: u64,
    waiting: bool,
}

impl super::FrameScheduler for ECF {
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

        let mut epoch = 0;
        loop {
            epoch += 1;
            let pf = state.paths.get(&pf_pid).unwrap();
            let ps = ps_pid.map(|pid| state.paths.get(&pid).unwrap());
            let result = self.ecf(&state.streams, self.prev_stream_id, pf, &ps);

            if log_enabled!(log::Level::Trace) {
                let ps_str = match ps {
                    Some(ref v) => format!("Some({v})"),
                    None => "None".to_string(),
                };
                trace!(
                    "ECF {epoch}: prev_id={}, pf={pf}, ps={ps_str} -> {result:?}",
                    self.prev_stream_id
                );
            }

            if let Some((pid, stream_id)) = result {
                self.prev_stream_id = stream_id;

                let token = DataToken::Stream {
                    stream_id,
                    length: None,
                    offset: None,
                };

                state.push_back_token(pid, epoch, token)?;
                let path = state.paths.get(&pid).unwrap();
                if path.cwnd_available() <= 0
                    && ps_pid.is_some()
                    && ps_pid.unwrap() == path.id()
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

impl ECF {
    fn pf_pid(&self, state: &MPConnState) -> crate::Result<usize> {
        state
            .paths
            .iter()
            .min_by(|a, b| a.1.rtt().cmp(&b.1.rtt()))
            .map(|(pid, _)| *pid)
            .ok_or(Error::Done)
    }

    fn ps_pid(&self, state: &MPConnState, pf_pid: usize) -> Option<usize> {
        state
            .paths
            .iter()
            .filter(|(_, p)| p.cwnd_available() > 0)
            .filter(|(pid, _)| pf_pid != **pid)
            .min_by(|a, b| a.1.rtt().cmp(&b.1.rtt()))
            .map(|(pid, _)| *pid)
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

        if pf.cwnd_available() > 0 {
            return Some((pf.id(), stream.id()));
        }

        if ps.is_none() {
            return None;
        }
        let ps = ps.unwrap();

        // Total data left to send (Connection-level for ECF)
        let k: u64 = streams.values().map(|s| s.buffered()).sum();

        // Maximum of the rttvars
        let delta = std::cmp::max(pf.rttvar(), ps.rttvar()).as_micros() as u64;

        let n = 1 + (k / pf.cwnd() as u64);
        let beta = if self.waiting { 4 } else { 0 };
        let pf_rtt = pf.rtt().as_micros() as u64;
        let ps_rtt = ps.rtt().as_micros() as u64;

        if n * pf_rtt < (1 + beta) * (ps_rtt + delta) {
            if ((k as f64 / ps.cwnd() as f64) * ps_rtt as f64) as u64
                >= 2 * pf_rtt + delta
            {
                trace!("ECF: waits for pf: {n}*pf_rtt < {}*ps_rtt", 1 + beta);
                self.waiting = true;
                None
            } else {
                trace!("ECF: uses ps [A]");
                Some((ps.id(), stream.id()))
            }
        } else {
            trace!("ECF: uses ps [B]");
            self.waiting = false;
            Some((ps.id(), stream.id()))
        }
    }

    fn packet_get_best_path<'a>(
        &mut self, conn: &'a Connection,
    ) -> Option<(usize, &'a Path)> {
        // TODO pick fast and slow path
        let pf = match conn
            .paths
            .iter()
            .min_by(|a, b| a.1.recovery.rtt().cmp(&b.1.recovery.rtt()))
            .map(|(pid, _)| pid)
            .ok_or(Error::Done)
        {
            Ok(v) => v,
            _ => return None,
        };

        let pf_available = conn
            .paths
            .get(pf)
            .is_ok_and(|p| p.recovery.cwnd_available() > 0);
        if pf_available {
            return conn.paths.get(pf).ok().map(|p| (pf, p));
        }

        let ps = match conn
            .paths
            .iter()
            .filter(|(_, p)| p.recovery.cwnd_available() > 0)
            .filter(|(pid, _)| pf != *pid)
            .min_by(|a, b| a.1.recovery.rtt().cmp(&b.1.recovery.rtt()))
            .map(|(pid, _)| pid)
        {
            Some(v) => v,
            None => return None,
        };

        //find the overall amount of stream data left to send
        let k: u64 = conn
            .streams
            .iter_streams()
            .map(|s| s.1.stats().send_capacity)
            .sum();

        // Maximum of the rttvars
        let pf_rttvar = conn.paths.get(pf).unwrap().recovery.rttvar;
        let ps_rttvar = conn.paths.get(ps).unwrap().recovery.rttvar;

        let pf_cwnd = conn.paths.get(pf).unwrap().recovery.cwnd();
        let ps_cwnd = conn.paths.get(ps).unwrap().recovery.cwnd();

        let delta = std::cmp::max(pf_rttvar, ps_rttvar).as_micros() as u64;

        let n = 1 + (k / pf_cwnd as u64);
        let beta = if self.waiting { 4 } else { 0 };

        let pf_rtt =
            conn.paths.get(pf).unwrap().recovery.rtt().as_micros() as u64;
        let ps_rtt =
            conn.paths.get(ps).unwrap().recovery.rtt().as_micros() as u64;

        if n * pf_rtt < (1 + beta) * (ps_rtt + delta) {
            if ((k as f64 / ps_cwnd as f64) * ps_rtt as f64) as u64
                >= 2 * pf_rtt + delta
            {
                trace!("ECF: waits for pf: {n}*pf_rtt < {}*ps_rtt", 1 + beta);
                self.waiting = true;
                None
            } else {
                trace!("ECF: uses ps [A]");
                Some((ps, conn.paths.get(ps).unwrap()))
            }
        } else {
            trace!("ECF: uses ps [B]");
            self.waiting = false;
            Some((ps, conn.paths.get(ps).unwrap()))
        }
    }
}

impl super::PacketScheduler for ECF {
    fn get_best_path(
        &mut self, conn: &mut crate::Connection,
    ) -> Option<(
        std::net::SocketAddr,
        std::net::SocketAddr,
        crate::SendInstructions,
    )> {
        let timer = if conn.timestamp_log.is_some() {
            Some(std::time::Instant::now())
        } else {
            None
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

        let best_path = self.packet_get_best_path(conn);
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
