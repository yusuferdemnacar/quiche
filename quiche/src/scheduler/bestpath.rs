use std::{
    cmp::max,
    collections::VecDeque,
    net::SocketAddr,
    time::{self, Duration},
};

use crate::{
    frame::{self, Frame},
    packet::{self, Epoch},
    path::{Path, StreamData},
    Connection, SendInstructions,
};

use super::{
    ControlFrameConstructor, MultipathScheduler, SchedulingDecisions,
    StreamScheduler,
};

/// Default MinRTT scheduler
#[derive(Debug, Default)]
pub struct BestPath {
    decisions: SchedulingDecisions,

    // path_id
    best_path: Option<usize>,
}

impl BestPath {
    const RTT_MARGIN_PERC: f32 = 0.2;
    const RTT_MARGIN_MIN: Duration = Duration::from_millis(5);

    /// new minrtt scheduler
    pub fn new() -> Self {
        Self {
            decisions: [0, 0, 0],
            best_path: None,
        }
    }

    /// Internal get_best_path method,
    fn _get_best_path<'a>(&mut self, conn: &'a Connection) -> Option<usize> {
        let (best_pid, best_rtt) = self.current_best_path(conn)?;

        self.best_path = match self.best_path {
            None => Some(best_pid),
            Some(pid) if pid == best_pid => Some(pid),
            Some(pid) => {
                let path = match conn.paths.get(pid) {
                    Ok(p) => p,
                    Err(e) => {
                        error!("failed to get best_path: {}", e);
                        return Some(best_pid);
                    },
                };

                if path.recovery.pto_count > 0
                    || path.recovery.cwnd_available() == usize::MAX
                {
                    debug!(
                        "Switch from P{} to P{} due to PTO",
                        self.best_path.unwrap(),
                        best_pid
                    );
                    return Some(best_pid);
                }

                let rtt = path.recovery.rtt();
                let limit = max(
                    rtt - rtt.mul_f32(Self::RTT_MARGIN_PERC),
                    Self::RTT_MARGIN_MIN,
                );

                if limit > best_rtt {
                    debug!(
                        "Switch from P{} to P{} due to RTT {:?} > {:?}",
                        self.best_path.unwrap(),
                        best_pid,
                        rtt,
                        best_rtt
                    );
                    Some(best_pid)
                } else {
                    debug!(
                        "Sticking to P{} compared to P{} due to RTT {:?} < {:?}",
                        self.best_path.unwrap(),
                        best_pid,
                        rtt,
                        best_rtt
                    );
                    Some(pid)
                }
            },
        };

        self.best_path
    }

    fn current_best_path<'a>(
        &mut self, conn: &'a Connection,
    ) -> Option<(usize, Duration)> {
        conn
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
                !p.is_standby()
                && p.active()
                // Don't send on PTOed paths unless loss probes are queued (that will be reinjected by send_single)
                // TODO: remove this?
                && (p.recovery.pto_count == 0 || p.recovery.cwnd_available() == usize::MAX)
            })
            // Lowest-latency first.
            .min_by_key(|(_, p)| p.recovery.rtt())
            .map(|(pid, p)| (pid, p.recovery.rtt()))
        // TODO: return a path if all paths are standby
        // conn.paths.consider_standby_paths()
    }
}

impl MultipathScheduler for BestPath {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = super::get_probing_path(conn) {
            log::debug!("BestPath: probe path {}", pid);
            self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((
                p.local_addr(),
                p.peer_addr(),
                SendInstructions::all(),
            ));
        }

        if let Some(p) = super::probe_idle_paths(conn, Duration::from_millis(100))
        {
            self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_pid = self._get_best_path(conn);
        let acks_path = super::get_path_with_queued_acks(conn);

        let (pid, instr) = match (best_pid, acks_path) {
            (Some(best_pid), Some((acks_pid, _))) => {
                if best_pid == acks_pid {
                    (Some(acks_pid), SendInstructions::all())
                } else {
                    (Some(acks_pid), SendInstructions::only_acks())
                }
            },

            (Some(pid), None) => (Some(pid), SendInstructions::all()),

            (None, Some((pid, _))) => (Some(pid), SendInstructions::only_acks()),

            _ => (None, SendInstructions::all()),
        };

        if let Some(pid) = pid {
            self.decisions[pid] += 1;
        }

        if log_enabled!(log::Level::Debug) {
            let acks_pid = acks_path.map(|(pid, _)| pid);
            let decision = if let Some(pid) = pid {
                format!("{} {:?}", pid, instr)
            } else {
                "None".to_string()
            };
            log::debug!(
                "BestPath: return P{} (best={:?} acks={:?})",
                decision,
                best_pid,
                acks_pid
            );
        }

        pid.map(|pid| {
            let p = conn.paths.get(pid).unwrap();
            (p.local_addr(), p.peer_addr(), instr)
        })
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        let d = self.decisions;
        self.decisions = [0, 0, 0];
        d
    }
}
