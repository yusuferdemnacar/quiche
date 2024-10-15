//! # Multipath Schedulers
//!
use crate::PathStatus;
use crate::SendInstructions;
use crate::packet::Epoch;
use crate::path::Path;
use crate::Connection;
use crate::Result;
use crate::SendInfo;
use std::cmp::max;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::time::Duration;
use std::time::Instant;

/// Get a path that requires probing
fn get_probing_path(conn: &Connection) -> Option<(usize, &Path)> {
    if conn.is_established() {
        conn
            .paths
            .iter()
            // .filter(|(_, p)| from.is_none() || Some(p.local_addr()) == from)
            // .filter(|(_, p)| to.is_none() || Some(p.peer_addr()) == to)
            .filter(|(_, p)| p.active_dcid_seq.is_some())
            .filter(|(_, p)| p.probing_required())
            // .map(|(pid, p)| (pid, p.local_addr(), p.peer_addr()));
            .next()
    } else {
        None
    }
}

/// Get a path that has outstanding ACKs.
/// Attention: lost ACKs are only detected once conn::send_single has been run once
/// Gotcha: entries are not removed from recv_pkt_need_ack when an ACK is generated. They are only
/// removed once the sent ACK got acked. pns.ack_elicited is false if an ACK is already in-flight.
fn get_path_with_queued_acks(conn: &Connection) -> Option<(usize, &Path)> {
    if !conn.is_established() {
        return None;
    }
    conn
        .paths
        .iter()
        .filter(|(_, p)| p.active_scid_seq.is_some())
        .filter(|(_, p)| conn
            .pkt_num_spaces
            .spaces
            .get(Epoch::Application, p.active_scid_seq.unwrap())
            .map(|pns| pns.recv_pkt_need_ack.len() > 0 && pns.ack_elicited)
            .unwrap_or(false)
        )
        .next()
}

/// Requests an ACK-elicitig packet on the frist path that has not sent
/// an ACK-eliciting packet in the last N ms.
pub fn probe_idle_paths(conn: &mut Connection, timeout: Duration) -> Option<(usize, SocketAddr, SocketAddr)> {
    let idle_pid = conn.paths.iter()
        .filter(|(_, p)| {
            p.recovery
                .last_sent_of_ack_eliciting_pkt()
                .map(|s| timeout.saturating_sub(s.elapsed()) == Duration::ZERO)
                .unwrap_or(false)
        })
        .nth(0)
        .map(|(pid, _)| pid);

    if let Some(pid) = idle_pid {
        let p = conn.paths.get_mut(pid).unwrap();
        let addrs = (p.local_addr(), p.peer_addr());
        let cwnd_av = p.recovery.cwnd_available();
        if cwnd_av > 0 && p.recovery.pto_count == 0 {
            debug!("MinRTT ping idle path {} with cwnd_av={}, pto={}", pid, p.recovery.cwnd_available(), p.recovery.pto_count);
            conn.send_ack_eliciting_on_path(addrs.0, addrs.1).unwrap();
            return Some((pid, addrs.0, addrs.1));
        }
    }
    None
}

/// 3 = max paths
pub type SchedulingDecisions = [u64; 3];

///
pub trait MultipathScheduler: Debug {
    ///
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)>;

    /// Returns the number of times each path was proposed for sending between
    /// each call of this function
    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions;

    /// send
    fn send(
        &mut self, conn: &mut Connection, out: &mut [u8],
    ) -> Result<(usize, SendInfo)> {
        let (from, to, _) = match self.get_best_path(conn) {
            Some(path) => path,
            None => return Err(crate::Error::Done),
        };

        conn.send_on_path(out, Some(from), Some(to))
    }
}

/// Default MinRTT scheduler
#[derive(Debug, Default)]
pub struct MinRTT {
    decisions: SchedulingDecisions,

    idle_probe_timeout: Duration,
}

impl MinRTT {
    /// new minrtt scheduler
    pub fn new() -> Self {
        MinRTT { decisions: [0,0,0], idle_probe_timeout: Duration::from_millis(100) }
    }
    /// Internal get_best_path method,
    /// Taken from [`Connection::get_send_path_id()`]
    fn _get_best_path<'a>(&mut self, conn: &'a Connection) -> Option<(usize, &'a Path)> {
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
            log::trace!("MinRTT: dgram_send_queue={}, min_cwnd={}", conn.dgram_send_queue_len(), min_cwnd);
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
}

impl MultipathScheduler for MinRTT {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("MinRTT: probe path {}", pid);
            self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        if let Some(p) = probe_idle_paths(conn, self.idle_probe_timeout) {
            self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_path = self._get_best_path(conn);
        let acks_path = get_path_with_queued_acks(conn);

        let (pid, path, instr) = match (best_path, acks_path) {
            (Some((best_pid, _)), Some((acks_pid, p))) => {
                if best_pid == acks_pid {
                    (acks_pid, Some(p), SendInstructions::all())
                } else {
                    (acks_pid, Some(p), SendInstructions::only_acks())
                }
            },

            (Some((pid, p)), None) => {
                (pid, Some(p), SendInstructions::all())
            },

            (None, Some((pid, p))) => {
                (pid, Some(p), SendInstructions::only_acks())
            },

            _ => (0, None, SendInstructions::all()),
        };

        if path.is_some() {
            self.decisions[pid] += 1;
        }

        if log_enabled!(log::Level::Debug) {
            let best_pid = best_path.map(|(pid, _)| pid);
            let acks_pid = acks_path.map(|(pid, _)| pid);
            let decision = if path.is_some() {
                format!("{} {:?}", pid, instr)
            } else {
                "None".to_string()
            };
            log::debug!("MinRTT: select P{} (best={:?} acks={:?})", decision, best_pid, acks_pid);
        }

        path.map(|p| (p.local_addr(), p.peer_addr(), instr))
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        let d = self.decisions;
        self.decisions = [0,0,0];
        d
    }
}
#[derive(Debug)]
/// Round robin multipath scheduler
pub struct RoundRobin {
    decisions: SchedulingDecisions,
    prev_path: usize,
}

impl Default for RoundRobin {
    fn default() -> Self {
        Self::new()
    }
}

impl RoundRobin {
    /// Create a new RoundRobin multipath scheduler
    pub fn new() -> RoundRobin {
        RoundRobin { decisions: [0,0,0], prev_path: 0 }
    }

    fn get_best_data_path<'a>(&mut self, conn: &'a Connection, consider_unavailable: bool, consider_full_cwnd: bool) -> Option<usize> {
        // let mut consider_standby = false; // TODO: implement
        let av_paths: Vec<_> = conn
                .paths
                .iter()
                .filter(|(path_id, p)| {
                    trace!("RR({}, {}): P{} status={:?} active={} ({:?} {:?} {}) cwnd={}/{} pto_count={}",
                        consider_unavailable, consider_full_cwnd,
                        path_id, p.status(),
                        p.active(),
                        "?", "?", p.active_dcid_seq.is_some(),
                        p.recovery.cwnd_available(), p.recovery.cwnd(), p.recovery.pto_count);

                    if !consider_unavailable && p.status() != PathStatus::Available {
                        return false;
                    }
                    if !consider_full_cwnd && p.recovery.cwnd_available() == 0 {
                        return false;
                    }
                    p.active()
                })
                .collect();

        if av_paths.is_empty() {
            trace!("RR: no path for stream data available");
            return None
        }
        let (path_id, path) =
            av_paths.iter().find(|(path_id, _)| *path_id > self.prev_path).unwrap_or(&av_paths[0]);
        self.prev_path = *path_id;
        trace!("RR: select P{} ({} av_paths), {} -> {}", path_id, av_paths.len(), path.local_addr(), path.peer_addr());
        return Some(*path_id);
    }

    fn get_best_ack_path<'a>(&mut self, conn: &'a Connection) -> Option<usize> {
        // When using multiple packet number spaces, let's force ACK_MP sending
        // on their corresponding paths.
        if conn.is_multipath_enabled() {
            if let Some(pid) =
                conn.pkt_num_spaces
                    .spaces
                    .application_data_space_ids()
                    .find_map(|seq| {
                        conn.pkt_num_spaces
                            .is_ready(crate::packet::Epoch::Application, Some(seq))
                            .then(|| {
                                conn.ids.get_scid(seq).ok().and_then(|e| {
                                    e.path_id.and_then(|pid| {
                                        conn.paths.get(pid).ok().and_then(|p| {
                                            (p.active() && p.status() == PathStatus::Available).then_some(pid)
                                        })
                                    })
                                })
                            })
                            .flatten()
                    })
            {
                trace!("RR: schedule ACKs on path {}", pid);
                return Some(pid);
            }
        }
        // trace!("RR: not scheduling path for ACKs");
        None
    }

    fn get_sp_fallback<'a>(&mut self, conn: &'a Connection) -> Option<usize> {
        // Get a path for single-path connections
        if let Some((pid, _p)) = conn.paths.get_active_with_pid() {
            trace!("RR: SP fallback: path {}", pid);
            Some(pid)
        } else {
            trace!("RR: SP fallback: no path");
            None
        }
    }
}


impl MultipathScheduler for RoundRobin {
    fn get_best_path<'a>(&mut self, conn: &'a mut Connection) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("RR probe path {}", pid);
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        if !conn.paths.multipath() {
            return resolve_pid(conn, self.get_sp_fallback(conn));
        }

        let dgrams_to_emit = conn.dgram_send_queue.has_pending();
        let stream_to_emit = conn.streams.has_flushable();
        let scheduled_pid = if dgrams_to_emit || stream_to_emit {
            self.get_best_data_path(conn, false, false)
        } else {
            self.get_best_ack_path(conn)
        }
        .or_else(|| self.get_best_data_path(conn, false, true));

        resolve_pid(conn, scheduled_pid)
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        self.decisions
    }

}

fn resolve_pid<'a>(conn: &'a Connection, path_id: Option<usize>) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
    let path_id = path_id?;
    let path = conn.paths.get(path_id).ok()?;
    Some((path.local_addr(), path.peer_addr(), SendInstructions::all()))
}

/// The blest scheduler
#[derive(Debug)]
pub struct Blest {
    decisions: SchedulingDecisions,
    /// correction factor (in percent)
    lambda_100: usize,
    lambda_100_min: usize,
    lambda_100_max: usize,
    delta_lambda_bad: usize,
    delta_lambda_good: usize,
    last_retrans: usize,
    last_lambda_update: Instant,
}

impl Default for Blest {
    fn default() -> Self {
        Self::new()
    }
}

impl Blest {
    ///
    pub fn new() -> Blest {
        Blest {
            decisions: [0,0,0],
            lambda_100: 120,
            lambda_100_min: 100,
            lambda_100_max: 130,
            delta_lambda_bad: 4,
            delta_lambda_good: 1,
            last_retrans: 0,
            last_lambda_update: Instant::now(),
        }
    }

    fn update_lambda(&mut self, retrans_count: usize, rtt: Duration) {
        // let now = Instant::now();

        if self.last_lambda_update.elapsed() < rtt {
            return;
        }

        self.last_lambda_update = Instant::now();

        if retrans_count > self.last_retrans {
            // slow down path
            self.lambda_100 += self.delta_lambda_bad;
        } else {
            // use path more
            self.lambda_100 -= self.delta_lambda_good;
        }

        self.lambda_100 = self
            .lambda_100
            .clamp(self.lambda_100_min, self.lambda_100_max);
    }
}

impl MultipathScheduler for Blest {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        // if any paths require a probing packet, schedule one
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("BLEST probe path {}", pid);
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        let mut minrtt = MinRTT::new();

        let (best_id, best_path) = minrtt._get_best_path(conn)?;

        let (fast_id, fast_path) = conn
            .paths
            .iter()
            .filter(|(_, p)| p.active())
            .min_by_key(|(_, p)| p.recovery.rtt())?;
        log::trace!(
            "BLEST fast path: {} -> {}",
            fast_path.local_addr(),
            fast_path.peer_addr()
        );

        // BLEST and minRTT don't agree on the best path
        if fast_id != best_id {
            self.update_lambda(conn.retrans_count, fast_path.recovery.rtt());

            // number of roundtrips the fast subflow will do in the same time as the
            // slow subflow will do one roundtrip
            let num_rtts: usize = (best_path.recovery.rtt().as_micros()
                / fast_path.recovery.rtt().as_micros())
                as usize;

            // let mss_slow = best_path.recovery.max_datagram_size();
            let mss_fast = fast_path.recovery.max_datagram_size();

            // cwnd is already in multiples of mss, so do not multiply
            let cwnd = fast_path.recovery.cwnd();
            let fast_bytes_estimate =
                (cwnd + ((num_rtts - 1) / 2) * mss_fast) * num_rtts;

            // scale with lambda
            let fast_bytes_estimate =
                (fast_bytes_estimate * self.lambda_100) / 100;

            // available_bytes in the send window is just conn.tx_cap ?
            // => NO! conn.tx_cap is only relevant for send_stream.
            // will always be 0 here since techically we cannot send anymore

            // TODO:: bytes_in_flight is technically private, find better calculation using
            // Path::cwnd and Path::cwnd_available
            let inflight_slow = best_path.recovery.bytes_in_flight();
            let available_bytes: usize = conn
                .paths
                .iter()
                .filter(|(_, p)| p.active())
                .map(|(_, p)| p.recovery.cwnd())
                .filter(|cwnd| *cwnd != std::usize::MAX)
                .sum();

            let available_bytes = available_bytes - inflight_slow;

            trace!(
                "numrtts={} mss={} cwnd={} lambda={} fast_bytes={} available_bytes={}",
                num_rtts,
                mss_fast,
                fast_path.recovery.cwnd(),
                self.lambda_100,
                fast_bytes_estimate,
                available_bytes
            );

            if fast_bytes_estimate > available_bytes {
                log::trace!("BLEST don't send on path {}", best_id);
                return None;
            }
        }

        log::trace!(
            "BLEST send best path: {}, {} -> {}",
            best_id,
            best_path.local_addr(),
            best_path.peer_addr()
        );

        // BLEST and MinRTT agree on the best path or we send on the slower path,
        // even though fastest path is not available
        Some((best_path.local_addr(), best_path.peer_addr(), SendInstructions::all()))
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        self.decisions
    }
}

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
        Self { decisions: [0,0,0], best_path: None }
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
                    }
                };

                if path.recovery.pto_count > 0 || path.recovery.cwnd_available() == usize::MAX {
                    debug!("Switch from P{} to P{} due to PTO", self.best_path.unwrap(), best_pid);
                    return Some(best_pid);
                }

                let rtt = path.recovery.rtt();
                let limit  = max(rtt - rtt.mul_f32(Self::RTT_MARGIN_PERC), Self::RTT_MARGIN_MIN);

                if limit > best_rtt {
                    debug!("Switch from P{} to P{} due to RTT {:?} > {:?}",
                        self.best_path.unwrap(), best_pid,
                        rtt, best_rtt);
                    Some(best_pid)
                } else {
                    debug!("Sticking to P{} compared to P{} due to RTT {:?} < {:?}",
                        self.best_path.unwrap(), best_pid,
                        rtt, best_rtt);
                    Some(pid)
                }
            },
        };

        self.best_path
    }

    fn current_best_path<'a>(&mut self, conn: &'a Connection) -> Option<(usize, Duration)> {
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
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("BestPath: probe path {}", pid);
            self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        if let Some(p) = probe_idle_paths(conn, Duration::from_millis(100)) {
            self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_pid = self._get_best_path(conn);
        let acks_path = get_path_with_queued_acks(conn);

        let (pid, instr) = match (best_pid, acks_path) {
            (Some(best_pid), Some((acks_pid, _))) => {
                if best_pid == acks_pid {
                    (Some(acks_pid), SendInstructions::all())
                } else {
                    (Some(acks_pid), SendInstructions::only_acks())
                }
            },

            (Some(pid), None) => {
                (Some(pid), SendInstructions::all())
            },

            (None, Some((pid, _))) => {
                (Some(pid), SendInstructions::only_acks())
            },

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
            log::debug!("BestPath: return P{} (best={:?} acks={:?})", decision, best_pid, acks_pid);
        }

        pid.map(|pid| {
            let p = conn.paths.get(pid).unwrap();
            (p.local_addr(), p.peer_addr(), instr)
        })
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        let d = self.decisions;
        self.decisions = [0,0,0];
        d
    }
}

#[cfg(test)]
mod tests {}
