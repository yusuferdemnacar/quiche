//! # Multipath Schedulers
//!
use crate::path::Path;
use crate::Connection;
use crate::Result;
use crate::SendInfo;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::time::Duration;
use std::time::Instant;

fn get_probing_path(conn: &Connection) -> Option<(SocketAddr, SocketAddr)> {
    if conn.is_established() {
        let mut probing = conn
            .paths
            .iter()
            // .filter(|(_, p)| from.is_none() || Some(p.local_addr()) == from)
            // .filter(|(_, p)| to.is_none() || Some(p.peer_addr()) == to)
            .filter(|(_, p)| p.active_dcid_seq.is_some())
            .filter(|(_, p)| p.probing_required())
            .map(|(_, p)| (p.local_addr(), p.peer_addr()));

        if let Some(pid) = probing.next() {
            return Some(pid);
        }
    }

    return None;
}

///
pub trait MultipathScheduler: Debug {
    ///
    fn get_best_path<'a>(
        &mut self, conn: &'a Connection,
    ) -> Option<(SocketAddr, SocketAddr)>;

    /// send
    fn send(
        &mut self, conn: &mut Connection, out: &mut [u8],
    ) -> Result<(usize, SendInfo)> {
        let (from, to) = match self.get_best_path(conn) {
            Some(path) => path,
            None => return Err(crate::Error::Done),
        };

        conn.send_on_path(out, Some(from), Some(to))
    }
}

/// Default MinRTT scheduler
#[derive(Debug, Default)]
pub struct MinRTT;

impl MinRTT {
    /// new minrtt scheduler
    pub fn new() -> Self {
        MinRTT
    }
    /// Internal get_best_path method,
    /// Taken from [`Connection::get_send_path_id()`]
    fn _get_best_path<'a>(
        &mut self, conn: &'a Connection,
    ) -> Option<(usize, &'a Path)> {
        // TODO: penalize slow subflows, by halving congestion window

        let mut consider_standby = false;
        loop {
            if let Some(p) = conn
                    .paths
                    .iter()
                    .filter(|(id, p)| {
                    log::trace!(
                        "path={} rtt={} cwnd={}/{} active={}",
                        id,
                        p.recovery.rtt().as_millis(),
                        p.recovery.cwnd_available(),
                        p.recovery.cwnd(),
                        p.active()
                    );
                        // Follow the filter provided as parameters.
                        // let local = from.map(|f| f == p.local_addr()).unwrap_or(true);
                        // let peer = to.map(|t| t == p.peer_addr()).unwrap_or(true);
                        // Favour non-standby paths first, only consider active ones with open CWND.
                        // local && peer &&
                    (consider_standby || !p.is_standby()) && p.active() && p.recovery.cwnd_available() > 0
                    })
                    // Lowest-latency first.
                    .min_by_key(|(_, p)| p.recovery.rtt())
            {
                log::trace!(
                    "minRTT best path: {}, {} -> {}",
                    p.0,
                    p.1.local_addr(),
                    p.1.peer_addr()
                );
                return Some(p);
            }
            if consider_standby || !conn.paths.consider_standby_paths() {
                return None;
            }
            consider_standby = true;
        }
    }
}

impl MultipathScheduler for MinRTT {
    fn get_best_path<'a>(
        &mut self, conn: &'a Connection,
    ) -> Option<(SocketAddr, SocketAddr)> {
        if let Some(p) = get_probing_path(conn) {
            log::debug!("MinRTT probe path: {} -> {}", p.0, p.1);
            return Some(p);
        }

        self._get_best_path(conn)
            .map(|(_, p)| (p.local_addr(), p.peer_addr()))
    }
}

/// The blest scheduler
#[derive(Debug)]
pub struct Blest {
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
        &mut self, conn: &'a Connection,
    ) -> Option<(SocketAddr, SocketAddr)> {
        // if any paths require a probing packet, schedule one
        if let Some(p) = get_probing_path(conn) {
            log::debug!("BLEST probe path: {} -> {}", p.0, p.1);
            return Some(p);
        }

        let mut minrtt = MinRTT;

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
        Some((best_path.local_addr(), best_path.peer_addr()))
    }
}

#[cfg(test)]
mod tests {}
