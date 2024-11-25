use std::{
    collections::VecDeque,
    net::SocketAddr,
    time::{self, Duration, Instant},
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
            decisions: [0, 0, 0],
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
        if let Some((pid, p)) = super::get_probing_path(conn) {
            log::debug!("BLEST probe path {}", pid);
            return Some((
                p.local_addr(),
                p.peer_addr(),
                SendInstructions::all(),
            ));
        }

        let mut minrtt = super::MinRTT::new();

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
        Some((
            best_path.local_addr(),
            best_path.peer_addr(),
            SendInstructions::all(),
        ))
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        self.decisions
    }
}
