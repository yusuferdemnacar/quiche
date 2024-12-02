// Copyright (C) 2019, Cloudflare, Inc.
// All rights reserved.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions are
// met:
//
//     * Redistributions of source code must retain the above copyright notice,
//       this list of conditions and the following disclaimer.
//
//     * Redistributions in binary form must reproduce the above copyright
//       notice, this list of conditions and the following disclaimer in the
//       documentation and/or other materials provided with the distribution.
//
// THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS
// IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO,
// THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR
// PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR
// CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL,
// EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO,
// PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR
// PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF
// LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING
// NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
// SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

//! Low Extra Delay Background Transport (LEDBAT)

use std::cmp::max;
use std::cmp::min;
use std::collections::VecDeque;
use std::time::Duration;
use std::time::Instant;

use crate::packet;

use crate::recovery::Acked;
use crate::recovery::CongestionControlOps;
use crate::recovery::Recovery;

const BASE_HISTORY: usize = 10;
const TARGET: Duration = Duration::from_millis(100);
const GAIN: f64 = 1.0;
const ALLOWED_INCREASE: f64 = 1.0;

#[derive(Debug)]
struct DelaySample {
    received_at: Instant,
    delay: Duration,
}

#[derive(Debug, Default)]
pub struct State {
    base_delays: VecDeque<Duration>,

    last_rollover: Option<Instant>,

    current_delays: VecDeque<DelaySample>,

    pub owd_report: Option<Vec<u64>>,
}

pub static LEDBAT: CongestionControlOps = CongestionControlOps {
    on_init,
    reset,
    on_packet_sent,
    on_packets_acked,
    congestion_event,
    collapse_cwnd,
    checkpoint,
    rollback,
    has_custom_pacing,
    debug_fmt,
};


pub fn on_init(_r: &mut Recovery) {
    //    # cwnd is the amount of data that is allowed to be
    //    # outstanding in an RTT and is defined in bytes.
    //    -> r.congestion_window
    //    # CTO is the congestion timeout value.

    //    create current_delays list with CURRENT_FILTER elements
    //    create base_delays list with BASE_HISTORY number of elements
    //    initialize elements in base_delays to +INFINITY
    //    initialize elements in current_delays according to FILTER()
    //    last_rollover = -INFINITY # More than a minute in the past
    //    flightsize = 0
    //    cwnd = INIT_CWND * MSS
    //    CTO = 1 second
}

pub fn reset(r: &mut Recovery) {
    r.ledbat_state = State::default();
    r.congestion_window = initial_window(r);
}

fn initial_window(r: &Recovery) -> usize {
    r.max_datagram_size * super::INITIAL_WINDOW_PACKETS
}

pub fn on_packet_sent(r: &mut Recovery, sent_bytes: usize, _now: Instant) {
    r.bytes_in_flight += sent_bytes;
}

fn on_packets_acked(
    r: &mut Recovery, packets: &mut Vec<Acked>, _epoch: packet::Epoch, now: Instant,
) {
    //    # flightsize is the amount of data outstanding before this ACK
    //    #    was received and is updated later;
    //    # bytes_newly_acked is the number of bytes that this ACK
    //    #    newly acknowledges, and it MAY be set to MSS.
    let bytes_newly_acked: usize = packets.iter().map(|p| p.size).sum();

    let flightsize = r.bytes_in_flight;

    //    for each delay sample in the acknowledgement:
    //        delay = acknowledgement.delay
    //        update_base_delay(delay)
    //        update_current_delay(delay)
    if r.ledbat_state.owd_report.is_some() {
        let report = r.ledbat_state.owd_report.take().unwrap();
        for owd in report {
            let owd_duration = Duration::from_micros(owd);
            update_base_delay(r, now, owd_duration);
            update_current_delay(r, now, owd_duration);
        }
    }

    //    queuing_delay = FILTER(current_delays) - MIN(base_delays)
    //    off_target = (TARGET - queuing_delay) / TARGET
    //    cwnd += GAIN * off_target * bytes_newly_acked * MSS / cwnd

    let queuing_delay = filtered_current_delay(r).saturating_sub(min_base_delay(r));
    let off_target = (TARGET.as_secs_f64() - queuing_delay.as_secs_f64()) / TARGET.as_secs_f64();

    let cwnd_change = GAIN * off_target * bytes_newly_acked as f64 * r.max_datagram_size as f64 / r.congestion_window as f64;
    r.congestion_window += cwnd_change as usize;

    // TODO: enable max_allowed_cwnd
    //    max_allowed_cwnd = flightsize + ALLOWED_INCREASE * MSS
    //    cwnd = min(cwnd, max_allowed_cwnd)
    //    cwnd = max(cwnd, MIN_CWND * MSS)
    //    flightsize = flightsize - bytes_newly_acked
    let max_allowed_cwnd = flightsize + (ALLOWED_INCREASE * r.max_datagram_size as f64) as usize;
    r.congestion_window = min(r.congestion_window, max_allowed_cwnd);
    r.congestion_window = max(r.congestion_window, initial_window(r));

    // Update bytes-in-flight
    for pkt in packets.drain(..) {
        r.bytes_in_flight = r.bytes_in_flight.saturating_sub(pkt.size);
    }

    // update_CTO()
}

fn congestion_event(
    r: &mut Recovery, _lost_bytes: usize, time_sent: Instant,
    _epoch: packet::Epoch, now: Instant,
) {
    //    on data loss:
    //    # at most once per RTT
    //    cwnd = min (cwnd, max (cwnd/2, MIN_CWND * MSS))
    //    if data lost is not to be retransmitted:
    //        flightsize = flightsize - bytes_not_to_be_retransmitted
    // We don't need to be TCP-friendly

    if !r.in_congestion_recovery(time_sent) {
        r.congestion_recovery_start_time = Some(now);

        r.congestion_window = min(r.congestion_window, max(r.congestion_window/2, initial_window(r)))
    }
}

pub fn collapse_cwnd(r: &mut Recovery) {
    r.congestion_window = r.max_datagram_size * crate::recovery::MINIMUM_WINDOW_PACKETS;
}

fn checkpoint(_r: &mut Recovery) {}

fn rollback(_r: &mut Recovery) -> bool {
    true
}

fn has_custom_pacing() -> bool {
    false
}

fn debug_fmt(r: &Recovery, f: &mut std::fmt::Formatter) -> std::fmt::Result {
    let current_delay = filtered_current_delay(r);
    let base_delay = min_base_delay(r);
    let queuing_delay = current_delay.saturating_sub(base_delay);
    write!(
        f,
        "ledbat={{ queuing={} current={} base={} (ms)}} ",
        queuing_delay.as_millis(), current_delay.as_millis(), base_delay.as_millis(),
    )
}


fn update_current_delay(r: &mut Recovery, now: Instant, delay: Duration) {
    let s = &mut r.ledbat_state;

    let srtt = match r.smoothed_rtt {
        Some(v) => v,
        None => return,
    };

    // Only keep samples from the last RTT.
    loop {
        if match s.current_delays.front() {
            Some(d) => d.received_at.elapsed() < srtt,
            None => break,
        } {
            s.current_delays.pop_front();
        } else {
            break
        }
    }

    s.current_delays.push_back(DelaySample { received_at: now, delay });
}

fn update_base_delay(r: &mut Recovery, now: Instant, base_delay: Duration) {
    //    # Maintain BASE_HISTORY delay-minima.
    //    # Each minimum is measured over a period of a minute.
    //    # 'now' is the current system time
    //    if round_to_minute(now) != round_to_minute(last_rollover)
    //        last_rollover = now
    //        delete first item in base_delays list
    //        append delay to base_delays list
    //    else
    //        base_delays.tail = MIN(base_delays.tail, delay)

    let s = &mut r.ledbat_state;

    let update = match s.last_rollover {
        None => true,
        Some(rollover) => rollover.elapsed() > Duration::from_secs(60),
    };

    if update {
        s.last_rollover = Some(now);
        if s.base_delays.len() == BASE_HISTORY {
            s.base_delays.pop_front();
        }

        s.base_delays.push_back(base_delay);
        trace!("LEDBAT rollover: base_delays={:?}", s.base_delays)
    } else {
        let b = s.base_delays.back_mut().unwrap();
        // trace!("LEDBAT base_delay update: current={b:?}, update={base_delay:?}");
        *b = min(*b, base_delay);
    }
}

fn filtered_current_delay(r: &Recovery) -> Duration {
    let alpha = 0.333;
    let mut it = r.ledbat_state.current_delays.iter().map(|d| d.delay.as_secs_f64());
    let first = it.next().unwrap_or(0.0);
    let ewma = it.fold(first, |avg, sample| alpha * sample + (1.0 - alpha) * avg);
    Duration::from_secs_f64(ewma)
}

fn min_base_delay(r: &Recovery) -> Duration {
    *r.ledbat_state.base_delays.iter().min().unwrap_or(&Duration::MAX)
}

#[cfg(test)]
mod tests {
}
