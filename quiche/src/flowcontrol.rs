// Copyright (C) 2021, Cloudflare, Inc.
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

use std::time::Duration;
use std::time::Instant;

#[cfg(feature = "qlog")]
use qlog::events::quic::FlowControlUpdated;

#[derive(Debug,Copy,Clone)]
pub enum AutotuneStrategy {
    // Don't change `window`.
    Disabled,

    // Increase the window to `reactive_window_increase_factor=2`x if another
    // update happened within the last `reactive_window_trigger_factor` RTTs
    // (quiche default).
    Reactive,

    // Epoch algorithm. Increase window if the current window would be filled
    // within the next 4 RTTs.
    Proactive,
}

impl std::str::FromStr for AutotuneStrategy {
    type Err = crate::Error;
    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        match name.to_lowercase().as_str() {
            "disabled" => Ok(AutotuneStrategy::Disabled),
            "reactive" => Ok(AutotuneStrategy::Reactive),
            "proactive" => Ok(AutotuneStrategy::Proactive),
            _ => Err(crate::Error::FlowControl),
        }
    }
}

#[derive(Debug,Copy,Clone)]
pub struct FlowControlConfig {
    // The initial connection receive window.
    pub initial_connection_window: u64,

    // The initial stream receive window.
    pub initial_stream_window: u64,

    // A window update is triggered once the available bytes drop
    // below `(window_update_threshold/100) * receive_window`.
    pub window_update_threshold: u64,

    // Autotune strategy.
    pub autotune_strategy: AutotuneStrategy,

    // When autotuning the receiver window, decide how much we increase
    // the window.
    pub autotune_increase_factor: u64,

    // When autotuning the receiver window, check if the last update is within
    // RTT * this constant.
    pub reactive_rtt_trigger_factor: u32,
}

impl Default for FlowControlConfig {
    fn default() -> Self {
        Self {
            // Same as DEFAULT_CONNECTION_WINDOW
            initial_connection_window: 48 * 1024,
            // Same as DEFAULT_STREAM_WINDOW
            initial_stream_window: 32 * 1024,
            autotune_increase_factor: 2,
            reactive_rtt_trigger_factor: 2,
            window_update_threshold: 50,
            autotune_strategy: AutotuneStrategy::Reactive,
        }
    }
}

#[derive(Default, Debug)]
pub struct FlowControl {
    /// Total consumed bytes by the receiver.
    consumed: u64,

    /// Flow control limit.
    max_data: u64,

    /// The receive window. This value is used for updating
    /// flow control limit.
    window: u64,

    /// The maximum receive window.
    max_window: u64,

    /// Last update time of max_data for autotuning the window.
    last_update: Option<Instant>,

    config: FlowControlConfig,

    #[cfg(feature = "qlog")]
    qlog_event: Option<FlowControlUpdated>,

    // Proactive autotune algorithm
    epoch_start: Option<Instant>,
    epoch_consumed: u64,
}

impl FlowControl {
    pub fn new(max_data: u64, window: u64, max_window: u64, config: &FlowControlConfig) -> Self {
        Self {
            max_data,

            window,

            max_window,

            #[cfg(feature = "qlog")]
            qlog_event: Some(FlowControlUpdated {
                stream_id: None,
                max_data: Some(max_data),
                window: Some(window),
                max_window: Some(max_window),
            }),

            config: *config,

            ..Default::default()
        }
    }

    /// Returns the current window size.
    pub fn window(&self) -> u64 {
        self.window
    }

    /// Returns the current flow limit.
    pub fn max_data(&self) -> u64 {
        self.max_data
    }

    /// Returns total consumed bytes by the receiver
    pub fn consumed(&self) -> u64 {
        self.consumed
    }

    /// Update consumed bytes.
    pub fn add_consumed(&mut self, consumed: u64) {
        self.consumed += consumed;
        self.epoch_start.get_or_insert(Instant::now());
    }

    /// Returns true if the flow control needs to update max_data.
    ///
    /// This happens when the available window is smaller than the half
    /// of the current window.
    pub fn should_update_max_data(&self) -> bool {
        let available_window = self.max_data - self.consumed;
        available_window < (self.window * self.config.window_update_threshold / 100)
    }

    /// Returns the new max_data limit.
    pub fn max_data_next(&self) -> u64 {
        self.consumed + self.window
    }

    /// Commits the new max_data limit.
    pub fn update_max_data(&mut self, now: Instant) {
        self.max_data = self.max_data_next();
        self.last_update = Some(now);
        #[cfg(feature = "qlog")]
        {
            let ev = self.qlog_event.get_or_insert(
                FlowControlUpdated { ..Default::default() });
            ev.max_data = Some(self.max_data)
        }
    }

    /// Autotune the window size. When there is an another update
    /// within RTT x 2, bump the window x 1.5, capped by
    /// max_window.
    pub fn autotune_window(&mut self, now: Instant, rtt: Duration) {
        if let Some(new_window) = match self.config.autotune_strategy {
            AutotuneStrategy::Disabled => None,
            AutotuneStrategy::Reactive => self.autotune_window_reactive(now, rtt),
            AutotuneStrategy::Proactive => self.autotune_window_proactive(now, rtt),
        } {
            self.window = std::cmp::min(new_window, self.max_window);
            #[cfg(feature = "qlog")]
            {
                let ev = self.qlog_event.get_or_insert(
                    FlowControlUpdated { ..Default::default() });
                ev.window = Some(self.window);
            }
            // Proactive autotuning
            self.epoch_start(now);
        }
    }

    fn autotune_window_reactive(&mut self, now: Instant, rtt: Duration) -> Option<u64> {
        if let Some(last_update) = self.last_update {
            if now - last_update < rtt * self.config.reactive_rtt_trigger_factor {
                return Some(self.window * self.config.autotune_increase_factor);
            }
        }
        None
    }

    // Proactive autotuning
    fn autotune_window_proactive(&self, now: Instant, rtt: Duration) -> Option<u64> {
        if let Some(epoch_start) = self.epoch_start {
            let epoch_consumed = self.consumed - self.epoch_consumed;
            if self.consumed > self.window * self.config.window_update_threshold / 100 {
                let epoch_duration = now - epoch_start;
                let epoch_rate = epoch_consumed as f32 / epoch_duration.as_secs_f32();
                let available = self.max_data - self.consumed;
                if 4.0 * rtt.as_secs_f32() * epoch_rate > available as f32 {
                    //     debug!("should update window now: rate={}, in4rtt={}, left={}", epoch_rate,
                    //     4.0 * rtt.as_secs_f32() * epoch_rate, window_left);
                    return Some(self.window * self.config.autotune_increase_factor);
                }
            }
        }
        None
    }

    /// Start a new window autotune epoch.
    fn epoch_start(&mut self, now: Instant) {
        self.epoch_start = Some(now);
        self.epoch_consumed = self.consumed;
    }

    /// Make sure the lower bound of the window is same to
    /// the current window.
    pub fn ensure_window_lower_bound(&mut self, min_window: u64) {
        if min_window > self.window {
            self.window = min_window;
        }
    }

    #[cfg(feature = "qlog")]
    pub fn maybe_qlog(&mut self) -> Option<FlowControlUpdated> {
        self.qlog_event.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_data() {
        let fc = FlowControl::new(100, 20, 100, &FlowControlConfig::default());

        assert_eq!(fc.max_data(), 100);
    }

    #[test]
    fn should_update_max_data() {
        let mut fc = FlowControl::new(100, 20, 100, &FlowControlConfig::default());

        fc.add_consumed(85);
        assert!(!fc.should_update_max_data());

        fc.add_consumed(10);
        assert!(fc.should_update_max_data());
    }

    #[test]
    fn max_data_next() {
        let mut fc = FlowControl::new(100, 20, 100, &FlowControlConfig::default());

        let consumed = 95;

        fc.add_consumed(consumed);
        assert!(fc.should_update_max_data());
        assert_eq!(fc.max_data_next(), consumed + 20);
    }

    #[test]
    fn update_max_data() {
        let mut fc = FlowControl::new(100, 20, 100, &FlowControlConfig::default());

        let consumed = 95;

        fc.add_consumed(consumed);
        assert!(fc.should_update_max_data());

        let max_data_next = fc.max_data_next();
        assert_eq!(fc.max_data_next(), consumed + 20);

        fc.update_max_data(Instant::now());
        assert_eq!(fc.max_data(), max_data_next);
    }

    #[test]
    fn autotune_window() {
        let w = 20;
        let mut fc = FlowControl::new(100, w, 100, &FlowControlConfig::default());

        let consumed = 95;

        fc.add_consumed(consumed);
        assert!(fc.should_update_max_data());

        let max_data_next = fc.max_data_next();
        assert_eq!(max_data_next, consumed + w);

        fc.update_max_data(Instant::now());
        assert_eq!(fc.max_data(), max_data_next);

        // Window size should be doubled.
        fc.autotune_window(Instant::now(), Duration::from_millis(100));

        let w = w * 2;
        let consumed_inc = 15;

        fc.add_consumed(consumed_inc);
        assert!(fc.should_update_max_data());

        let max_data_next = fc.max_data_next();
        assert_eq!(max_data_next, consumed + consumed_inc + w);
    }

    #[test]
    fn ensure_window_lower_bound() {
        let w = 20;
        let mut fc = FlowControl::new(100, w, 100, &FlowControlConfig::default());

        // Window doesn't change.
        fc.ensure_window_lower_bound(w);
        assert_eq!(fc.window(), 20);

        // Window changed to the new value.
        fc.ensure_window_lower_bound(w * 2);
        assert_eq!(fc.window(), 40);
    }
}
