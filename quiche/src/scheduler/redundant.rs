use std::collections::{HashSet, VecDeque};

use itertools::Itertools;

use crate::{
    scheduler::{DataToken, MPStreamRange},
    Error,
};

use super::FrameScheduler;

#[derive(Debug)]
pub struct Redundant {
    // (pid where frame has been sent on, stream id, stream range)
    #[allow(dead_code)]
    send_redundantly: VecDeque<(usize, u64, MPStreamRange)>,
    // Sum of data in needs_redundancy
    known_streams: HashSet<u64>,
}

impl Default for Redundant {
    fn default() -> Self {
        Self {
            send_redundantly: VecDeque::with_capacity(10),
            known_streams: HashSet::new(),
        }
    }
}

/// Schedules streams in priority-order and takes care to send the same data on each path.
impl FrameScheduler for Redundant {
    fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
        let ordered_pids: Vec<_> = state
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt())
            .map(|(pid, p)| (*pid, p.cwnd_available() > 0))
            .collect();

        if ordered_pids.is_empty() {
            return Err(Error::Done);
        }

        // Schedule control frames on the fastest path that has cwnd available (or on the fastest path)
        let no_path_has_cwnd =
            !ordered_pids.iter().any(|(_, cwnd_av)| *cwnd_av);
        for (pid, cwnd_av) in ordered_pids.iter() {
            // Send the control frames on the path with free cwnd or one the fastest path.
            if *cwnd_av || no_path_has_cwnd {
                state
                    .paths
                    .get_mut(pid)
                    .unwrap()
                    .control_queue
                    .append(&mut state.unassigned_control_frames);
                break;
            }
        }

        let stream_ids: HashSet<_> = state.streams.keys().copied().collect();
        if self.known_streams.is_superset(&stream_ids) {
            // no new stream, nothing more to do
            return Ok(());
        }

        trace!("Redundant: recalculate schedule");

        state.clear_token_queue();

        let mut epoch = 0;
        for (pid, _) in ordered_pids.iter() {
            for (_, streams) in state.stream_priority_groups() {
                epoch += 1;
                for stream in streams.iter() {
                    let token = DataToken::Stream {
                        stream_id: stream.id(),
                        offset: Some(0),
                        length: Some(u64::MAX), // Send until the stream is finished
                    };
                    // Returns new estimated cwnd
                    state.push_back_token(*pid, epoch, token)?;
                    self.known_streams.insert(stream.id());
                }
            }
        }

        Ok(())
    }
}
