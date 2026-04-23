use itertools::Itertools;
use std::{cmp::max, collections::VecDeque};

use crate::frame::Frame;

#[derive(Debug, Default)]
pub struct CFFast {}

impl CFFast {}

impl super::FrameScheduler for CFFast {
    fn schedule(
        &mut self, state: &mut crate::scheduler::MPConnState,
    ) -> crate::Result<()> {
        // Reset the control frame assignment
        state.clear_frame_queue();

        let ordered_pids: Vec<_> = state
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt())
            .map(|(pid, _p)| *pid)
            .collect();

        // Only leave zero-size control frames (if alone in a packete) in state.unassigned_control_frames
        // (potentially large ACKs).
        // Move ack-eliciting control frames (that count as in-flight) to `ack_eliciting_cfs`.
        let mut ack_eliciting_cfs = VecDeque::new();
        // let ack_eliciting_wire_len
        state.unassigned_control_frames.retain(|f| match f {
            Frame::ACK { .. }
            | Frame::ACKMP { .. }
            | Frame::ConnectionClose { .. }
            | Frame::ApplicationClose { .. } => true,
            _ => {
                ack_eliciting_cfs.push_back(f.clone());
                false
            },
        });

        let mut pid_most_cwnd = None;
        for pid in ordered_pids {
            let path = state.paths.get_mut(&pid).unwrap();

            pid_most_cwnd = max(pid_most_cwnd, Some(path.cwnd_capacity()));

            // Assign zero size control frames (e.g. ACKs) to the fastest path; zero_size_cfs is drained.
            path.control_queue
                .append(&mut state.unassigned_control_frames);

            // Account for packet overhead
            let mut cwnd_available = path.cwnd_capacity() as isize - 50;
            while let Some(f) = ack_eliciting_cfs.pop_front() {
                cwnd_available -= f.wire_len() as isize;
                if cwnd_available >= 0 {
                    path.control_queue.push_back(f);
                } else {
                    ack_eliciting_cfs.push_front(f);
                    // Continue with the next path
                    break;
                }
            }
        }

        // If no path had sufficient cwnd, assign it to the one with most, hoping for the best
        if !state.unassigned_control_frames.is_empty() {
            trace!("CFFast: last resort, push to {pid_most_cwnd:?}");
            if let Some(pid) = pid_most_cwnd {
                let path = state.paths.get_mut(&pid).unwrap();
                path.control_queue
                    .append(&mut state.unassigned_control_frames);
            }
        }

        Ok(())
    }
}
