//! Sends every DATAGRAM on every path, also the ones the peer has already acknowledged on another path, as TS 23.501's Redundant mode does.

use super::datagrams::assign_control_frames;
use super::datagrams::push_standing_dgram_tokens;
use super::AckedDgrams;
use super::FrameScheduler;
use super::MPConnState;

/// Like `RedundantDgram`, but a path that falls behind also sends the datagrams the peer has already acknowledged on another path, which `RedundantDgram` skips.
#[derive(Debug)]
pub struct DuplicateDgram;

impl FrameScheduler for DuplicateDgram {
    fn schedule(&mut self, state: &mut MPConnState) -> crate::Result<()> {
        assign_control_frames(state, None);
        push_standing_dgram_tokens(state, AckedDgrams::Send)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::datagrams::testing::*;
    use crate::scheduler::SchedulerImpl;

    fn duplicate_dgram() -> [SchedulerImpl; 1] {
        [SchedulerImpl::Frame(Box::new(DuplicateDgram))]
    }

    #[test]
    fn every_datagram_leaves_on_every_path() {
        let mut pipe = two_path_pipe();
        queue_datagrams(&mut pipe, 5);

        send_round(&mut pipe, &mut duplicate_dgram());

        assert_eq!(sent_per_path(&pipe), [5, 5]);
        assert_eq!(received(&mut pipe), 10);
    }

    #[test]
    fn acknowledged_datagrams_still_leave_on_a_lagging_path() {
        let mut pipe = two_path_pipe();
        let mut schedulers = duplicate_dgram();
        set_second_path_status(&mut pipe, crate::PathStatus::Standby);
        queue_datagrams(&mut pipe, 5);
        send_round(&mut pipe, &mut schedulers);
        pipe.advance().unwrap();

        set_second_path_status(&mut pipe, crate::PathStatus::Available);
        send_round(&mut pipe, &mut schedulers);

        assert_eq!(sent_per_path(&pipe), [5, 5]);
    }

    #[test]
    fn copies_are_dropped_once_no_path_still_needs_them() {
        let mut pipe = two_path_pipe();
        let mut schedulers = duplicate_dgram();
        set_second_path_status(&mut pipe, crate::PathStatus::Standby);
        queue_datagrams(&mut pipe, 5);
        send_round(&mut pipe, &mut schedulers);
        pipe.advance().unwrap();

        // Path 1 has not sent them yet, so their copies stay.
        assert_eq!(pipe.client.dgram_send_queue.held_from(0).count(), 5);

        set_second_path_status(&mut pipe, crate::PathStatus::Available);
        send_round(&mut pipe, &mut schedulers);
        pipe.advance().unwrap();

        // Both paths have sent them, and the peer has acknowledged them.
        assert_eq!(pipe.client.dgram_send_queue.held_from(0).count(), 0);
    }

    #[test]
    fn a_closing_path_holds_no_copies() {
        let mut pipe = two_path_pipe();
        set_second_path_status(&mut pipe, crate::PathStatus::Standby);
        queue_datagrams(&mut pipe, 5);
        send_round(&mut pipe, &mut duplicate_dgram());

        // Path 1 has not sent them and now never will, so their acknowledgements drop them.
        abandon_second_path(&mut pipe);
        pipe.advance().unwrap();

        assert_eq!(pipe.client.dgram_send_queue.held_from(0).count(), 0);
    }
}
