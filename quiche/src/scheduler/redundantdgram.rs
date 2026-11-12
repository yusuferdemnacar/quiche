//! Sends every DATAGRAM on every path.

use super::datagrams::assign_control_frames;
use super::datagrams::has_dgram_token;
use super::datagrams::STANDING_LEVEL;
use super::DataToken;
use super::FrameScheduler;
use super::MPConnState;

/// Keeps a standing DATAGRAM token with its own bookmark on every path, so each path sends every datagram the peer has not acknowledged yet.
#[derive(Debug)]
pub struct RedundantDgram;

impl FrameScheduler for RedundantDgram {
    fn schedule(&mut self, state: &mut MPConnState) -> crate::Result<()> {
        assign_control_frames(state, None);

        let start = state
            .datagrams
            .front_id()
            .unwrap_or_else(|| state.datagrams.next_id());
        let pids: Vec<usize> = state
            .paths
            .iter()
            .filter(|(_, path)| !has_dgram_token(path))
            .map(|(pid, _)| *pid)
            .collect();
        for pid in pids {
            let token = DataToken::Dgram {
                id: Some(start),
                count: Some(u64::MAX),
            };
            state.push_back_token(pid, STANDING_LEVEL, token)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::datagrams::testing::*;
    use crate::scheduler::SchedulerImpl;

    fn redundant_dgram() -> [SchedulerImpl; 1] {
        [SchedulerImpl::Frame(Box::new(RedundantDgram))]
    }

    #[test]
    fn every_datagram_leaves_on_every_path() {
        let mut pipe = two_path_pipe();
        queue_datagrams(&mut pipe, 5);

        send_round(&mut pipe, &mut redundant_dgram());

        assert_eq!(sent_per_path(&pipe), [5, 5]);
        assert_eq!(received(&mut pipe), 10);
    }

    #[test]
    fn only_unacknowledged_datagrams_are_sent_again() {
        let mut pipe = two_path_pipe();
        let mut schedulers = redundant_dgram();
        set_second_path_status(&mut pipe, crate::PathStatus::Standby);
        queue_datagrams(&mut pipe, 5);
        send_round(&mut pipe, &mut schedulers);
        pipe.advance().unwrap();
        queue_datagrams(&mut pipe, 5);
        send_round(&mut pipe, &mut schedulers);

        set_second_path_status(&mut pipe, crate::PathStatus::Available);
        send_round(&mut pipe, &mut schedulers);

        assert_eq!(sent_per_path(&pipe), [10, 5]);
    }
}
