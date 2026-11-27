//! Sends every DATAGRAM on one selected path.

use super::datagrams::assign_control_frames;
use super::datagrams::has_dgram_token;
use super::datagrams::STANDING_LEVEL;
use super::AckedDgrams;
use super::DataToken;
use super::FrameScheduler;
use super::MPConnState;

/// Keeps one standing DATAGRAM token on path `pid`, which takes datagrams from the front of the send queue.
#[derive(Debug)]
pub struct DgramPath {
    pid: usize,
}

impl DgramPath {
    pub fn new(pid: usize) -> Self {
        Self { pid }
    }
}

impl FrameScheduler for DgramPath {
    fn schedule(&mut self, state: &mut MPConnState) -> crate::Result<()> {
        assign_control_frames(state, Some(self.pid));

        let needs_token = state
            .paths
            .get(&self.pid)
            .map_or(false, |path| !has_dgram_token(path));
        if needs_token {
            let token = DataToken::Dgram {
                id: None,
                count: Some(u64::MAX),
                acked: AckedDgrams::Skip,
            };
            state.push_back_token(self.pid, STANDING_LEVEL, token)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::datagrams::testing::*;
    use crate::scheduler::SchedulerImpl;

    fn dgram_path(pid: usize) -> [SchedulerImpl; 1] {
        [SchedulerImpl::Frame(Box::new(DgramPath::new(pid)))]
    }

    #[test]
    fn every_datagram_leaves_on_the_selected_path() {
        let mut pipe = two_path_pipe();
        queue_datagrams(&mut pipe, 5);

        send_round(&mut pipe, &mut dgram_path(1));

        assert_eq!(sent_per_path(&pipe), [0, 5]);
        assert_eq!(received(&mut pipe), 5);
    }

    #[test]
    fn standby_path_holds_its_datagrams() {
        let mut pipe = two_path_pipe();
        set_second_path_status(&mut pipe, crate::PathStatus::Standby);
        queue_datagrams(&mut pipe, 5);

        send_round(&mut pipe, &mut dgram_path(1));

        assert_eq!(sent_per_path(&pipe), [0, 0]);
        assert_eq!(pipe.client.dgram_send_queue_len(), 5);
    }
}
