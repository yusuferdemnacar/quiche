use std::collections::VecDeque;

use crate::frame::Frame;

#[derive(Debug, Default)]
pub struct ACKSamePath {}

impl ACKSamePath {}

impl super::FrameScheduler for ACKSamePath {
    fn schedule(
        &mut self, state: &mut crate::scheduler::MPConnState,
    ) -> crate::Result<()> {
        let pids: Vec<_> = state.paths.iter().map(|(pid, p)| *pid).collect();

        let mut wrong_acks = VecDeque::new();
        for pid in pids {
            let path = state.paths.get_mut(&pid).unwrap();
            path.control_queue.retain(|f| match f {
                Frame::ACKMP {
                    space_identifier, ..
                } if *space_identifier != pid as u64 => {
                    wrong_acks.push_back(f.clone());
                    false
                },
                _ => true,
            });
        }

        for f in wrong_acks {
            if let Frame::ACKMP {
                space_identifier, ..
            } = f
            {
                let pid = space_identifier as usize;
                let path = state.paths.get_mut(&pid).unwrap();
                path.control_queue.push_back(f);
            } else {
                unreachable!();
            };
        }

        Ok(())
    }
}
