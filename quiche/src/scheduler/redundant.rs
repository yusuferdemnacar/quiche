use std::collections::VecDeque;

use crate::scheduler::{DataToken, MPStreamRange};

use super::FrameScheduler;

///
#[derive(Debug)]
pub struct Redundant {
    // (pid where frame has been sent on, stream id, stream range)
    send_redundantly: VecDeque<(usize, u64, MPStreamRange)>,
    // Sum of data in needs_redundancy
}

impl Default for Redundant {
    fn default() -> Self {
        Self {
            send_redundantly: VecDeque::with_capacity(10),
        }
    }
}

/// Schedules streams in priority-order and takes care to send the same data on each path.
impl FrameScheduler for Redundant {
    fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
        let stream_ids: Vec<_> = state.stream_prio_iter().map(|s| s.id).collect();
        let mut path_ids: Vec<_> = state
            .paths
            .iter()
            .filter(|(_, p)| p.cwnd_av > 0)
            .map(|(pid, _)| *pid)
            .collect();

        // Schedule the control frames on all paths
        for (_, p) in state.paths.iter_mut() {
            p.control_queue
                .extend(state.common_control_frames.iter().cloned());
        }
        state.common_control_frames.drain(..);

        for pid in path_ids.iter() {
            let mut result = Ok(());
            self.send_redundantly.retain(|(send_pid, sid, range)| {
                // This frame has already been sent on this path. Skip fs but keep.
                if send_pid == pid {
                    return true;
                }

                // Can send no more data on this path. Skip but keep.
                if state.paths.get(pid).unwrap().cwnd_av == 0 {
                    return true;
                }

                let token = DataToken::Stream {
                    sid: Some(*sid),
                    len: Some(range.len),
                    off: Some(range.off),
                    epoch: 0,
                };

                // trace!("Schedule {token:?} on {pid} from needs_redundancy");

                if let Err(e) = state.push_token_and_adjust_state(*pid, token) {
                    result = Err(e);
                    error!("Redundant: {e:?}");
                    true
                } else {
                    false
                }
            });
            if result.is_err() {
                return result;
            }
        }

        for sid in stream_ids {
            let stream = state.streams.get(&sid).unwrap();
            let mut result = Ok(());
            let ranges: Vec<_> = stream.ranges().collect();
            for range in ranges {
                path_ids.retain(|pid| {
                    if state.paths.get(pid).unwrap().cwnd_av == 0 {
                        return false;
                    }

                    let token = DataToken::Stream {
                        sid: Some(sid),
                        len: Some(range.len),
                        off: Some(range.off),
                        epoch: 0,
                    };

                    if self.send_redundantly.capacity()
                        == self.send_redundantly.len()
                    {
                        self.send_redundantly.pop_front();
                    }
                    if let Some((_, red_sid, red_range)) =
                        self.send_redundantly.front()
                    {
                        if !(*red_sid == sid && *red_range == range) {
                            self.send_redundantly.push_back((*pid, sid, range));
                        }
                    } else {
                        self.send_redundantly.push_back((*pid, sid, range));
                    }

                    // trace!("Schedule {token:?} on {pid} first");

                    if let Err(e) = state.push_token_and_adjust_state(*pid, token)
                    {
                        result = Err(e);
                        error!("Redundant: {e:?}");
                        false
                    } else {
                        true
                    }
                });
                if result.is_err() {
                    return result;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use crate::{
        scheduler::{FrameScheduler, MPConnState, MPPath},
        testing,
    };

    use super::*;

    #[test_log::test]
    fn redundant_schedule_on_all_paths() {
        let mut pipe = testing::Pipe::new().unwrap();
        assert_eq!(pipe.handshake(), Ok(()));

        assert_eq!(pipe.client.stream_send(0, &[0u8; 5][..], true), Ok(5));

        let mut state = MPConnState::new(&mut pipe.client);

        let mut scheduler = Redundant::default();

        let mut p0 = MPPath::default();
        p0.id = 0;
        p0.cwnd_av = 10;
        state.paths.insert(p0.id, p0);

        let mut p1 = MPPath::default();
        p1.id = 1;
        p1.cwnd_av = 10;
        state.paths.insert(p1.id, p1);

        scheduler.schedule(&mut state).unwrap();

        let p0_tokens = &state.paths.get(&0).unwrap().data_queue;
        trace!("Got p0_tokens: {:?}", p0_tokens);
        assert_eq!(p0_tokens.len(), 1);
        assert_eq!(
            p0_tokens[0],
            DataToken::Stream {
                sid: Some(0),
                len: Some(5),
                off: Some(0),
                epoch: 0
            },
            "Got token {:?}",
            p0_tokens[0],
        );

        let p1_tokens = &state.paths.get(&1).unwrap().data_queue;
        assert_eq!(p1_tokens.len(), 1);
        assert_eq!(
            p1_tokens[0],
            DataToken::Stream {
                sid: Some(0),
                len: Some(5),
                off: Some(0),
                epoch: 0
            }
        );
    }

    #[test]
    fn redundant_schedule_on_one_path_due_to_cwnd() {
        let mut pipe = testing::Pipe::new().unwrap();
        assert_eq!(pipe.handshake(), Ok(()));
        assert_eq!(pipe.client.stream_send(0, &[0u8; 5][..], true), Ok(5));

        let mut state = MPConnState::new(&mut pipe.client);
        let mut scheduler = Redundant::default();

        let mut p0 = MPPath::default();
        p0.id = 0;
        p0.cwnd_av = 0;
        state.paths.insert(p0.id, p0);

        let mut p1 = MPPath::default();
        p1.id = 1;
        p1.cwnd_av = 100;
        state.paths.insert(p1.id, p1);

        scheduler.schedule(&mut state).unwrap();

        assert_eq!(state.paths.get(&0).unwrap().data_queue.len(), 0);
        assert_eq!(state.paths.get(&1).unwrap().data_queue.len(), 1);
    }

    #[test_log::test]
    fn redundant_schedule_remember_scheduling() {
        let mut pipe = testing::Pipe::new().unwrap();
        assert_eq!(pipe.handshake(), Ok(()));
        assert_eq!(pipe.client.stream_send(0, &[0u8; 5][..], true), Ok(5));
        let mut state = MPConnState::new(&mut pipe.client);

        let mut scheduler = Redundant::default();

        let mut p0 = MPPath::default();
        p0.id = 0;
        p0.cwnd_av = 0;
        state.paths.insert(p0.id, p0);

        let mut p1 = MPPath::default();
        p1.id = 1;
        p1.cwnd_av = 100;
        state.paths.insert(p1.id, p1);

        scheduler.schedule(&mut state).unwrap();

        assert_eq!(state.paths.get(&0).unwrap().data_queue.len(), 0);
        let p1_tokens: &VecDeque<DataToken> =
            &state.paths.get(&1).unwrap().data_queue;
        assert_eq!(p1_tokens.len(), 1);
        assert_eq!(
            p1_tokens[0],
            DataToken::Stream {
                sid: Some(0),
                len: Some(5),
                off: Some(0),
                epoch: 0
            }
        );

        assert_eq!(
            scheduler.send_redundantly.len(),
            1,
            "{:?}",
            scheduler.send_redundantly
        );

        // Reset state
        let mut pipe = testing::Pipe::new().unwrap();
        assert_eq!(pipe.handshake(), Ok(()));
        assert_eq!(pipe.client.stream_send(0, &[0u8; 0][..], true), Ok(0)); // Create stream state
        let mut state = MPConnState::new(&mut pipe.client);

        let mut p0 = MPPath::default();
        p0.id = 0;
        p0.cwnd_av = 100;
        state.paths.insert(p0.id, p0);

        let mut p1 = MPPath::default();
        p1.id = 1;
        p1.cwnd_av = 0;
        state.paths.insert(p1.id, p1);

        scheduler.schedule(&mut state).unwrap();

        assert_eq!(
            scheduler.send_redundantly.len(),
            0,
            "{:?}",
            scheduler.send_redundantly
        );

        let p0_tokens = &state.paths.get(&0).unwrap().data_queue;
        assert_eq!(p0_tokens.len(), 1, "p0_tokens = {:?}", p0_tokens);
        assert_eq!(
            p0_tokens[0],
            DataToken::Stream {
                sid: Some(0),
                len: Some(5),
                off: Some(0),
                epoch: 0
            }
        );
        let p1_tokens = &state.paths.get(&1).unwrap().data_queue;
        assert_eq!(p1_tokens.len(), 0, "p1_tokens = {:?}", p1_tokens);
    }

    // #[test]
    // fn redundant_schedule_multiple_streams() {
    //     let mut scheduler = Redundant::default();
    //     let mut state = MPConnState::default();

    //     let mut p0 = MPPath::default();
    //     p0.id = 0;
    //     p0.cwnd_av = 2000;
    //     state.paths.insert(p0.id, p0);

    //     let mut p1 = MPPath::default();
    //     p1.id = 1;
    //     p1.cwnd_av = 2000;
    //     state.paths.insert(p1.id, p1);

    //     let mut s0 = MPStream::default();
    //     s0.id = 0;
    //     s0.buffered = 1400;
    //     s0.urgency = 0;
    //     state.streams.insert(s0.id, s0);

    //     let mut s1 = MPStream::default();
    //     s1.id = 1;
    //     s1.buffered = 500;
    //     s1.urgency = 1;
    //     state.streams.insert(s1.id, s1);

    //     scheduler.schedule(&mut state).unwrap();

    //     let p0_tokens = &state.paths.get(&0).unwrap().data_queue;
    //     assert_eq!(p0_tokens.len(), 2);
    //     match p0_tokens[0] {
    //         DataToken::Stream { sid , .. } => assert_eq!(sid, Some(0)),
    //         DataToken::Dgram { .. } => panic!(),
    //     };
    //     match p0_tokens[1] {
    //         DataToken::Stream { sid, .. } => assert_eq!(sid, Some(1)),
    //         DataToken::Dgram { .. } => panic!(),
    //     };

    //     let p1_tokens = &state.paths.get(&1).unwrap().data_queue;
    //     assert_eq!(p1_tokens.len(), 2);
    //     match p1_tokens[0] {
    //         DataToken::Stream { sid, .. } => assert_eq!(sid, Some(0)),
    //         DataToken::Dgram { .. } => panic!(),
    //     };
    //     match p1_tokens[1] {
    //         DataToken::Stream { sid, .. } => assert_eq!(sid, Some(1)),
    //         DataToken::Dgram { .. } => panic!(),
    //     };
    // }

    // #[test]
    // fn redundant_schedule_multiple_streams_limited_cwnd() {
    //     let mut scheduler = Redundant::default();
    //     let mut state = MPConnState::default();

    //     let mut p0 = MPPath::default();
    //     p0.id = 0;
    //     p0.cwnd_av = 1500;
    //     state.paths.insert(p0.id, p0);

    //     let mut p1 = MPPath::default();
    //     p1.id = 1;
    //     p1.cwnd_av = 2000;
    //     state.paths.insert(p1.id, p1);

    //     let mut s0 = MPStream::default();
    //     s0.id = 0;
    //     s0.buffered = 1400;
    //     s0.urgency = 0;
    //     state.streams.insert(s0.id, s0);

    //     let mut s1 = MPStream::default();
    //     s1.id = 1;
    //     s1.buffered = 500;
    //     s1.urgency = 1;
    //     state.streams.insert(s1.id, s1);

    //     scheduler.schedule(&mut state).unwrap();

    //     let p0_tokens = &state.paths.get(&0).unwrap().data_queue;
    //     assert_eq!(p0_tokens.len(), 1);
    //     match p0_tokens[0] {
    //         DataToken::Stream { sid, .. } => assert_eq!(sid, Some(0)),
    //         DataToken::Dgram { .. } => panic!(),
    //     };

    //     let p1_tokens = &state.paths.get(&1).unwrap().data_queue;
    //     assert_eq!(p1_tokens.len(), 2);
    //     match p0_tokens[0] {
    //         DataToken::Stream { sid, .. } => assert_eq!(sid, Some(0)),
    //         DataToken::Dgram { .. } => panic!(),
    //     };
    //     match p1_tokens[1] {
    //         DataToken::Stream { sid, .. } => assert_eq!(sid, Some(1)),
    //         DataToken::Dgram { .. } => panic!(),
    //     };
    // }
}
