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
            .filter(|(_, p)| p.cwnd_capacity > 0)
            .map(|(pid, _)| *pid)
            .collect();

        // Schedule the control frames on all paths
        for (_, p) in state.paths.iter_mut() {
            p.control_queue
                .extend(state.unassigned_control_frames.iter().cloned());
        }
        state.unassigned_control_frames.drain(..);

        for pid in path_ids.iter() {
            let mut result = Ok(());
            self.send_redundantly
                .retain(|(send_pid, stream_id, range)| {
                    // This frame has already been sent on this path. Skip fs but keep.
                    if send_pid == pid {
                        return true;
                    }

                    // Can send no more data on this path. Skip but keep.
                    if state.paths.get(pid).unwrap().cwnd_capacity == 0 {
                        return true;
                    }

                    let token = DataToken::Stream {
                        stream_id: *stream_id,
                        length: Some(range.len),
                        offset: Some(range.off),
                    };

                    // trace!("Schedule {token:?} on {pid} from needs_redundancy");

                    if let Err(e) = state.push_back_token(*pid, 1, token) {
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

        for stream_id in stream_ids {
            let stream = state.streams.get(&stream_id).unwrap();
            let mut result = Ok(());
            let ranges: Vec<_> = stream.ranges().collect();
            for range in ranges {
                path_ids.retain(|pid| {
                    if state.paths.get(pid).unwrap().cwnd_capacity == 0 {
                        return false;
                    }

                    let token = DataToken::Stream {
                        stream_id,
                        length: Some(range.len),
                        offset: Some(range.off),
                    };

                    if self.send_redundantly.capacity()
                        == self.send_redundantly.len()
                    {
                        self.send_redundantly.pop_front();
                    }
                    if let Some((_, red_sid, red_range)) =
                        self.send_redundantly.front()
                    {
                        if !(*red_sid == stream_id && *red_range == range) {
                            self.send_redundantly
                                .push_back((*pid, stream_id, range));
                        }
                    } else {
                        self.send_redundantly.push_back((*pid, stream_id, range));
                    }

                    // trace!("Schedule {token:?} on {pid} first");

                    if let Err(e) = state.push_back_token(*pid, 1, token) {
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
