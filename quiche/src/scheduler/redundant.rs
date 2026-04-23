use std::collections::{HashSet, VecDeque};

use itertools::Itertools;

use crate::{
    scheduler::{DataToken, MPStreamRange},
    Error,
};

use super::FrameScheduler;

///
#[derive(Debug)]
pub struct Redundant {
    // (pid where frame has been sent on, stream id, stream range)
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
            ordered_pids.iter().find(|(_, cwnd_av)| *cwnd_av).is_none();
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
    // fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
    //     let stream_ids: Vec<_> = state.stream_prio_iter().map(|s| s.id).collect();
    //     let mut path_ids: Vec<_> = state
    //         .paths
    //         .iter()
    //         .filter(|(_, p)| p.cwnd_capacity > 0)
    //         .map(|(pid, _)| *pid)
    //         .collect();

    //     // Schedule the control frames on all paths
    //     for (_, p) in state.paths.iter_mut() {
    //         p.control_queue
    //             .extend(state.unassigned_control_frames.iter().cloned());
    //     }
    //     state.unassigned_control_frames.drain(..);

    //     for pid in path_ids.iter() {
    //         let mut result = Ok(());
    //         self.send_redundantly
    //             .retain(|(send_pid, stream_id, range)| {
    //                 // This frame has already been sent on this path. Skip fs but keep.
    //                 if send_pid == pid {
    //                     return true;
    //                 }

    //                 // Can send no more data on this path. Skip but keep.
    //                 if state.paths.get(pid).unwrap().cwnd_capacity == 0 {
    //                     return true;
    //                 }

    //                 let token = DataToken::Stream {
    //                     stream_id: *stream_id,
    //                     length: Some(range.len),
    //                     offset: Some(range.off),
    //                 };

    //                 // trace!("Schedule {token:?} on {pid} from needs_redundancy");

    //                 if let Err(e) = state.push_back_token(*pid, 1, token) {
    //                     result = Err(e);
    //                     error!("Redundant: {e:?}");
    //                     true
    //                 } else {
    //                     false
    //                 }
    //             });
    //         if result.is_err() {
    //             return result;
    //         }
    //     }

    //     for stream_id in stream_ids {
    //         let stream = state.streams.get(&stream_id).unwrap();
    //         let mut result = Ok(());
    //         let ranges: Vec<_> = stream.ranges().collect();
    //         for range in ranges {
    //             path_ids.retain(|pid| {
    //                 if state.paths.get(pid).unwrap().cwnd_capacity == 0 {
    //                     return false;
    //                 }

    //                 let token = DataToken::Stream {
    //                     stream_id,
    //                     length: Some(range.len),
    //                     offset: Some(range.off),
    //                 };

    //                 if self.send_redundantly.capacity()
    //                     == self.send_redundantly.len()
    //                 {
    //                     self.send_redundantly.pop_front();
    //                 }
    //                 if let Some((_, red_sid, red_range)) =
    //                     self.send_redundantly.front()
    //                 {
    //                     if !(*red_sid == stream_id && *red_range == range) {
    //                         self.send_redundantly
    //                             .push_back((*pid, stream_id, range));
    //                     }
    //                 } else {
    //                     self.send_redundantly.push_back((*pid, stream_id, range));
    //                 }

    //                 // trace!("Schedule {token:?} on {pid} first");

    //                 if let Err(e) = state.push_back_token(*pid, 1, token) {
    //                     result = Err(e);
    //                     error!("Redundant: {e:?}");
    //                     false
    //                 } else {
    //                     true
    //                 }
    //             });
    //             if result.is_err() {
    //                 return result;
    //             }
    //         }
    //     }
    //     Ok(())
    // }
}
