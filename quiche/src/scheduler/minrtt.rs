use std::{collections::HashSet, net::SocketAddr, time::Duration};

use itertools::Itertools;

use crate::{
    packet::Epoch, path::Path, scheduler::DataToken, Connection, Error,
    SendInstructions,
};

const IDLE_PROBE_TIMEOUT: Duration = Duration::from_millis(100);
// const DUP_ACK: bool = false;

#[derive(Debug, Default)]
pub struct MinRTT {
    known_streams: HashSet<u64>,
    pid_order: Vec<usize>,
}

impl super::PacketScheduler for MinRTT {
    fn get_best_path(
        &mut self, conn: &mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = super::get_probing_path(conn) {
            log::debug!("MinRTT: probe path {}", pid);
            // self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((
                p.local_addr(),
                p.peer_addr(),
                SendInstructions::all(),
            ));
        }

        if let Some(p) = super::probe_idle_paths(conn, IDLE_PROBE_TIMEOUT) {
            // self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_path = packet_get_best_path(conn);
        let acks_path = super::get_path_with_queued_acks(conn);

        let (pid, path, instr) = match (best_path, acks_path) {
            (Some((best_pid, _)), Some((acks_pid, p))) => {
                if best_pid == acks_pid {
                    (acks_pid, Some(p), SendInstructions::all())
                } else {
                    (acks_pid, Some(p), SendInstructions::only_acks())
                }
            },

            (Some((pid, p)), None) => (pid, Some(p), SendInstructions::all()),

            (None, Some((pid, p))) => {
                (pid, Some(p), SendInstructions::only_acks())
            },

            _ => (0, None, SendInstructions::all()),
        };

        if path.is_some() {
            // self.decisions[pid] += 1;
        }

        if log_enabled!(log::Level::Debug) {
            let best_pid = best_path.map(|(pid, _)| pid);
            let acks_pid = acks_path.map(|(pid, _)| pid);
            let decision = if path.is_some() {
                format!("{} {:?}", pid, instr)
            } else {
                "None".to_string()
            };
            log::debug!(
                "MinRTT: select P{} (best={:?} acks={:?})",
                decision,
                best_pid,
                acks_pid
            );
        }

        path.map(|p: &Path| (p.local_addr(), p.peer_addr(), instr))
    }

    fn pop_scheduling_decisions(&mut self) -> super::SchedulingDecisions {
        todo!()
    }
}

fn packet_get_best_path(conn: &Connection) -> Option<(usize, &Path)> {
    let mut consider_standby = false;
    loop {
        let next_dgram_len = conn.dgram_send_queue.peek_front_len();
        let min_cwnd = match (next_dgram_len, consider_standby) {
            // Usual overhead: 40 = 21 (QUIC header) + 3 (packet number) + 16 (crypto overhead)
            (Some(v), false) => v + 21 + 4 + 16 + 10,
            // Shouldn't this be higher since no valid packet can be constructed with this?
            // What impact does this have on "is_app_limited"?
            _ => 1,
        };
        log::trace!(
            "MinRTT: dgram_send_queue={}, min_cwnd={}",
            conn.dgram_send_queue_len(),
            min_cwnd
        );
        if let Some(p) = conn
            .paths
            .iter()
            .filter(|(id, p)| {
                log::trace!(
                    "path={} rtt={} cwnd={}/{} active={}, pto={}, lost_queued={}",
                    id,
                    p.recovery.rtt().as_millis(),
                    p.recovery.cwnd_available(),
                    p.recovery.cwnd(),
                    p.active(),
                    p.recovery.pto_count,
                    !p.recovery.lost[Epoch::Application].is_empty(),
                );
                (consider_standby || !p.is_standby())
                && p.active()
                && p.recovery.cwnd_available() >= min_cwnd
                // Don't send on PTOed paths unless loss probes are queued (that will be reinjected by send_single)
                && (p.recovery.pto_count == 0 || p.recovery.cwnd_available() == usize::MAX)
            })
            // Lowest-latency first.
            .min_by_key(|(_, p)| p.recovery.rtt())
        {
            return Some(p);
        }
        if consider_standby || !conn.paths.consider_standby_paths() {
            return None;
        } else {
            consider_standby = true;
        }
    }
}

// TODO: reenable datagram support
impl super::FrameScheduler for MinRTT {
    fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
        let ordered_pids: Vec<_> = state
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt)
            .map(|(pid, p)| (*pid, p.cwnd_available > 0))
            .collect();

        if ordered_pids.is_empty() {
            return Err(Error::Done);
        }

        // Schedule control frames on the fastest path that has cwnd available
        // (or on the fastest path)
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

        let new_path = ordered_pids.len() != self.pid_order.len();

        let rtt_order_changed = ordered_pids
            .iter()
            .map(|(pid, _)| *pid)
            .zip(self.pid_order.iter())
            .find(|(pid_a, pid_b)| pid_a != *pid_b)
            .is_some();

        let stream_ids: HashSet<_> = state.streams.keys().copied().collect();
        let streams_unchanged = self.known_streams.is_superset(&stream_ids);

        if streams_unchanged && !new_path && !rtt_order_changed {
            return Ok(());
        }

        // TODO: check how much work it is to inject the new stream
        // (closed streams are automatically garbage-collected)
        // Also, use data_tree.move_epoch

        // let new_stream = stream_ids
        trace!("MinRTT: recalculate schedule streams_unchanged={streams_unchanged} new_path={new_path} rtt_order_changed={rtt_order_changed}");

        self.pid_order =
            ordered_pids.iter().map(|(pid, _)| pid).copied().collect();

        state.clear_token_queue();

        let mut epoch = 0;
        for (pid, _) in ordered_pids.iter() {
            for (_, streams) in state.stream_priority_groups() {
                epoch += 1;
                for stream in streams.iter() {
                    let token = DataToken::Stream {
                        stream_id: stream.id,
                        offset: None,
                        length: Some(u64::MAX), // Send until the stream is finished
                    };
                    // Returns new estimated cwnd
                    state.push_back_token(*pid, epoch, token)?;
                    self.known_streams.insert(stream.id);
                }
            }
        }

        Ok(())
    }

    // fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
    //     // MinRTT derives a new decision each round
    //     state.clear_queues();

    //     let ordered_pids: Vec<_> = state
    //         .paths
    //         .iter()
    //         .sorted_by_key(|(_, p)| p.rtt)
    //         .map(|(pid, p)| (*pid, p.cwnd_available > 0))
    //         .collect();

    //     if ordered_pids.is_empty() {
    //         return Err(Error::Done);
    //     }

    //     let no_path_has_cwnd =
    //         ordered_pids.iter().find(|(_, cwnd_av)| *cwnd_av).is_none();

    //     let mut epoch = 0;
    //     'paths: for (pid, cwnd_av) in ordered_pids.iter() {
    //         epoch += 1;

    //         // Send the control frames on the path with free cwnd or one the fastest path.
    //         if *cwnd_av || no_path_has_cwnd {
    //             state
    //                 .paths
    //                 .get_mut(pid)
    //                 .unwrap()
    //                 .control_queue
    //                 .append(&mut state.unassigned_control_frames);
    //         }

    //         // TODO: improve stream_priority_groups
    //         // the streams within one priority group must be "shuffled" to send on streams first that
    //         // have not beeen serviced much
    //         for (_, streams) in state.stream_priority_groups() {
    //             let mut stop_sending = false;
    //             while !stop_sending {
    //                 for stream in streams.iter() {
    //                     stop_sending &= stream.buffered.get() == 0; // TODO: check flow control constraint
    //                     if !stop_sending {
    //                         let token = DataToken::Stream {
    //                             stream_id: stream.id,
    //                             offset: None,
    //                             length: None, // Send one packet of data from this stream
    //                             epoch,
    //                         };
    //                         // Returns new estimated cwnd
    //                         if state.push_back_token(*pid, token)? <= 0 {
    //                             continue 'paths;
    //                         }
    //                     }
    //                 }
    //             }
    //         }
    //     }

    //     Ok(())
    // }
}

impl super::SimulatedPacketScheduler for MinRTT {
    fn next_path(
        &mut self, _state: &mut super::MPConnState, _epoch: usize,
    ) -> crate::Result<(usize, DataToken)> {
        todo!()
        //     let stream_id = state.highest_prio_stream();

        //     let control_frames_zero_size = state.control_frames_zero_size();

        //     if let Some((pid, path)) = state
        //         .paths
        //         .iter_mut()
        //         .filter(|(_, p)| p.cwnd_available > 0)
        //         .min_by(|(_, a), (_, b)| a.rtt.partial_cmp(&b.rtt).unwrap())
        //     {
        //         // Send all control frames on the fastest path
        //         path.control_queue
        //             .append(&mut state.unassigned_control_frames);

        //         if let Some(stream_id) = stream_id {
        //             let token = DataToken::Stream {
        //                 stream_id,
        //                 length: Some(path.cwnd_available as usize),
        //                 offset: None,
        //                 epoch,
        //             };
        //             Ok((*pid, token))
        //         } else {
        //             Err(Error::Done)
        //         }
        //     } else if let Some((_, path)) = state
        //         .paths
        //         .iter_mut()
        //         .min_by(|(_, a), (_, b)| a.rtt.partial_cmp(&b.rtt).unwrap())
        //     {
        //         if control_frames_zero_size {
        //             path.control_queue
        //                 .append(&mut state.unassigned_control_frames);
        //         }

        //         Err(Error::Done)
        //     } else {
        //         Err(Error::Done)
        //     }
    }
}
