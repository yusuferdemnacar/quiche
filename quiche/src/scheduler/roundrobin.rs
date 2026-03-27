use std::{collections::VecDeque, net::SocketAddr};

use crate::{
    scheduler::DataToken, Connection, Error, PathStatus, SendInstructions,
};

#[derive(Debug, Default)]
pub struct RoundRobin {
    prev_pid: usize,
}

impl super::PacketScheduler for RoundRobin {
    fn get_best_path(
        &mut self, conn: &mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = super::get_probing_path(conn) {
            log::debug!("RR probe path {}", pid);
            return Some((
                p.local_addr(),
                p.peer_addr(),
                SendInstructions::all(),
            ));
        }

        if !conn.paths.multipath() {
            return super::resolve_pid(conn, self.packet_get_sp_fallback(conn));
        }

        let dgrams_to_emit = conn.dgram_send_queue.has_pending();
        let stream_to_emit = conn.streams.has_flushable();
        let scheduled_pid = if dgrams_to_emit || stream_to_emit {
            self.packet_get_best_data_path(conn, false, false)
        } else {
            self.packet_get_best_ack_path(conn)
        }
        .or_else(|| self.packet_get_best_data_path(conn, false, true));

        super::resolve_pid(conn, scheduled_pid)
    }

    fn pop_scheduling_decisions(&mut self) -> super::SchedulingDecisions {
        todo!()
    }
}

impl RoundRobin {
    fn packet_get_best_data_path(
        &mut self, conn: &mut Connection, consider_unavailable: bool,
        consider_full_cwnd: bool,
    ) -> Option<usize> {
        // let mut consider_standby = false; // TODO: implement
        let av_paths: Vec<_> = conn
                .paths
                .iter()
                .filter(|(path_id, p)| {
                    trace!("RR({}, {}): P{} status={:?} active={} ({:?} {:?} {}) cwnd={}/{} pto_count={}",
                        consider_unavailable, consider_full_cwnd,
                        path_id, p.status(),
                        p.active(),
                        "?", "?", p.active_dcid_seq.is_some(),
                        p.recovery.cwnd_available(), p.recovery.cwnd(), p.recovery.pto_count);

                    if !consider_unavailable && p.status() != PathStatus::Available {
                        return false;
                    }
                    if !consider_full_cwnd && p.recovery.cwnd_available() == 0 {
                        return false;
                    }
                    p.active()
                })
                .collect();

        if av_paths.is_empty() {
            trace!("RR: no path for stream data available");
            return None;
        }
        let (path_id, path) = av_paths
            .iter()
            .find(|(path_id, _)| *path_id > self.prev_pid)
            .unwrap_or(&av_paths[0]);
        self.prev_pid = *path_id;
        trace!(
            "RR: select P{} ({} av_paths), {} -> {}",
            path_id,
            av_paths.len(),
            path.local_addr(),
            path.peer_addr()
        );
        Some(*path_id)
    }

    fn packet_get_best_ack_path(&self, conn: &Connection) -> Option<usize> {
        // When using multiple packet number spaces, let's force ACK_MP sending
        // on their corresponding paths.
        if conn.is_multipath_enabled() {
            if let Some(pid) = conn
                .pkt_num_spaces
                .spaces
                .application_data_space_ids()
                .find_map(|seq| {
                    conn.pkt_num_spaces
                        .is_ready(crate::packet::Epoch::Application, Some(seq))
                        .then(|| {
                            conn.ids.get_scid(seq).ok().and_then(|e| {
                                e.path_id.and_then(|pid| {
                                    conn.paths.get(pid).ok().and_then(|p| {
                                        (p.active()
                                            && p.status()
                                                == PathStatus::Available)
                                            .then_some(pid)
                                    })
                                })
                            })
                        })
                        .flatten()
                })
            {
                trace!("RR: schedule ACKs on path {}", pid);
                return Some(pid);
            }
        }
        // trace!("RR: not scheduling path for ACKs");
        None
    }

    fn packet_get_sp_fallback(&self, conn: &Connection) -> Option<usize> {
        // Get a path for single-path connections
        if let Some((pid, _p)) = conn.paths.get_active_with_pid() {
            trace!("RR: SP fallback: path {}", pid);
            Some(pid)
        } else {
            trace!("RR: SP fallback: no path");
            None
        }
    }
}

// How should this be implemented?
// Per-packet round-robin: use simulation loop and give back path but not stream_id
// Batch round-robin: assign L bytes to each path
impl super::FrameScheduler for RoundRobin {
    fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
        // Down-side of this approach: if not enough data is ready to be sent, data is only sent on the first path.
        // for (pid, path) in state.paths.iter_mut() {
        //     let token = DataToken::Stream {
        //         sid: None,
        //         len: Some(path.cwnd_av),
        //         off: None,
        //     };
        //     path.data_queue.push_back(token);
        // }

        let mut pids: VecDeque<_> = state.paths.keys().copied().collect();
        let mut epoch = 0;
        while let Some(pid) = pids.pop_front() {
            // let pid = state.next_path_roundrobin(self.prev_pid).ok_or(Error::Done)?;
            let cf_allowed = state.control_frames_zero_size();
            let path = state.paths.get_mut(&pid).unwrap();
            if path.cwnd_av == 0 {
                if cf_allowed {
                    path.control_queue.append(&mut state.common_control_frames);
                }
                continue;
            }

            // Schedule control frames on the path
            path.control_queue.append(&mut state.common_control_frames);

            // Return once no stream with buffered data remains
            let sid = state.highest_prio_stream().ok_or(Error::Done)?;

            let token = DataToken::Stream {
                sid: Some(sid),
                len: None, // Send one packet
                off: None,
                epoch,
            };
            state.push_token_and_adjust_state(pid, token)?;

            // self.prev_pid = pid;
            pids.push_back(pid);
            epoch += 1;
        }

        // let pids: Vec<usize> = state.paths.keys().copied().collect();

        // let (pid, path) = state.paths
        //     .iter()
        //     .find_or_first(|(pid, _)| **pid > self.prev_pid)
        //     .ok_or(Error::InvalidState)?;

        // let pids: Vec<_> = state.paths.keys().copied().collect();

        // let prev_pid_idx = state.paths
        //     .iter()
        //     .find_position(|(pid, _)| **pid > self.prev_pid)
        //     .map(|(pid, _)| pid)
        //     .unwrap_or(0);

        // for i in 0..pids.len() {
        //     let idx = prev_pid_idx + i
        // }

        // Schedule control frames
        // TODO: reenable datagram handling
        // let dgram_send_queue_len = conn.dgram_send_queue.len();
        // if dgram_send_queue_len > 0 && send_pid == pid {
        //     for _ in 0..dgram_send_queue_len {
        //         let frame = StreamData::Dgram { id: None };
        //         trace!("[{pid}] Schedule dgram {frame:?}");
        //         stream_sched_buf.push_back(frame);
        //     }
        //     self.prev_pid = send_pid;
        // } else {
        //     trace!("[{pid}] Don't schedule dgram: queue_len={dgram_send_queue_len}, send_pid={send_pid}");
        // }

        // TODO: also handle STREAM frames

        Ok(())
    }
}

impl super::SimulatedPacketScheduler for RoundRobin {
    fn next_path(
        &mut self, state: &mut super::MPConnState, epoch: usize,
    ) -> crate::Result<(usize, DataToken)> {
        let pid = state
            .next_path_roundrobin(self.prev_pid)
            .ok_or(Error::Done)?;
        if state.paths.get(&pid).unwrap().cwnd_av == 0 {
            // The next path may have data available; need to check that one first
            return Err(Error::Done);
        }
        let sid = state.highest_prio_stream().ok_or(Error::Done)?;

        // TODO: I would like to say "send a single (or n) packet(s) with as much stream data as possible (in each)"
        Ok((
            pid,
            DataToken::Stream {
                sid: Some(sid),
                len: None,
                off: None,
                epoch,
            },
        ))
    }
}
