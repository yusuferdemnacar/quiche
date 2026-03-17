use std::{collections::VecDeque, net::SocketAddr};

use crate::{
    frame::{self, Frame},
    packet,
    path::StreamData,
    Connection, PathStatus, SendInstructions,
};

#[derive(Debug, Default)]
pub struct RoundRobin {
    prev_pid: usize,
}

impl super::PacketScheduler for RoundRobin {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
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
    fn packet_get_best_data_path<'a>(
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
        return Some(*path_id);
    }

    fn packet_get_best_ack_path<'a>(
        &self, conn: &'a Connection,
    ) -> Option<usize> {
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

    fn packet_get_sp_fallback<'a>(&self, conn: &'a Connection) -> Option<usize> {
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

impl super::FrameScheduler for RoundRobin {
    fn schedule(&mut self, conn: &mut Connection) -> crate::Result<()> {
        let mut cf_generator = super::ControlFrameConstructor::new(conn);

        super::process_lost_frames(conn, packet::Epoch::Application);

        let av_pids: Vec<usize> = conn
            .paths
            .iter()
            .filter(|(_, p)| p.active())
            .map(|(pid, _)| pid)
            .collect();

        let send_pid: usize = *av_pids
            .iter()
            .find(|pid| **pid > self.prev_pid)
            .unwrap_or(&av_pids[0]);

        let all_pids: Vec<_> = conn
            .paths
            .iter()
            // .filter(|(pid, p)| p.active())
            .map(|(pid, _)| pid)
            .collect();

        // Schedule control frames
        for pid in all_pids {
            cf_generator.switch_path(); // Reset all path-related fields

            //TODO: for some reason we are stuck in the handshake epoch
            let pkt_type = match conn.write_pkt_type(pid) {
                Ok(v) => v,
                Err(e) => {
                    debug!("[pid={pid}] no pkt type: {e}");
                    // empty frame and stream queue?
                    continue;
                },
            };

            let epoch = pkt_type.to_epoch().expect("to_epoch");
            if pkt_type != packet::Type::Short
                || epoch != packet::Epoch::Application
            {
                debug!(
                    "RoundRobin called for pkt_type {pkt_type:?} and epoch {epoch:?}"
                );
            }

            if pkt_type != packet::Type::Short {
                //Only schedule on paths where we send 1-RTT packets; until then multipath is not enabled and we do not need to schedule anything!
                continue;
            }

            //Process Lost Frames
            //TODO: does this need to be done on all paths?? What about the epoch?
            // super::process_lost_frames(conn, epoch);

            let is_closing = conn.local_error().is_some();
            let path = conn.paths.get(pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );
            let path_active = path.active();

            let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();
            //TODO: for some reason only tries to schedule some frames??
            //What about congestion control?
            //println!("trying to get frames to schedule now!");
            while let Some(frame) = cf_generator.get(conn, pid, pkt_type, epoch) {
                //println!("I am trying to schedule a frame: {:?}", frame);
                //TODO: only check frames that are congestion controlled
                //cwnd_check
                // let frame_size = frame.wire_len();
                // TODO: look at cwnd
                //TODO: ignore when acks
                trace!("[{pid}] Schedule {frame:?}");
                frame_sched_buf.push_back(frame);
            }

            let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();
            //TODO: schedule stream data stuff as well, with congestion control in mind!
            // let stream_sizes = conn.streams.get_stream_sizes();
            //println!("Stream_sizes: {:?}", stream_sizes);

            // Push Crypto Frames: is not called as far as I can see
            let crypto_space = conn.pkt_num_spaces.crypto.get_mut(epoch);
            if crypto_space.crypto_stream.is_flushable()
                && path_active
                && !is_closing
            {
                let len = frame::MAX_CRYPTO_OVERHEAD; //TODO: change to something that makes sense
                let frame = StreamData::Crypto { len };
                stream_sched_buf.push_back(frame);
                debug!("Pushed crypto frame");
            }

            //Push DGRAM Frames
            // let max_dgram_len = conn.dgram_max_writable_len();
            // let dgrams_to_emit = max_dgram_len.is_some();
            // let stream_to_emit = conn.streams.has_flushable();

            //TODO: think //about when to //send datagrams
            // if do_dgram && path_active && !is_closing {
            let dgram_send_queue_len = conn.dgram_send_queue.len();
            if dgram_send_queue_len > 0 && send_pid == pid {
                for _ in 0..dgram_send_queue_len {
                    let frame = StreamData::Dgram { id: None };
                    trace!("[{pid}] Schedule dgram {frame:?}");
                    stream_sched_buf.push_back(frame);
                }
                self.prev_pid = send_pid;
            } else {
                trace!("[{pid}] Don't schedule dgram: queue_len={dgram_send_queue_len}, send_pid={send_pid}");
            }

            // TODO: also handle STREAM frames
            let path = conn.paths.get_mut(pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );
            path.frame_sched_buf = Some(frame_sched_buf);
            path.stream_sched_buf = Some(stream_sched_buf);
        }

        Ok(())
    }
}
