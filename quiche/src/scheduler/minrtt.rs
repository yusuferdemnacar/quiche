use std::{
    collections::VecDeque,
    net::SocketAddr,
    time::{self, Duration},
};

use crate::{
    frame::{self, Frame},
    packet::{self, Epoch},
    path::{Path, StreamData},
    Connection, SendInstructions,
};

use super::{
    ControlFrameConstructor, FrameScheduler, PacketScheduler, SchedulerFn, SchedulingDecisions
};

/// Default MinRTT scheduler
#[derive(Debug, Default)]
pub struct MinRTT {
    decisions: SchedulingDecisions,

    idle_probe_timeout: Duration,

    dup_ack: bool,
}

impl MinRTT {
    /// new minrtt scheduler
    pub fn new() -> Self {
        MinRTT {
            decisions: [0, 0, 0],
            idle_probe_timeout: Duration::from_millis(100),
            dup_ack: false,
        }
    }

    ///
    pub fn set_dup_ack(&mut self, dup_ack: bool) {
        self.dup_ack = dup_ack;
    }

    ///
    pub fn duplicates_acks(&self) -> bool {
        self.dup_ack
    }

    /// Internal get_best_path method,
    /// Taken from [`Connection::get_send_path_id()`]
    pub(crate) fn _get_best_path<'a>(
        &mut self, conn: &'a Connection,
    ) -> Option<(usize, &'a Path)> {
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
}

impl PacketScheduler for MinRTT {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = super::get_probing_path(conn) {
            log::debug!("MinRTT: probe path {}", pid);
            self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((
                p.local_addr(),
                p.peer_addr(),
                SendInstructions::all(),
            ));
        }

        if let Some(p) = super::probe_idle_paths(conn, self.idle_probe_timeout) {
            self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_path = self._get_best_path(conn);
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
            self.decisions[pid] += 1;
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

        path.map(|p| (p.local_addr(), p.peer_addr(), instr))
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        let d = self.decisions;
        self.decisions = [0, 0, 0];
        d
    }
}

impl FrameScheduler for MinRTT {
    fn derive_scheduling_decision(
        &mut self, conn: &mut Connection, _now: time::Instant,
    ) -> crate::Result<()> {
        let mut ordered_paths: Vec<(usize, usize, Duration)> = conn
            .paths
            .iter()
            .map(|p| (p.0, p.1.recovery.cwnd_available(), p.1.recovery.rtt()))
            .collect();
        ordered_paths.sort_by(|p1, p2| p1.2.partial_cmp(&p2.2).unwrap());
        ordered_paths.reverse();

        let mut cf_generator = ControlFrameConstructor::new(conn);

        super::process_lost_frames(conn, packet::Epoch::Application);

        for (pid, mut cwnd, _) in ordered_paths {
            cf_generator.switch_path(); // Reset all path-related fields

            //TODO: for some reason we are stuck in the handshake epoch
            let pkt_type = conn.write_pkt_type(pid)?;
            let epoch = pkt_type.to_epoch()?;
            if pkt_type != packet::Type::Short || epoch != packet::Epoch::Application {
                debug!("MinRTT called for pkt_type {pkt_type:?} and epoch {epoch:?}");
            }

            if pkt_type != packet::Type::Short {
                //Only schedule on paths where we send 1-RTT packets; until then multipath is not enabled and we do not need to schedule anything!
                continue;
            }

            //Process Lost Frames
            //TODO: does this need to be done on all paths?? What about the epoch?
            // super::process_lost_frames(conn, epoch);

            let is_closing = conn.local_error().is_some();
            let path = conn.paths.get_mut(pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );
            let path_active = path.active();

            let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();
            //TODO: for some reason only tries to schedule some frames??
            //What about congestion control?
            //println!("trying to get frames to schedule now!");
            while let Some(frame) =
                cf_generator.get_next_control_frame(conn, pid, pkt_type, epoch)
            {
                //println!("I am trying to schedule a frame: {:?}", frame);
                //TODO: only check frames that are congestion controlled
                //cwnd_check
                let frame_size = frame.wire_len();
                //TODO: ignore when acks
                if cwnd > frame_size {
                    cwnd -= frame_size;

                    frame_sched_buf.push_back(frame);
                } else {
                    // TODO: use continue?
                    break;
                }
            }

            let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();
            //TODO: schedule stream data stuff as well, with congestion control in mind!
            let mut stream_sizes = conn.streams.get_stream_sizes();
            //println!("Stream_sizes: {:?}", stream_sizes);

            // Push Crypto Frames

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
            let max_dgram_len = conn.dgram_max_writable_len();
            let dgrams_to_emit = max_dgram_len.is_some();
            let stream_to_emit = conn.streams.has_flushable();

            //TODO: think //about when to //send datagrams
            let do_dgram = dgrams_to_emit && (conn.emit_dgram || !stream_to_emit);
            if do_dgram && path_active && !is_closing {
                let num = conn.dgram_send_queue.len();
                let frame = StreamData::Dgram { num };
                stream_sched_buf.push_back(frame);
            }

            //Push streams
            'outer: for (_prio, (noninc_queue, inc_queue)) in
                &conn.streams.flushable
            {
                for stream in noninc_queue {
                    let sid = stream.0;
                    let (stream_size, stream_off) = match stream_sizes.get(&sid) {
                        Some(v) => *v,
                        None => continue,
                    };

                    let send_len = std::cmp::min(cwnd, stream_size as usize);
                    if send_len == 0 {
                        continue;
                    }
                    let token = StreamData::StreamOff {
                        sid,
                        off: stream_off,
                        len: send_len,
                    };
                    stream_sizes.insert(
                        sid,
                        (
                            stream_size - send_len as u64,
                            stream_off + send_len as u64,
                        ),
                    );
                    cwnd -= send_len;
                    stream_sched_buf.push_back(token);
                    //println!("scheduled to stream queue!");

                    if cwnd == 0 {
                        break 'outer;
                    }
                }
                for stream in inc_queue {
                    let sid = *stream;
                    let stream_size = match stream_sizes.get(&sid) {
                        Some(v) => v.0,
                        None => continue,
                    };
                    let stream_off = match stream_sizes.get(&sid) {
                        Some(v) => v.1,
                        None => continue,
                    };

                    let send_len = std::cmp::min(cwnd, stream_size as usize);
                    if send_len == 0 {
                        continue;
                    }
                    let token = StreamData::StreamOff {
                        sid,
                        off: stream_off,
                        len: send_len,
                    };
                    stream_sizes.insert(
                        sid,
                        (
                            stream_size - send_len as u64,
                            stream_off + send_len as u64,
                        ),
                    );
                    cwnd -= send_len;
                    stream_sched_buf.push_back(token);
                    //println!("scheduled to stream queue!");

                    if cwnd == 0 {
                        break 'outer;
                    }
                }
            }

            let path = conn.paths.get_mut(pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );

            //println!("I scheduled these frames {:?} to path {}", frame_sched_buf, pid);
            //println!("I scheduled this {:?} to path {}", stream_sched_buf, pid);
            if self.dup_ack {
                path.frame_sched_buf = match path.frame_sched_buf.take() {
                    Some(mut v) => {
                        v.append(&mut frame_sched_buf);
                        Some(v)
                    },
                    None => Some(frame_sched_buf),
                };
            } else {
                path.frame_sched_buf = Some(frame_sched_buf);
            }
            path.stream_sched_buf = Some(stream_sched_buf);
        }

        Ok(())
    }
}

fn get_best_path(
    conn: &mut Connection,
) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
    None
}

pub fn derive_scheduling_decision(
    conn: &mut Connection, _now: time::Instant,
) -> crate::Result<()> {
    Ok(())
}

pub static MINRTT_PACKET: SchedulerFn = SchedulerFn::Packet(get_best_path);

pub static MINRTT_FRAME: SchedulerFn = SchedulerFn::Frame(derive_scheduling_decision);