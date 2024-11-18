//! # Multipath Schedulers
//!
use crate::frame;
use crate::frame::Frame;
use crate::packet;
use crate::packet::Epoch;
use crate::path::Path;
use crate::rand;
use crate::Connection;
use crate::Error;
use crate::PathStatus;
use crate::Result;
use crate::SendInfo;
use std::cmp::max;
use crate::SendInstructions;

use crate::path::StreamData;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::time;
use std::time::Duration;
use std::time::Instant;

/// Get a path that requires probing
fn get_probing_path(conn: &Connection) -> Option<(usize, &Path)> {
    if conn.is_established() {
        conn
            .paths
            .iter()
            // .filter(|(_, p)| from.is_none() || Some(p.local_addr()) == from)
            // .filter(|(_, p)| to.is_none() || Some(p.peer_addr()) == to)
            .filter(|(_, p)| p.active_dcid_seq.is_some())
            .filter(|(_, p)| p.probing_required())
            // .map(|(pid, p)| (pid, p.local_addr(), p.peer_addr()));
            .next()
    } else {
        None
    }
}

/// Get a path that has outstanding ACKs.
/// Attention: lost ACKs are only detected once conn::send_single has been run once
/// Gotcha: entries are not removed from recv_pkt_need_ack when an ACK is generated. They are only
/// removed once the sent ACK got acked. pns.ack_elicited is false if an ACK is already in-flight.
fn get_path_with_queued_acks(conn: &Connection) -> Option<(usize, &Path)> {
    if conn.is_established() {
        conn
            .paths
            .iter()
            .filter(|(_, p)| p.active_scid_seq.is_some())
            .filter(|(_, p)| conn
                .pkt_num_spaces
                .spaces
                .get(Epoch::Application, p.active_scid_seq.unwrap())
                .map(|pns| pns.recv_pkt_need_ack.len() > 0 && pns.ack_elicited)
                .unwrap_or(false)
            )
            .next()
    } else {
        None
    }
}

fn process_lost_frames(conn: &mut Connection, epoch: Epoch) {
    for (_, p) in conn.paths.iter_mut() {
        for lost in p.recovery.lost[epoch].drain(..) {
            match lost {
                Frame::CryptoHeader { offset, length } => {
                    conn.pkt_num_spaces.crypto.get_mut(epoch).crypto_stream.send.retransmit(offset, length);

                    conn.stream_retrans_bytes += length as u64;
                    p.stream_retrans_bytes += length as u64;
                    conn.retrans_count += 1;
                    p.retrans_count += 1;
                },

                Frame::StreamHeader { stream_id, offset, length, fin } => {
                    let stream = match conn.streams.get_mut(stream_id) {
                        Some(v) => v,
                        None => continue,
                    };

                    let was_flushable = stream.is_flushable();
                    let empty_fin = length == 0 && fin;
                    stream.send.retransmit(offset, length);

                    if (stream.is_flushable() && empty_fin) && !was_flushable {
                        let urgency = stream.urgency;
                        let incremental = stream.incremental;
                        conn.streams.push_flushable(stream_id, urgency, incremental);
                    }

                    conn.stream_retrans_bytes += length as u64;
                    p.stream_retrans_bytes += length as u64;

                    conn.retrans_count += 1;
                    p.retrans_count += 1;
                },

                Frame::ACK { .. } => {
                    conn.pkt_num_spaces.spaces.get_mut(epoch, 0).map(|pns| {pns.ack_elicited = true;}).ok();
                },

                Frame::ResetStream { stream_id, error_code, final_size } => {
                    if conn.streams.get(stream_id).is_some() {
                        conn.streams.mark_reset(stream_id, true, error_code, final_size);
                    }
                },

                Frame::HandshakeDone if !conn.handshake_done_acked => {
                    conn.handshake_done_sent = false;
                },

                Frame::MaxStreamData { stream_id, .. } => {
                    if conn.streams.get(stream_id).is_some() {
                        conn.streams.mark_almost_full(stream_id, true);
                    }
                },

                Frame::MaxData { .. } => {
                    conn.almost_full = true;
                },

                Frame::NewConnectionId { seq_num, .. } => {
                    conn.ids.mark_advertise_new_scid_seq(seq_num, true);
                },

                Frame::RetireConnectionId { seq_num } => {
                    conn.ids.mark_retire_dcid_seq(seq_num, true);
                },

                Frame::ACKMP { space_identifier, .. } => {
                    conn.pkt_num_spaces.spaces.get_mut(epoch, space_identifier).map(|pns| {pns.ack_elicited = true;}).ok();
                },

                _ => (),
            }
        }
    }
}

/// Requests an ACK-elicitig packet on the frist path that has not sent
/// an ACK-eliciting packet in the last N ms.
pub fn probe_idle_paths(conn: &mut Connection, timeout: Duration) -> Option<(usize, SocketAddr, SocketAddr)> {
    let idle_pid = conn.paths.iter()
        .filter(|(_, p)| {
            p.recovery
                .last_sent_of_ack_eliciting_pkt()
                .map(|s| timeout.saturating_sub(s.elapsed()) == Duration::ZERO)
                .unwrap_or(false)
        })
        .nth(0)
        .map(|(pid, _)| pid);

    if let Some(pid) = idle_pid {
        let p = conn.paths.get_mut(pid).unwrap();
        let addrs = (p.local_addr(), p.peer_addr());
        let cwnd_av = p.recovery.cwnd_available();
        if cwnd_av > 0 && p.recovery.pto_count == 0 {
            debug!(
                "MinRTT ping idle path {} with cwnd_av={}, pto={}",
                pid,
                p.recovery.cwnd_available(),
                p.recovery.pto_count
            );
            conn.send_ack_eliciting_on_path(addrs.0, addrs.1).unwrap();
            return Some((pid, addrs.0, addrs.1));
        }
    }
    None
}

/// 3 = max paths
pub type SchedulingDecisions = [u64; 3];

struct ControlFrameConstructor {
    ack: bool,
    ackmp: bool,
    path_response: bool,
    path_challenge: bool,
    new_connection_id: bool,
    handshake_done: bool,
    max_streams_bidi: bool,
    max_streams_uni: bool,
    data_blocked: bool,
    max_stream_data: HashMap<u64, bool>,
    max_data: bool,
    stop_sending: Vec<(u64, u64)>,
    reset_stream: Vec<(u64, (u64, u64))>,
    stream_data_blocked: Vec<(u64, u64)>,
    retire_connection: bool,
    path_abandon: bool,
    path_status: bool,
    connection_close: bool,
    application_close: bool,
}

impl ControlFrameConstructor {
    fn new(conn: &mut Connection) -> Self {
        let stop_sending = conn.streams.stopped().map(|(&k, &v)| (k,v)).collect();
        let reset_stream = conn.streams.reset().map(|(&k, &v)| (k, v)).collect();
        let stream_data_blocked = conn.streams.blocked().map(|(&k, &v)|(k, v)).collect();
        ControlFrameConstructor {
            ack: false,
            ackmp: false,
            path_response: false,
            path_challenge: false,
            new_connection_id: false,
            handshake_done: false,
            max_streams_bidi: false,
            max_streams_uni: false,
            data_blocked: false,
            max_stream_data: HashMap::new(),
            max_data: false,
            stop_sending,
            reset_stream,
            stream_data_blocked,
            retire_connection: false,
            path_abandon: false,
            path_status: false,
            connection_close: false,
            application_close: false,
        }
    }

    fn switch_path(&mut self) {
        //TODO: think about this
        self.path_response = false;
        self.path_challenge = false;
        //self.path_abandon = false; //TODO: ??
        //self.path_status = false;//TODO: ??
    }

    /// always returns ack/ackmp first
    fn get_next_control_frame(&mut self, conn: &mut Connection, pid: usize, pkt_type: packet::Type, epoch: Epoch) -> Option<frame::Frame> {
        //TODO: find out why there are no frames returned!
        //let epoch = match pkt_type.to_epoch().ok() {
        //    Some(v) => v,
        //    None => return None,
        //};

        //println!("Trying to generate CFs for packet type: {:?} with epoch: {:?}", pkt_type, epoch);
        let multiple_packet_number_spaces = conn.use_path_pkt_num_space(epoch);
        let n_paths = conn.paths.len();
        let is_closing = conn.local_error().is_some();
        let path = conn.paths.get_mut(pid).expect(
            "failed to get mutable best path after deriving scheduling decision",
        );


        let path_active = path.active();
        let path_active_scid_seq = path.active_scid_seq;
        let path_validation_requested = path.validation_requested();
        let path_rtt = path.recovery.rtt();
        let dcid_seq = match path.active_dcid_seq {
            Some(v) => v,
            None => return None,
        };
        let space_id = if multiple_packet_number_spaces {
            dcid_seq
        } else {
            packet::INITIAL_PACKET_NUMBER_SPACE_ID
        };

        let pkt_space = conn
            .pkt_num_spaces
            .spaces
            .get_mut_or_create(epoch, space_id);

        if !self.ack
            && !multiple_packet_number_spaces
            && pkt_space.ack_elicited
            && pkt_space.recv_pkt_need_ack.len() > 0
            && path_active
        {
            let ack_delay = pkt_space.largest_rx_pkt_time.elapsed();
            let ack_delay = ack_delay.as_micros() as u64
                / 2_u64
                    .pow(conn.local_transport_params.ack_delay_exponent as u32);

            let frame = frame::Frame::ACK {
                ack_delay,
                ranges: pkt_space.recv_pkt_need_ack.clone(),
                ecn_counts: None,
            };

            //TODO: what if the frame generated in the last iteration was thrown away?
            self.ack = true;
            return Some(frame);
        }

        if !self.ackmp
            && multiple_packet_number_spaces
            && path_active
        {
            if let Some(active_scid_seq) = path_active_scid_seq {
                let pns = match conn.pkt_num_spaces.spaces.get_mut(epoch, active_scid_seq).ok() {
                    Some(v) => v,
                    None => return None,
                };
                if pns.recv_pkt_need_ack.len() > 0
                    && (pns.ack_elicited/* || ack_eleicit_required */)
                {
                    let ack_delay = pns.largest_rx_pkt_time.elapsed();

                    let ack_delay = ack_delay.as_micros() as u64
                        / 2_u64.pow(
                            conn.local_transport_params.ack_delay_exponent as u32,
                        );

                    let frame = frame::Frame::ACKMP {
                        space_identifier: active_scid_seq,
                        ack_delay,
                        ranges: pns.recv_pkt_need_ack.clone(),
                        ecn_counts: None,
                    };

                    if pns.ack_elicited
                    /* || frame.wire_len() < cwnd_available */
                    {
                        self.ackmp = true;
                        return Some(frame);
                    }
                }
            }
        }

        if pkt_type == packet::Type::Short {
            if !self.path_response {
                while let Some(challenge) = path.pop_received_challenge() {
                    //TODO: change to peek/iter_received_challenge and pop them in push paket macro
                    let frame = frame::Frame::PathResponse { data: challenge };
                    //TODO: if push_to_packet_failed, add other response frames back to path challenge queue while updating the states!
                    self.path_challenge = true;
                    return Some(frame);
                    // break; //Take only one challenge for now

                }
            }

            if !self.path_challenge
                && path_validation_requested
            {
                let data = rand::rand_u64().to_be_bytes();
                let frame = frame::Frame::PathChallenge { data };

                self.path_challenge = true;
                return Some(frame);
            }

            if !is_closing {
                if !self.new_connection_id {
                    while let Some(seq_num) = conn.ids.next_advertise_new_scid_seq() {
                        let frame = match conn.ids.get_new_connection_id_frame_for(seq_num).ok() {
                            Some(v) => v,
                            None => return None,
                        };

                        self.new_connection_id = true;
                        return Some(frame);
                    }
                }

                if path_active {
                    if !self.handshake_done
                        && conn.handshake_completed
                        && !conn.handshake_done_sent
                        && conn.is_server
                    {
                        let frame = frame::Frame::HandshakeDone;
                        self.handshake_done = true;
                        return Some(frame);

                    }

                    if !self.max_streams_bidi
                        && conn.streams.should_update_max_streams_bidi()
                    {
                        let frame = frame::Frame::MaxStreamsBidi { max: conn.streams.max_streams_bidi_next()
                        };

                        self.max_streams_bidi = true;
                        return Some(frame);
                    }

                    if !self.max_streams_uni
                        && conn.streams.should_update_max_streams_uni()
                    {
                        let frame = frame::Frame::MaxStreamsUni {
                            max: conn.streams.max_streams_uni_next()
                        };

                        self.max_streams_uni = true;
                        return Some(frame);
                    }

                    if !self.data_blocked {
                        if let Some(limit) = conn.blocked_limit {
                            let frame = frame::Frame::DataBlocked { limit };

                            self.data_blocked = true;
                            return Some(frame);
                        }
                    }

                    //MAX_STREAM_DATA
                    for sid in conn.streams.almost_full() {
                        if self.max_stream_data.get(&sid).map(|v| *v).unwrap_or_default() {
                            continue;
                        }

                        let stream = match conn.streams.get_mut(sid) {
                            Some(v) => v,
                            None => {
                                conn.streams.mark_almost_full(sid, false);
                                continue;
                            },
                        };

                        stream.recv.autotune_window(Instant::now(), path.recovery.rtt());

                        let frame = frame::Frame::MaxStreamData {
                            stream_id: sid,
                            max: stream.recv.max_data_next(),
                        };

                        self.max_stream_data.insert(sid, true);
                        return Some(frame);
                    }

                    //MAX_DATA
                    if !self.max_data
                        && conn.almost_full
                        && conn.flow_control.max_data() < conn.flow_control.max_data_next()
                    {
                        conn.flow_control.autotune_window(Instant::now(), path_rtt);

                        let frame = frame::Frame::MaxData {
                            max: conn.flow_control.max_data_next(),
                        };
                        self.max_data = true;

                        return Some(frame);
                    }
                    //STOP_SENDING
                    while let Some((stream_id, error_code)) = self.stop_sending.pop() {
                        let frame = frame::Frame::StopSending { stream_id, error_code };

                        return Some(frame);
                    }

                    //RESET_STREAM
                    //NOTE: switch to vecdeque to use pop front in case that order matters?
                    while let Some((stream_id, (error_code, final_size)) ) = self.reset_stream.pop() {
                        let frame = frame::Frame::ResetStream { stream_id, error_code, final_size };

                        return Some(frame);
                    }

                    //STREAM_DATA_BLOCKED
                    //NOTE: switch to vecdeque to use pop front in case that order matters?
                    while let Some((stream_id, limit)) = self.stream_data_blocked.pop()  {
                        let frame = frame::Frame::StreamDataBlocked { stream_id, limit };

                        return Some(frame);
                    }

                    //RETIRE_CONNECTION
                    if !self.retire_connection {
                        while let Some(seq_num) = conn.ids.next_retire_dcid_seq() {
                            if seq_num == dcid_seq {
                                continue;
                            }

                            let frame = frame::Frame::RetireConnectionId { seq_num };

                            self.retire_connection = true;
                            return Some(frame);
                        }
                    }

                    //PATH_ABANDON
                    if !self.path_abandon {
                        while let Some(pid) = conn.paths.path_abandon() {
                            let abandoned_path = match conn.paths.get(pid).ok() {
                                Some(v) => v,
                                None => continue,
                            };
                            let dcid_seq_num = match abandoned_path.active_scid_seq.ok_or(Error::InvalidState).ok() {
                                Some(v) => v,
                                None => continue,
                            } ;
                            let (error_code, reason) = match abandoned_path.closing_error_code_and_reason().ok() {
                                Some(v) => v,
                                None => continue,
                            };

                            let frame = frame::Frame::PathAbandon { dcid_seq_num, error_code, reason };

                            self.path_abandon = true;
                            return Some(frame);
                        }
                    }

                    //PATH_STATUS
                    if !self.path_status {
                        while let Some((path_id, seq_num, status)) = conn.paths.path_status() {
                            let status_path = match conn.paths.get(path_id).ok() {
                                Some(v) => v,
                                None => continue,
                            };

                            let dcid_seq_num = match status_path.active_scid_seq {
                                Some(v) => v,
                                None => continue,
                            };

                            let frame = frame::Frame::PathStatus { dcid_seq_num, seq_num, status };

                            self.path_status = true;
                            return Some(frame);

                        }
                    }


                }

            }

        }


        //CONNECTION_CLOSE; last frame to be generated does not need a check if it has been
        //generated before
        if path_active || n_paths == 1 {
            if let Some(conn_err) = conn.local_error().as_ref() {
                if conn_err.is_app {
                    if pkt_type == packet::Type::Short
                        && !self.application_close
                    {
                        let frame = frame::Frame::ApplicationClose {
                            error_code: conn_err.error_code,
                            reason: conn_err.reason.clone()
                        };

                        self.application_close = true;
                        return Some(frame);
                    }
                    else if !self.connection_close {

                        let frame = frame::Frame::ConnectionClose {
                            error_code: conn_err.error_code,
                            frame_type: 0,
                            reason: conn_err.reason.clone(),
                        };

                        self.connection_close = true;
                        return Some(frame);
                    }
                    else {
                        return None;
                    }
                }
            }
        }



        None
    }

}


///
pub trait StreamScheduler: Debug {
    /// 
    fn derive_scheduling_decision(
        &mut self, _conn: &mut Connection, _now: time::Instant,
    ) -> Result<()> {
        Ok(())
    }
}

///
pub trait MultipathScheduler: Debug {
    ///
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)>;

    /// Returns the number of times each path was proposed for sending between
    /// each call of this function
    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions;

    /// send
    fn send(
        &mut self, conn: &mut Connection, out: &mut [u8],
    ) -> Result<(usize, SendInfo)> {
        let (from, to, _) = match self.get_best_path(conn) {
            Some(path) => path,
            None => return Err(crate::Error::Done),
        };

        conn.send_on_path(out, Some(from), Some(to))
    }
}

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
        MinRTT { decisions: [0,0,0], idle_probe_timeout: Duration::from_millis(100), dup_ack: false }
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
    fn _get_best_path<'a>(&mut self, conn: &'a Connection) -> Option<(usize, &'a Path)> {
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
            log::trace!("MinRTT: dgram_send_queue={}, min_cwnd={}", conn.dgram_send_queue_len(), min_cwnd);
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

impl MultipathScheduler for MinRTT {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("MinRTT: probe path {}", pid);
            self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        if let Some(p) = probe_idle_paths(conn, self.idle_probe_timeout) {
            self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_path = self._get_best_path(conn);
        let acks_path = get_path_with_queued_acks(conn);

        let (pid, path, instr) = match (best_path, acks_path) {
            (Some((best_pid, _)), Some((acks_pid, p))) => {
                if best_pid == acks_pid {
                    (acks_pid, Some(p), SendInstructions::all())
                } else {
                    (acks_pid, Some(p), SendInstructions::only_acks())
                }
            },

            (Some((pid, p)), None) => {
                (pid, Some(p), SendInstructions::all())
            },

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
            log::debug!("MinRTT: select P{} (best={:?} acks={:?})", decision, best_pid, acks_pid);
        }

        path.map(|p| (p.local_addr(), p.peer_addr(), instr))
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        let d = self.decisions;
        self.decisions = [0,0,0];
        d
    }
}

impl StreamScheduler for MinRTT {

    fn derive_scheduling_decision(
        &mut self, conn: &mut Connection, _now: time::Instant,
    ) -> Result<()> {

        let mut ordered_paths : Vec<(usize, usize, Duration)> = conn.paths.iter().map(|p| (p.0, p.1.recovery.cwnd_available(), p.1.recovery.rtt())).collect();
        ordered_paths.sort_by(|p1, p2| p1.2.partial_cmp(&p2.2).unwrap());
        ordered_paths.reverse();


        let mut cf_generator = ControlFrameConstructor::new(conn);

        for (pid, mut cwnd, _) in ordered_paths {
            cf_generator.switch_path(); //Reset all path-related fields

            //TODO: for some reason we are stuck in the handshake epoch
            let pkt_type = conn.write_pkt_type(pid)?;
            let epoch = pkt_type.to_epoch()?;

            if pkt_type != packet::Type::Short {
                //Only schedule on paths where we send 1-RTT packets; until then multipath is not enabled and we do not need to schedule anything!
                continue;
            }

            //Process Lost Frames
            //TODO: does this need to be done on all paths?? What about the epoch?
            process_lost_frames(conn, epoch);

            let is_closing = conn.local_error().is_some();
            let path = conn.paths.get_mut(pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );
            let path_active = path.active();

            let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();
            //TODO: for some reason only tries to schedule some frames??
            //What about congestion control?
            //println!("trying to get frames to schedule now!");
            while let Some(frame) = cf_generator.get_next_control_frame(conn, pid, pkt_type, epoch) {
                //println!("I am trying to schedule a frame: {:?}", frame);
                //TODO: only check frames that are congestion controlled
                //cwnd_check
                let frame_size = frame.wire_len();
                //TODO: ignore when acks
                if cwnd > frame_size {

                    cwnd -= frame_size;

                    frame_sched_buf.push_back(frame);
                }
                else {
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
            }


            //Push DGRAM Frames
            let max_dgram_len = conn.dgram_max_writable_len();
            let dgrams_to_emit = max_dgram_len.is_some();
            let stream_to_emit = conn.streams.has_flushable();

            let do_dgram = dgrams_to_emit && (conn.emit_dgram || !stream_to_emit); //TODO: think
                                                                                   //about when to
                                                                                   //send datagrams

            if do_dgram
                && path_active
                && !is_closing
            {
                let num = conn.dgram_send_queue.len();
                let frame = StreamData::Dgram { num };
                stream_sched_buf.push_back(frame);

            }

            //Push streams
            'outer: for (_prio, (noninc_queue, inc_queue)) in &conn.streams.flushable {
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
                    let token = StreamData::StreamOff { sid, off: stream_off, len: send_len };
                    stream_sizes.insert(sid, (stream_size - send_len as u64, stream_off + send_len as u64 ));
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
                    let token = StreamData::StreamOff { sid, off: stream_off, len: send_len };
                    stream_sizes.insert(sid, (stream_size - send_len as u64, stream_off + send_len as u64 ));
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
            }
            else {
                path.frame_sched_buf = Some(frame_sched_buf);
            }
            path.stream_sched_buf = Some(stream_sched_buf);
        }

        Ok(())
    }
}

#[derive(Debug, Default)]
///
pub struct DgramScheduler {
    data_pid: Option<usize>,
    dgram_pid: Option<usize>,
}

impl DgramScheduler {
    ///
    pub fn new(data_pid: Option<usize>, dgram_pid: Option<usize>) -> DgramScheduler {
        DgramScheduler {
            data_pid,
            dgram_pid,
        }
    }

    ///
    pub fn set_dgram_pid(&mut self, pid: usize) {
        self.dgram_pid = Some(pid);
    }

    ///
    pub fn set_data_pid(&mut self, pid: usize) {
        self.data_pid = Some(pid);
    }
}

impl StreamScheduler for DgramScheduler {
    fn derive_scheduling_decision(
        &mut self, conn: &mut Connection, _now: time::Instant,
    ) -> Result<()> {
        let paths: HashMap<usize, usize> = conn.paths.iter().map(|p| (p.1.recovery.cwnd_available(), p.0)).collect();

        let mut cf_generator = ControlFrameConstructor::new(conn);

        // let max_dram_len = conn.dgram_max_writable_len();

        let alt_pid = match paths.iter().map(|p| p.0).max() {
            Some(max_cwnd) if paths.get(max_cwnd).is_some() => paths.get(max_cwnd).unwrap().clone(),
            _ => conn.paths.get_active_path_id()?,
        };

        let dgram_pid = match self.dgram_pid {
            Some(pid) => pid,
            None => alt_pid,
        };

        let data_pid = match self.data_pid {
            Some(pid) => pid,
            None => alt_pid,
        };

        let mut dgram_sched_buf: VecDeque<StreamData> = VecDeque::new();

        let dgram_pkt_type = conn.write_pkt_type(dgram_pid)?;
        if dgram_pkt_type == packet::Type::Short {
            let path = conn.paths.get_mut(dgram_pid)?;

            if path.active() && !path.is_closing() {
                let num = conn.dgram_send_queue_len();
                let frame = StreamData::Dgram { num };
                dgram_sched_buf.push_back(frame);
            }
        }

        let data_pkt_type = conn.write_pkt_type(data_pid)?;
        let data_epoch = data_pkt_type.to_epoch()?;

        let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();
        while let Some(frame) = cf_generator.get_next_control_frame(conn, data_pid, data_pkt_type, data_epoch) {
            frame_sched_buf.push_back(frame);
        }

        let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();
        let data_path = conn.paths.get_mut(data_pid)?;

        //crypto frames
        let crypto_space = conn.pkt_num_spaces.crypto.get_mut(data_epoch);

        if crypto_space.crypto_stream.is_flushable()
            && data_path.active()
            && !data_path.is_closing()
        {
            let len = frame::MAX_CRYPTO_OVERHEAD; //TODO: change to something that makes sense
            let frame = StreamData::Crypto { len };
            stream_sched_buf.push_back(frame);
        }

        //Push streams
        let stream_sizes = conn.streams.get_stream_sizes();
        for (_prio, (noninc_queue, inc_queue)) in &conn.streams.flushable {
            for stream in noninc_queue {
                let sid = stream.0;
                let (stream_size, stream_off) = match stream_sizes.get(&sid) {
                    Some(v) => *v,
                    None => continue,
                };

                let token = StreamData::StreamOff { sid, off: stream_off, len: stream_size as usize};
                stream_sched_buf.push_back(token);
                //println!("scheduled to stream queue!");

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

                let token = StreamData::StreamOff { sid, off: stream_off, len: stream_size as usize };
                stream_sched_buf.push_back(token);

            }
        }

        data_path.frame_sched_buf = Some(frame_sched_buf);
        data_path.stream_sched_buf = Some(stream_sched_buf);


        let dgram_path = conn.paths.get_mut(dgram_pid)?;
        if let Some(mut buf) = dgram_path.stream_sched_buf.take() {
            dgram_sched_buf.append(&mut buf);
        }
        dgram_path.stream_sched_buf = Some(dgram_sched_buf);

        Ok(())
    }
}

///
#[derive(Debug, Default)]
pub struct DupScheduler {

}

impl StreamScheduler for DupScheduler {
    fn derive_scheduling_decision(
        &mut self, conn: &mut Connection, _now: time::Instant,
    ) -> Result<()> {
        let mut ordered_paths : Vec<(usize, usize, Duration)> = conn.paths.iter().map(|p| (p.0, p.1.recovery.cwnd_available(), p.1.recovery.rtt())).collect();
        ordered_paths.sort_by(|p1, p2| p1.2.partial_cmp(&p2.2).unwrap());
        //ordered_paths.reverse(); //leave best path at the back

        let mut cf_generator = ControlFrameConstructor::new(conn);

        let (pid, mut cwnd, _) = match ordered_paths.pop() {
            Some(v) => v,
            None => return Err(Error::Done),
        };
        let pkt_type = conn.write_pkt_type(pid)?;
        let epoch = pkt_type.to_epoch()?;

        if pkt_type != packet::Type::Short {
            return Ok(());
        }

        process_lost_frames(conn, epoch);

        let is_closing = conn.local_error().is_some();
        let path = conn.paths.get_mut(pid).expect("failed to get mutable path reference");
        let path_active = path.active();

        let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();
        let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();

        while let Some(frame) = cf_generator.get_next_control_frame(conn, pid, pkt_type, epoch) {
            let frame_size = frame.wire_len();
            if cwnd > frame_size {
                cwnd -= frame_size;
                frame_sched_buf.push_back(frame);
            }
            else {
                break;
            }
        }

        let crypto_space = conn.pkt_num_spaces.crypto.get_mut(epoch);
        if crypto_space.crypto_stream.is_flushable()
            && path_active
            && !is_closing
        {
            let len = frame::MAX_CRYPTO_OVERHEAD; //TODO: change to something that makes sense
            let frame = StreamData::Crypto { len };
            stream_sched_buf.push_back(frame);
        }


        //Push DGRAM Frames
        let max_dgram_len = conn.dgram_max_writable_len();
        let dgrams_to_emit = max_dgram_len.is_some();
        let stream_to_emit = conn.streams.has_flushable();

        let do_dgram = dgrams_to_emit && (conn.emit_dgram || !stream_to_emit); //TODO: think
                                                                               //about when to
                                                                               //send datagrams

        if do_dgram
            && path_active
            && !is_closing
        {
            let num = conn.dgram_send_queue.len();
            let frame = StreamData::Dgram { num };
            stream_sched_buf.push_back(frame);

        }


        let mut stream_sizes = conn.streams.get_stream_sizes();

        //Push streams
        'outer: for (_prio, (noninc_queue, inc_queue)) in &conn.streams.flushable {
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
                let token = StreamData::StreamOff { sid, off: stream_off, len: send_len };
                stream_sizes.insert(sid, (stream_size - send_len as u64, stream_off + send_len as u64 ));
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
                let token = StreamData::StreamOff { sid, off: stream_off, len: send_len };
                stream_sizes.insert(sid, (stream_size - send_len as u64, stream_off + send_len as u64 ));
                cwnd -= send_len;
                stream_sched_buf.push_back(token);
                //println!("scheduled to stream queue!");

                if cwnd == 0 {
                    break 'outer;
                }
            }
        }

        for (pid, _, _) in ordered_paths {
            let path = conn.paths.get_mut(pid).expect("could not get path");
            path.frame_sched_buf = Some(frame_sched_buf.clone());
            path.stream_sched_buf = Some(stream_sched_buf.clone());
        }

        let path = conn.paths.get_mut(pid).expect("could not get path");
        path.frame_sched_buf = Some(frame_sched_buf);
        path.stream_sched_buf = Some(stream_sched_buf);
        Ok(())
    }
}

#[derive(Debug)]
/// Round robin multipath scheduler
pub struct RoundRobin {
    decisions: SchedulingDecisions,
    prev_path: usize,
}

impl Default for RoundRobin {
    fn default() -> Self {
        Self::new()
    }
}

impl RoundRobin {
    /// Create a new RoundRobin multipath scheduler
    pub fn new() -> RoundRobin {
        RoundRobin { decisions: [0,0,0], prev_path: 0 }
    }

    fn get_best_data_path<'a>(&mut self, conn: &'a Connection, consider_unavailable: bool, consider_full_cwnd: bool) -> Option<usize> {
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
        let (path_id, path) =
            av_paths.iter().find(|(path_id, _)| *path_id > self.prev_path).unwrap_or(&av_paths[0]);
        self.prev_path = *path_id;
        trace!("RR: select P{} ({} av_paths), {} -> {}", path_id, av_paths.len(), path.local_addr(), path.peer_addr());
        return Some(*path_id);
    }

    fn get_best_ack_path<'a>(&mut self, conn: &'a Connection) -> Option<usize> {
        // When using multiple packet number spaces, let's force ACK_MP sending
        // on their corresponding paths.
        if conn.is_multipath_enabled() {
            if let Some(pid) =
                conn.pkt_num_spaces
                    .spaces
                    .application_data_space_ids()
                    .find_map(|seq| {
                        conn.pkt_num_spaces
                            .is_ready(crate::packet::Epoch::Application, Some(seq))
                            .then(|| {
                                conn.ids.get_scid(seq).ok().and_then(|e| {
                                    e.path_id.and_then(|pid| {
                                        conn.paths.get(pid).ok().and_then(|p| {
                                            (p.active() && p.status() == PathStatus::Available).then_some(pid)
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

    fn get_sp_fallback<'a>(&mut self, conn: &'a Connection) -> Option<usize> {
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


impl MultipathScheduler for RoundRobin {
    fn get_best_path<'a>(&mut self, conn: &'a mut Connection) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("RR probe path {}", pid);
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        if !conn.paths.multipath() {
            return resolve_pid(conn, self.get_sp_fallback(conn));
        }

        let dgrams_to_emit = conn.dgram_send_queue.has_pending();
        let stream_to_emit = conn.streams.has_flushable();
        let scheduled_pid = if dgrams_to_emit || stream_to_emit {
            self.get_best_data_path(conn, false, false)
        } else {
            self.get_best_ack_path(conn)
        }
        .or_else(|| self.get_best_data_path(conn, false, true));

        resolve_pid(conn, scheduled_pid)
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        self.decisions
    }

}

fn resolve_pid<'a>(conn: &'a Connection, path_id: Option<usize>) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
    let path_id = path_id?;
    let path = conn.paths.get(path_id).ok()?;
    Some((path.local_addr(), path.peer_addr(), SendInstructions::all()))
}

/// The blest scheduler
#[derive(Debug)]
pub struct Blest {
    decisions: SchedulingDecisions,
    /// correction factor (in percent)
    lambda_100: usize,
    lambda_100_min: usize,
    lambda_100_max: usize,
    delta_lambda_bad: usize,
    delta_lambda_good: usize,
    last_retrans: usize,
    last_lambda_update: Instant,
}

impl Default for Blest {
    fn default() -> Self {
        Self::new()
    }
}

impl Blest {
    ///
    pub fn new() -> Blest {
        Blest {
            decisions: [0,0,0],
            lambda_100: 120,
            lambda_100_min: 100,
            lambda_100_max: 130,
            delta_lambda_bad: 4,
            delta_lambda_good: 1,
            last_retrans: 0,
            last_lambda_update: Instant::now(),
        }
    }

    fn update_lambda(&mut self, retrans_count: usize, rtt: Duration) {
        // let now = Instant::now();

        if self.last_lambda_update.elapsed() < rtt {
            return;
        }

        self.last_lambda_update = Instant::now();

        if retrans_count > self.last_retrans {
            // slow down path
            self.lambda_100 += self.delta_lambda_bad;
        } else {
            // use path more
            self.lambda_100 -= self.delta_lambda_good;
        }

        self.lambda_100 = self
            .lambda_100
            .clamp(self.lambda_100_min, self.lambda_100_max);
    }
}

impl MultipathScheduler for Blest {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        // if any paths require a probing packet, schedule one
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("BLEST probe path {}", pid);
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        let mut minrtt = MinRTT::new();

        let (best_id, best_path) = minrtt._get_best_path(conn)?;

        let (fast_id, fast_path) = conn
            .paths
            .iter()
            .filter(|(_, p)| p.active())
            .min_by_key(|(_, p)| p.recovery.rtt())?;
        log::trace!(
            "BLEST fast path: {} -> {}",
            fast_path.local_addr(),
            fast_path.peer_addr()
        );

        // BLEST and minRTT don't agree on the best path
        if fast_id != best_id {
            self.update_lambda(conn.retrans_count, fast_path.recovery.rtt());

            // number of roundtrips the fast subflow will do in the same time as the
            // slow subflow will do one roundtrip
            let num_rtts: usize = (best_path.recovery.rtt().as_micros()
                / fast_path.recovery.rtt().as_micros())
                as usize;

            // let mss_slow = best_path.recovery.max_datagram_size();
            let mss_fast = fast_path.recovery.max_datagram_size();

            // cwnd is already in multiples of mss, so do not multiply
            let cwnd = fast_path.recovery.cwnd();
            let fast_bytes_estimate =
                (cwnd + ((num_rtts - 1) / 2) * mss_fast) * num_rtts;

            // scale with lambda
            let fast_bytes_estimate =
                (fast_bytes_estimate * self.lambda_100) / 100;

            // available_bytes in the send window is just conn.tx_cap ?
            // => NO! conn.tx_cap is only relevant for send_stream.
            // will always be 0 here since techically we cannot send anymore

            // TODO:: bytes_in_flight is technically private, find better calculation using
            // Path::cwnd and Path::cwnd_available
            let inflight_slow = best_path.recovery.bytes_in_flight();
            let available_bytes: usize = conn
                .paths
                .iter()
                .filter(|(_, p)| p.active())
                .map(|(_, p)| p.recovery.cwnd())
                .filter(|cwnd| *cwnd != std::usize::MAX)
                .sum();

            let available_bytes = available_bytes - inflight_slow;

            trace!(
                "numrtts={} mss={} cwnd={} lambda={} fast_bytes={} available_bytes={}",
                num_rtts,
                mss_fast,
                fast_path.recovery.cwnd(),
                self.lambda_100,
                fast_bytes_estimate,
                available_bytes
            );

            if fast_bytes_estimate > available_bytes {
                log::trace!("BLEST don't send on path {}", best_id);
                return None;
            }
        }

        log::trace!(
            "BLEST send best path: {}, {} -> {}",
            best_id,
            best_path.local_addr(),
            best_path.peer_addr()
        );

        // BLEST and MinRTT agree on the best path or we send on the slower path,
        // even though fastest path is not available
        Some((best_path.local_addr(), best_path.peer_addr(), SendInstructions::all()))
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        self.decisions
    }
}

/// Default MinRTT scheduler
#[derive(Debug, Default)]
pub struct BestPath {
    decisions: SchedulingDecisions,

    // path_id
    best_path: Option<usize>,
}

impl BestPath {
    const RTT_MARGIN_PERC: f32 = 0.2;
    const RTT_MARGIN_MIN: Duration = Duration::from_millis(5);

    /// new minrtt scheduler
    pub fn new() -> Self {
        Self { decisions: [0,0,0], best_path: None }
    }

    /// Internal get_best_path method,
    fn _get_best_path<'a>(&mut self, conn: &'a Connection) -> Option<usize> {
        let (best_pid, best_rtt) = self.current_best_path(conn)?;

        self.best_path = match self.best_path {
            None => Some(best_pid),
            Some(pid) if pid == best_pid => Some(pid),
            Some(pid) => {
                let path = match conn.paths.get(pid) {
                    Ok(p) => p,
                    Err(e) => {
                        error!("failed to get best_path: {}", e);
                        return Some(best_pid);
                    }
                };

                if path.recovery.pto_count > 0 || path.recovery.cwnd_available() == usize::MAX {
                    debug!("Switch from P{} to P{} due to PTO", self.best_path.unwrap(), best_pid);
                    return Some(best_pid);
                }

                let rtt = path.recovery.rtt();
                let limit  = max(rtt - rtt.mul_f32(Self::RTT_MARGIN_PERC), Self::RTT_MARGIN_MIN);

                if limit > best_rtt {
                    debug!("Switch from P{} to P{} due to RTT {:?} > {:?}",
                        self.best_path.unwrap(), best_pid,
                        rtt, best_rtt);
                    Some(best_pid)
                } else {
                    debug!("Sticking to P{} compared to P{} due to RTT {:?} < {:?}",
                        self.best_path.unwrap(), best_pid,
                        rtt, best_rtt);
                    Some(pid)
                }
            },
        };

        self.best_path
    }

    fn current_best_path<'a>(&mut self, conn: &'a Connection) -> Option<(usize, Duration)> {
        conn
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
                !p.is_standby()
                && p.active()
                // Don't send on PTOed paths unless loss probes are queued (that will be reinjected by send_single)
                // TODO: remove this?
                && (p.recovery.pto_count == 0 || p.recovery.cwnd_available() == usize::MAX)
            })
            // Lowest-latency first.
            .min_by_key(|(_, p)| p.recovery.rtt())
            .map(|(pid, p)| (pid, p.recovery.rtt()))
        // TODO: return a path if all paths are standby
        // conn.paths.consider_standby_paths()
    }
}

impl MultipathScheduler for BestPath {
    fn get_best_path<'a>(
        &mut self, conn: &'a mut Connection,
    ) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
        if let Some((pid, p)) = get_probing_path(conn) {
            log::debug!("BestPath: probe path {}", pid);
            self.decisions[pid] += 1;
            // Possibly sends stream data along with PATH_RESPONSE
            return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
        }

        if let Some(p) = probe_idle_paths(conn, Duration::from_millis(100)) {
            self.decisions[p.0] += 1;
            return Some((p.1, p.2, SendInstructions::all()));
        }

        let best_pid = self._get_best_path(conn);
        let acks_path = get_path_with_queued_acks(conn);

        let (pid, instr) = match (best_pid, acks_path) {
            (Some(best_pid), Some((acks_pid, _))) => {
                if best_pid == acks_pid {
                    (Some(acks_pid), SendInstructions::all())
                } else {
                    (Some(acks_pid), SendInstructions::only_acks())
                }
            },

            (Some(pid), None) => {
                (Some(pid), SendInstructions::all())
            },

            (None, Some((pid, _))) => {
                (Some(pid), SendInstructions::only_acks())
            },

            _ => (None, SendInstructions::all()),
        };

        if let Some(pid) = pid {
            self.decisions[pid] += 1;
        }

        if log_enabled!(log::Level::Debug) {
            let acks_pid = acks_path.map(|(pid, _)| pid);
            let decision = if let Some(pid) = pid {
                format!("{} {:?}", pid, instr)
            } else {
                "None".to_string()
            };
            log::debug!("BestPath: return P{} (best={:?} acks={:?})", decision, best_pid, acks_pid);
        }

        pid.map(|pid| {
            let p = conn.paths.get(pid).unwrap();
            (p.local_addr(), p.peer_addr(), instr)
        })
    }

    fn pop_scheduling_decisions(&mut self) -> SchedulingDecisions {
        let d = self.decisions;
        self.decisions = [0,0,0];
        d
    }
}

#[cfg(test)]
mod tests {}
