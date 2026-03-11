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
use crate::Result;
use crate::SendInfo;
use crate::SendInstructions;

use std::collections::HashMap;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::time;
use std::time::Duration;
use std::time::Instant;

/// 3 = max paths
pub type SchedulingDecisions = [u64; 3];

/// "Legacy" scheduling interface
pub trait PacketScheduler: Debug + Send + Sync {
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

/// Legacy. Get a path that requires probing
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

/// Legacy. Get a path that has outstanding ACKs.
/// Attention: lost ACKs are only detected once conn::send_single has been run once
/// Gotcha: entries are not removed from recv_pkt_need_ack when an ACK is generated. They are only
/// removed once the sent ACK got acked. pns.ack_elicited is false if an ACK is already in-flight.
fn get_path_with_queued_acks(conn: &Connection) -> Option<(usize, &Path)> {
    if conn.is_established() {
        conn.paths
            .iter()
            .filter(|(_, p)| p.active_scid_seq.is_some())
            .filter(|(_, p)| {
                conn.pkt_num_spaces
                    .spaces
                    .get(Epoch::Application, p.active_scid_seq.unwrap())
                    .map(|pns| {
                        pns.recv_pkt_need_ack.len() > 0 && pns.ack_elicited
                    })
                    .unwrap_or(false)
            })
            .next()
    } else {
        None
    }
}

/// Legacy. Requests an ACK-elicitig packet on the frist path that has not sent
/// an ACK-eliciting packet in the last N ms.
pub fn probe_idle_paths(
    conn: &mut Connection, timeout: Duration,
) -> Option<(usize, SocketAddr, SocketAddr)> {
    let idle_pid = conn
        .paths
        .iter()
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

fn resolve_pid<'a>(
    conn: &'a Connection, path_id: Option<usize>,
) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
    let path_id = path_id?;
    let path = conn.paths.get(path_id).ok()?;
    Some((path.local_addr(), path.peer_addr(), SendInstructions::all()))
}

/// New scheduling interface
pub trait FrameScheduler: Debug + Send + Sync {
    ///
    fn derive_scheduling_decision(
        &mut self, _conn: &mut Connection, _now: time::Instant,
    ) -> Result<()> {
        Ok(())
    }
}

fn process_lost_frames(conn: &mut Connection, epoch: Epoch) {
    for (_, p) in conn.paths.iter_mut() {
        for lost in p.recovery.lost[epoch].drain(..) {
            match lost {
                Frame::CryptoHeader { offset, length } => {
                    conn.pkt_num_spaces
                        .crypto
                        .get_mut(epoch)
                        .crypto_stream
                        .send
                        .retransmit(offset, length);

                    conn.stream_retrans_bytes += length as u64;
                    p.stream_retrans_bytes += length as u64;
                    conn.retrans_count += 1;
                    p.retrans_count += 1;
                },

                Frame::StreamHeader {
                    stream_id,
                    offset,
                    length,
                    fin,
                } => {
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
                        conn.streams.push_flushable(
                            stream_id,
                            urgency,
                            incremental,
                        );
                    }

                    conn.stream_retrans_bytes += length as u64;
                    p.stream_retrans_bytes += length as u64;

                    conn.retrans_count += 1;
                    p.retrans_count += 1;
                },

                Frame::ACK { .. } => {
                    conn.pkt_num_spaces
                        .spaces
                        .get_mut(epoch, 0)
                        .map(|pns| {
                            pns.ack_elicited = true;
                        })
                        .ok();
                },

                Frame::ResetStream {
                    stream_id,
                    error_code,
                    final_size,
                } => {
                    if conn.streams.get(stream_id).is_some() {
                        conn.streams
                            .mark_reset(stream_id, true, error_code, final_size);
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

                Frame::ACKMP {
                    space_identifier, ..
                } => {
                    conn.pkt_num_spaces
                        .spaces
                        .get_mut(epoch, space_identifier)
                        .map(|pns| {
                            pns.ack_elicited = true;
                        })
                        .ok();
                },

                _ => (),
            }
        }
    }
}

// TODO: Rewrite to static function that returns Vec (or writes to provided Vec
// TODO: split of get_path_specific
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
        let stop_sending =
            conn.streams.stopped().map(|(&k, &v)| (k, v)).collect();
        let reset_stream = conn.streams.reset().map(|(&k, &v)| (k, v)).collect();
        let stream_data_blocked =
            conn.streams.blocked().map(|(&k, &v)| (k, v)).collect();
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
    /// TODO: don't take mut reference on Connection
    fn get(
        &mut self, conn: &mut Connection, pid: usize, pkt_type: packet::Type,
        epoch: Epoch,
    ) -> Option<frame::Frame> {
        //TODO: find out why there are no frames returned!
        //let epoch = match pkt_type.to_epoch().ok() {
        //    Some(v) => v,
        //    None => return None,
        //};

        //println!("Trying to generate CFs for packet type: {:?} with epoch: {:?}", pkt_type, epoch);
        let multiple_packet_number_spaces = conn.use_path_pkt_num_space(epoch);
        let n_paths = conn.paths.len();
        let is_closing = conn.local_error().is_some();
        let path = conn.paths.get(pid).expect(
            "failed to get mutable best path after deriving scheduling decision",
        );

        let path_active = path.active();
        let path_active_scid_seq = path.active_scid_seq;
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

        // TODO: do I need or_create?
        let pkt_space = conn
            .pkt_num_spaces
            .spaces
            .get_mut_or_create(epoch, space_id);
        // TODO: .get(epoch, space_id).unwrap();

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

        if !self.ackmp && multiple_packet_number_spaces && path_active {
            if let Some(active_scid_seq) = path_active_scid_seq {
                let pns = match conn
                    .pkt_num_spaces
                    .spaces
                    .get(epoch, active_scid_seq)
                    .ok()
                {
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

        if pkt_type == packet::Type::Short && !is_closing {
            if !self.new_connection_id {
                while let Some(seq_num) = conn.ids.next_advertise_new_scid_seq() {
                    let frame = match conn
                        .ids
                        .get_new_connection_id_frame_for(seq_num)
                        .ok()
                    {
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
                    let frame = frame::Frame::MaxStreamsBidi {
                        max: conn.streams.max_streams_bidi_next(),
                    };

                    self.max_streams_bidi = true;
                    return Some(frame);
                }

                if !self.max_streams_uni
                    && conn.streams.should_update_max_streams_uni()
                {
                    let frame = frame::Frame::MaxStreamsUni {
                        max: conn.streams.max_streams_uni_next(),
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
                    if self
                        .max_stream_data
                        .get(&sid)
                        .map(|v| *v)
                        .unwrap_or_default()
                    {
                        continue;
                    }

                    // TODO: move side-effect to get_packet_for_path
                    let stream = match conn.streams.get_mut(sid) {
                        Some(v) => v,
                        None => {
                            conn.streams.mark_almost_full(sid, false);
                            continue;
                        },
                    };

                    stream
                        .recv
                        .autotune_window(Instant::now(), path.recovery.rtt());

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
                    && conn.flow_control.max_data()
                        < conn.flow_control.max_data_next()
                {
                    // TODO: Compute the new window in get_packet_for_path and overwrite max in MaxData frame?
                    conn.flow_control.autotune_window(Instant::now(), path_rtt);

                    let frame = frame::Frame::MaxData {
                        max: conn.flow_control.max_data_next(),
                    };
                    self.max_data = true;

                    return Some(frame);
                }
                //STOP_SENDING
                while let Some((stream_id, error_code)) = self.stop_sending.pop()
                {
                    let frame = frame::Frame::StopSending {
                        stream_id,
                        error_code,
                    };

                    return Some(frame);
                }

                //RESET_STREAM
                //NOTE: switch to vecdeque to use pop front in case that order matters?
                while let Some((stream_id, (error_code, final_size))) =
                    self.reset_stream.pop()
                {
                    let frame = frame::Frame::ResetStream {
                        stream_id,
                        error_code,
                        final_size,
                    };

                    return Some(frame);
                }

                //STREAM_DATA_BLOCKED
                //NOTE: switch to vecdeque to use pop front in case that order matters?
                while let Some((stream_id, limit)) =
                    self.stream_data_blocked.pop()
                {
                    let frame =
                        frame::Frame::StreamDataBlocked { stream_id, limit };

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
                        let dcid_seq_num = match abandoned_path
                            .active_scid_seq
                            .ok_or(Error::InvalidState)
                            .ok()
                        {
                            Some(v) => v,
                            None => continue,
                        };
                        let (error_code, reason) = match abandoned_path
                            .closing_error_code_and_reason()
                            .ok()
                        {
                            Some(v) => v,
                            None => continue,
                        };

                        let frame = frame::Frame::PathAbandon {
                            dcid_seq_num,
                            error_code,
                            reason,
                        };

                        self.path_abandon = true;
                        return Some(frame);
                    }
                }

                //PATH_STATUS
                if !self.path_status {
                    while let Some((path_id, seq_num, status)) =
                        conn.paths.path_status()
                    {
                        let status_path = match conn.paths.get(path_id).ok() {
                            Some(v) => v,
                            None => continue,
                        };

                        let dcid_seq_num = match status_path.active_scid_seq {
                            Some(v) => v,
                            None => continue,
                        };

                        let frame = frame::Frame::PathStatus {
                            dcid_seq_num,
                            seq_num,
                            status,
                        };

                        self.path_status = true;
                        return Some(frame);
                    }
                }
            }
        }

        //CONNECTION_CLOSE; last frame to be generated does not need a check if it has been
        //generated before
        if path_active || n_paths == 1 {
            if let Some(conn_err) = conn.local_error().as_ref() {
                if conn_err.is_app {
                    if pkt_type == packet::Type::Short && !self.application_close
                    {
                        let frame = frame::Frame::ApplicationClose {
                            error_code: conn_err.error_code,
                            reason: conn_err.reason.clone(),
                        };

                        self.application_close = true;
                        return Some(frame);
                    } else if !self.connection_close {
                        let frame = frame::Frame::ConnectionClose {
                            error_code: conn_err.error_code,
                            frame_type: 0,
                            reason: conn_err.reason.clone(),
                        };

                        self.connection_close = true;
                        return Some(frame);
                    } else {
                        return None;
                    }
                }
            }
        }

        None
    }

    fn get_path_specific(
        &mut self, conn: &mut Connection, pid: usize, pkt_type: packet::Type,
        _epoch: Epoch,
    ) -> Option<frame::Frame> {
        let path = conn.paths.get_mut(pid).expect(
            "failed to get mutable best path after deriving scheduling decision",
        );
        let path_validation_requested = path.validation_requested();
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

            if !self.path_challenge && path_validation_requested {
                let data = rand::rand_u64().to_be_bytes();
                let frame = frame::Frame::PathChallenge { data };

                self.path_challenge = true;
                return Some(frame);
            }
        }

        None
    }
}

/// Available multipath packet schedulers.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum PacketSchedulerAlgo {
    /// MinRTT Packet Scheduler
    MinRTT = 0,
    /// RoundRobin Packet Scheduler
    RoundRobin = 1,
}

impl std::str::FromStr for PacketSchedulerAlgo {
    type Err = crate::Error;
    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        use PacketSchedulerAlgo::*;
        match name {
            "minrtt" => Ok(MinRTT),
            "min-rtt" => Ok(MinRTT),
            "roundrobin" => Ok(RoundRobin),
            "round-robin" => Ok(RoundRobin),
            _ => Err(crate::Error::MultipathScheduler),
        }
    }
}

impl std::fmt::Display for PacketSchedulerAlgo {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        use PacketSchedulerAlgo::*;
        match self {
            MinRTT => write!(f, "MinRTT"),
            RoundRobin => write!(f, "RoundRobin"),
        }
    }
}

/// Available multipath frame schedulers.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FrameSchedulerAlgo {
    /// MinRTT frame scheduler
    MinRTT = 0,
    /// RoundRobin frame scheduler
    RoundRobin = 1,
    /// PreferPath frame scheduler
    PreferPath = 2,
    /// Multipath proxy frame scheduler
    Proxy = 3,

    ECF = 4,
}

impl std::str::FromStr for FrameSchedulerAlgo {
    type Err = crate::Error;
    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        use FrameSchedulerAlgo::*;
        match name {
            "minrtt" => Ok(MinRTT),
            "min-rtt" => Ok(MinRTT),
            "roundrobin" => Ok(RoundRobin),
            "round-robin" => Ok(RoundRobin),
            "preferpath" => Ok(PreferPath),
            "prefer-path" => Ok(PreferPath),
            "proxy" => Ok(Proxy),
            "ecf" => Ok(ECF),
            _ => Err(crate::Error::MultipathScheduler),
        }
    }
}

impl std::fmt::Display for FrameSchedulerAlgo {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        use FrameSchedulerAlgo::*;
        match self {
            MinRTT => write!(f, "MinRTT"),
            RoundRobin => write!(f, "RoundRobin"),
            PreferPath => write!(f, "PreferPath"),
            Proxy => write!(f, "Proxy"),
            ECF => write!(f, "ECF"),
        }
    }
}

/// The scheduler function in use
pub enum SchedulerFn {
    /// A packet scheduler
    Packet(
        fn(
            conn: &mut Connection,
        ) -> Option<(SocketAddr, SocketAddr, SendInstructions)>,
    ),
    /// A frame scheduler
    Frame(fn(conn: &mut Connection, now: time::Instant) -> Result<()>),
}

impl From<SchedulerAlgo> for &'static SchedulerFn {
    fn from(algo: SchedulerAlgo) -> Self {
        match algo {
            SchedulerAlgo::PacketScheduler(algo) => algo.into(),
            SchedulerAlgo::FrameScheduler(algo) => algo.into(),
        }
    }
}

impl From<PacketSchedulerAlgo> for &'static SchedulerFn {
    fn from(algo: PacketSchedulerAlgo) -> Self {
        match algo {
            PacketSchedulerAlgo::MinRTT => &minrtt::PACKET,
            PacketSchedulerAlgo::RoundRobin => &roundrobin::PACKET,
        }
    }
}

impl From<FrameSchedulerAlgo> for &'static SchedulerFn {
    fn from(algo: FrameSchedulerAlgo) -> Self {
        match algo {
            FrameSchedulerAlgo::MinRTT => &minrtt::FRAME,
            FrameSchedulerAlgo::RoundRobin => &roundrobin::FRAME,
            FrameSchedulerAlgo::PreferPath => &preferpath::FRAME,
            FrameSchedulerAlgo::Proxy => &proxy::FRAME,
            FrameSchedulerAlgo::ECF => &ecf::FRAME,
        }
    }
}

/// Select usage of a packet or a frame multipath scheduler.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum SchedulerAlgo {
    /// Use a packet multipath scheduler
    PacketScheduler(PacketSchedulerAlgo),
    /// Use a frame multipath scheduler
    FrameScheduler(FrameSchedulerAlgo),
}

impl Default for SchedulerAlgo {
    fn default() -> Self {
        SchedulerAlgo::PacketScheduler(PacketSchedulerAlgo::MinRTT)
    }
}

/// The multipath scheduler
pub struct Scheduler {
    algo: SchedulerAlgo,

    pub(crate) sched_fn: &'static SchedulerFn,

    rr_state: roundrobin::State,

    pp_state: preferpath::State,

    proxy_state: proxy::State,

    ecf_state: ecf::State,
}

impl Scheduler {
    /// New multipath scheduler with algorithm
    pub fn new_with_algo(algo: SchedulerAlgo) -> Scheduler {
        Scheduler {
            algo,
            sched_fn: algo.into(),
            rr_state: roundrobin::State::default(),
            pp_state: preferpath::State::default(),
            proxy_state: proxy::State::default(),
            ecf_state: ecf::State::default(),
        }
    }

    /// A packet multipath scheduler algorithm is in use
    pub fn is_packet_algo(&self) -> bool {
        if let SchedulerFn::Packet(_) = self.sched_fn {
            true
        } else {
            false
        }
    }

    /// A frame multipath scheduler algorithm is in use
    pub fn is_frame_algo(&self) -> bool {
        if let SchedulerFn::Frame(_) = self.sched_fn {
            true
        } else {
            false
        }
    }

    /// Set the preferred path by pid if the PreferPath scheduler is in use.
    pub fn set_preferred_path(&mut self, pid: usize) -> crate::Result<()> {
        let pp_used = match self.algo {
            SchedulerAlgo::FrameScheduler(algo) => match algo {
                FrameSchedulerAlgo::PreferPath => true,
                _ => false,
            },
            _ => false,
        };
        if !pp_used {
            return Err(Error::MultipathScheduler);
        }
        trace!("Preferring path {pid}");
        self.pp_state.prefer_pid = pid;
        Ok(())
    }
}


// mod bestpath;
// mod blest;
// mod dgram;
mod minrtt;
// mod redundant;
mod preferpath;
mod roundrobin;
mod proxy;
mod ecf;

#[cfg(test)]
mod tests {}
