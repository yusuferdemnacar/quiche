//! # Multipath Schedulers
//!
use itertools::Itertools;

use crate::frame;
use crate::frame::Frame;
use crate::packet;
use crate::packet::Epoch;
use crate::path::Path;
use crate::rand;
use crate::stream::Stream;
use crate::Connection;
use crate::Error;
use crate::Result;
use crate::SendInfo;
use crate::SendInstructions;
use crate::Type;

use std::cmp;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

/// Selects the path of the next packet
pub trait PacketScheduler: Debug + Send + Sync {
    /// Use the scheduler to get the next path
    fn get_best_path(
        &mut self, conn: &mut Connection,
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

/// 3 = max paths
pub type SchedulingDecisions = [u64; 3];

/// Schedule frames on all paths upfront.
pub trait FrameScheduler: Debug {
    /// Derive the scheduling decision.
    fn schedule(&mut self, state: &mut MPConnState) -> Result<()>;
}

/// A scheduler called once per-packet but up-front within the frame scheduling approach.
pub trait SimulatedPacketScheduler: Debug {
    /// Derive the scheduling decision.
    fn next_path(
        &mut self, state: &mut MPConnState, epoch: usize,
    ) -> Result<(usize, DataToken)>;
}

/// Available multipath packet schedulers.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum PacketSchedulerAlgo {
    /// MinRTT Packet Scheduler
    MinRTT,
    /// RoundRobin Packet Scheduler
    RoundRobin,
}

impl std::str::FromStr for PacketSchedulerAlgo {
    type Err = crate::Error;
    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        use PacketSchedulerAlgo::*;
        match name.to_lowercase().as_str() {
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
    MinRTT,
    /// RoundRobin frame scheduler
    RoundRobin,
    // /// PreferPath frame scheduler
    // PreferPath,
    // /// Multipath proxy frame scheduler
    // Proxy,
    /// The Redundant scheduler duplicates streams across all paths
    Redundant,
    /// The Earliest-Completion First scheduler
    ECF,
    /// The Stream-Aware ECF frame scheduler
    SAECF,
    /// Reinjects a selected stream early.
    ReinjectStream(u64),
    /// Redundantly sends frames of a selected stream.
    RedundantStream(u64),
}

impl std::str::FromStr for FrameSchedulerAlgo {
    type Err = crate::Error;
    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        use FrameSchedulerAlgo::*;
        match name.to_lowercase().as_str() {
            "minrtt" => Ok(MinRTT),
            "min-rtt" => Ok(MinRTT),
            "roundrobin" => Ok(RoundRobin),
            "round-robin" => Ok(RoundRobin),
            // "preferpath" => Ok(PreferPath),
            // "prefer-path" => Ok(PreferPath),
            // "proxy" => Ok(Proxy),
            "redundant" => Ok(Redundant),
            "ecf" => Ok(ECF),
            "saecf" => Ok(SAECF),
            "sa-ecf" => Ok(SAECF),
            s if s.starts_with("reinjectstream-") => {
                let (_, post) = s.split_at("reinjectstream-".len());
                let sid = u64::from_str(post)
                    .map_err(|_| crate::Error::MultipathScheduler)?;
                Ok(ReinjectStream(sid))
            },
            s if s.starts_with("redundantstream-") => {
                let (_, post) = s.split_at("redundantstream-".len());
                let sid = u64::from_str(post)
                    .map_err(|_| crate::Error::MultipathScheduler)?;
                Ok(RedundantStream(sid))
            },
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
            // PreferPath => write!(f, "PreferPath"),
            // Proxy => write!(f, "Proxy"),
            Redundant => write!(f, "Redundant"),
            ECF => write!(f, "ECF"),
            SAECF => write!(f, "SA-ECF"),
            ReinjectStream(sid) => write!(f, "ReinjectStream-{sid}"),
            RedundantStream(sid) => write!(f, "RedundantStream-{sid}"),
        }
    }
}

/// Available multipath frame schedulers.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum SimulatedPacketSchedulerAlgo {
    /// MinRTT frame scheduler
    MinRTT,
    /// RoundRobin frame scheduler
    RoundRobin,
    /// SA-ECF
    SAECF,
}

impl std::str::FromStr for SimulatedPacketSchedulerAlgo {
    type Err = crate::Error;
    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        use SimulatedPacketSchedulerAlgo::*;
        match name.to_lowercase().as_str() {
            "minrtt" => Ok(MinRTT),
            "min-rtt" => Ok(MinRTT),
            "roundrobin" => Ok(RoundRobin),
            "round-robin" => Ok(RoundRobin),
            "saecf" => Ok(SAECF),
            "sa-ecf" => Ok(SAECF),
            _ => Err(crate::Error::MultipathScheduler),
        }
    }
}

impl std::fmt::Display for SimulatedPacketSchedulerAlgo {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        use SimulatedPacketSchedulerAlgo::*;
        match self {
            MinRTT => write!(f, "MinRTT"),
            RoundRobin => write!(f, "RoundRobin"),
            SAECF => write!(f, "SA-ECF"),
        }
    }
}

/// Wraps a packet or frame scheduler.
#[derive(Debug)]
pub enum SchedulerImpl {
    /// A packet scheduler.
    Packet(Box<dyn PacketScheduler>),
    /// A frame scheduler.
    Frame(Box<dyn FrameScheduler>),
    /// A simulated packet scheduler (using frame scheduler framework)
    SimPacket(Box<dyn SimulatedPacketScheduler>),
}

impl SchedulerImpl {
    /// A packet multipath scheduler algorithm is in use
    pub fn is_packet_algo(&self) -> bool {
        matches!(self, Self::Packet(_))
    }

    /// A frame multipath scheduler algorithm is in use
    pub fn is_frame_algo(&self) -> bool {
        matches!(self, Self::Frame(_))
    }

    ///
    pub fn is_sim_packet_algo(&self) -> bool {
        matches!(self, Self::SimPacket(_))
    }
}

/// Select usage of a packet or a frame multipath scheduler.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum SchedulerAlgo {
    /// Use a packet multipath scheduler
    PacketScheduler(PacketSchedulerAlgo),
    /// Use a frame multipath scheduler
    FrameScheduler(FrameSchedulerAlgo),
    ///
    SimulatedPacketScheduler(SimulatedPacketSchedulerAlgo),
}

impl Default for SchedulerAlgo {
    fn default() -> Self {
        SchedulerAlgo::PacketScheduler(PacketSchedulerAlgo::MinRTT)
    }
}

impl From<SchedulerAlgo> for SchedulerImpl {
    fn from(algo: SchedulerAlgo) -> Self {
        match algo {
            SchedulerAlgo::PacketScheduler(algo) => algo.into(),
            SchedulerAlgo::FrameScheduler(algo) => algo.into(),
            SchedulerAlgo::SimulatedPacketScheduler(algo) => algo.into(),
        }
    }
}

impl From<PacketSchedulerAlgo> for SchedulerImpl {
    fn from(algo: PacketSchedulerAlgo) -> Self {
        match algo {
            PacketSchedulerAlgo::MinRTT => {
                SchedulerImpl::Packet(Box::new(minrtt::MinRTT::default()))
            },
            PacketSchedulerAlgo::RoundRobin => {
                SchedulerImpl::Packet(Box::new(roundrobin::RoundRobin::default()))
            },
        }
    }
}

impl From<FrameSchedulerAlgo> for SchedulerImpl {
    fn from(algo: FrameSchedulerAlgo) -> Self {
        match algo {
            FrameSchedulerAlgo::MinRTT => {
                SchedulerImpl::Frame(Box::new(minrtt::MinRTT::default()))
            },
            FrameSchedulerAlgo::RoundRobin => {
                SchedulerImpl::Frame(Box::new(roundrobin::RoundRobin::default()))
            },
            // FrameSchedulerAlgo::PreferPath => {
            //     SchedulerImpl::Frame(Box::new(preferpath::PreferPath::default()))
            // },
            // FrameSchedulerAlgo::Proxy => {
            //     SchedulerImpl::Frame(Box::new(proxy::Proxy::default()))
            // },
            FrameSchedulerAlgo::Redundant => {
                SchedulerImpl::Frame(Box::new(redundant::Redundant::default()))
            },
            FrameSchedulerAlgo::ECF => {
                SchedulerImpl::Frame(Box::new(ecf::ECF::default()))
            },
            FrameSchedulerAlgo::SAECF => {
                SchedulerImpl::Frame(Box::new(saecf::SAECF::default()))
            },
            FrameSchedulerAlgo::ReinjectStream(sid) => SchedulerImpl::Frame(
                Box::new(reinjectstream::ReinjectStream::new(sid)),
            ),
            FrameSchedulerAlgo::RedundantStream(sid) => SchedulerImpl::Frame(
                Box::new(redundantstream::RedundantStream::new(sid)),
            ),
        }
    }
}

impl From<SimulatedPacketSchedulerAlgo> for SchedulerImpl {
    fn from(algo: SimulatedPacketSchedulerAlgo) -> Self {
        match algo {
            SimulatedPacketSchedulerAlgo::MinRTT => {
                SchedulerImpl::SimPacket(Box::new(minrtt::MinRTT::default()))
            },
            SimulatedPacketSchedulerAlgo::RoundRobin => SchedulerImpl::SimPacket(
                Box::new(roundrobin::RoundRobin::default()),
            ),
            SimulatedPacketSchedulerAlgo::SAECF => {
                SchedulerImpl::SimPacket(Box::new(saecf::SAECF::default()))
            },
        }
    }
}

// mod bestpath;
// mod blest;
// mod dgram;
mod ecf;
mod fixedpath;
mod minrtt;
mod redundant;
mod saecf;
// mod preferpath;
mod redundantstream;
mod reinjectstream;
// mod proxy;
mod roundrobin;

// --- Packet scheduler definitions ---

/// Legacy. Get a path that requires probing
fn get_probing_path(conn: &Connection) -> Option<(usize, &Path)> {
    if conn.is_established() {
        conn
            .paths
            .iter()
            // .filter(|(_, p)| from.is_none() || Some(p.local_addr()) == from)
            // .filter(|(_, p)| to.is_none() || Some(p.peer_addr()) == to)
            .filter(|(_, p)| p.active_dcid_seq.is_some())
            .find(|(_, p)| p.probing_required())
        // .map(|(pid, p)| (pid, p.local_addr(), p.peer_addr()));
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
            .find(|(_, p)| {
                conn.pkt_num_spaces
                    .spaces
                    .get(Epoch::Application, p.active_scid_seq.unwrap())
                    .map(|pns| {
                        pns.recv_pkt_need_ack.len() > 0 && pns.ack_elicited
                    })
                    .unwrap_or(false)
            })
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
                .map(|s: Instant| {
                    timeout.saturating_sub(s.elapsed()) == Duration::ZERO
                })
                .unwrap_or(false)
        })
        .map(|(pid, _)| pid)
        .next();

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

fn resolve_pid(
    conn: &Connection, path_id: Option<usize>,
) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
    let path_id = path_id?;
    let path = conn.paths.get(path_id).ok()?;
    Some((path.local_addr(), path.peer_addr(), SendInstructions::all()))
}

// --- Frame scheduler definitions ---

///
pub fn process_lost_frames(conn: &mut Connection, epoch: Epoch) {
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

fn get_path_specific_control_frames(
    conn: &mut Connection, pid: usize, pkt_type: packet::Type,
    frames: &mut VecDeque<frame::Frame>,
) -> Result<()> {
    let path = conn.paths.get_mut(pid).expect(
        "failed to get mutable best path after deriving scheduling decision",
    );
    if pkt_type == packet::Type::Short {
        if let Some(challenge) = path.pop_received_challenge() {
            //TODO: change to peek/iter_received_challenge and pop them in push paket macro
            let frame = frame::Frame::PathResponse { data: challenge };
            frames.push_back(frame);
        }

        if path.validation_requested() {
            let data = rand::rand_u64().to_be_bytes();
            let frame = frame::Frame::PathChallenge { data };
            frames.push_back(frame);
        }
    }

    Ok(())
}

/// Conn needs to be mut since the flow control autotuning takes place here.
fn get_common_control_frames(
    conn: &mut Connection, pid: usize, pkt_type: packet::Type, epoch: Epoch,
    frames: &mut VecDeque<frame::Frame>,
) -> Result<()> {
    //TODO: find out why there are no frames returned!
    //let epoch = match pkt_type.to_epoch().ok() {
    //    Some(v) => v,
    //    None => return None,
    //};

    //println!("Trying to generate CFs for packet type: {:?} with epoch: {:?}", pkt_type, epoch);
    let multiple_packet_number_spaces = conn.use_path_pkt_num_space(epoch);
    let n_paths = conn.paths.len();
    let is_closing = conn.local_error().is_some();
    let path = conn.paths.get(pid).unwrap();

    let path_active = path.active();
    let path_active_scid_seq = path.active_scid_seq;
    let path_rtt = path.recovery.rtt();
    let dcid_seq = path.active_dcid_seq.ok_or(Error::OutOfIdentifiers)?;
    let space_id = if multiple_packet_number_spaces {
        dcid_seq
    } else {
        packet::INITIAL_PACKET_NUMBER_SPACE_ID
    };

    // TODO: do I need or_create?
    let pkt_space = conn
            .pkt_num_spaces
            .spaces
            // .get_mut_or_create(epoch, space_id);
            .get(epoch, space_id).unwrap();

    if !multiple_packet_number_spaces
        && pkt_space.ack_elicited
        && pkt_space.recv_pkt_need_ack.len() > 0
        && path_active
    {
        let ack_delay = pkt_space.largest_rx_pkt_time.elapsed();
        let ack_delay = ack_delay.as_micros() as u64
            / 2_u64.pow(conn.local_transport_params.ack_delay_exponent as u32);

        let frame = frame::Frame::ACK {
            ack_delay,
            ranges: pkt_space.recv_pkt_need_ack.clone(),
            ecn_counts: None,
        };

        frames.push_back(frame);
    }

    if multiple_packet_number_spaces && path_active {
        if let Some(active_scid_seq) = path_active_scid_seq {
            let pns = conn.pkt_num_spaces.spaces.get(epoch, active_scid_seq)?;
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

                if pns.ack_elicited {
                    frames.push_back(frame);
                }
            }
        }
    }

    if pkt_type == packet::Type::Short && !is_closing {
        if let Some(seq_num) = conn.ids.next_advertise_new_scid_seq() {
            let frame = conn.ids.get_new_connection_id_frame_for(seq_num)?;
            frames.push_back(frame);
        }

        if path_active {
            if conn.handshake_completed
                && !conn.handshake_done_sent
                && conn.is_server
            {
                let frame = frame::Frame::HandshakeDone;
                frames.push_back(frame);
            }

            if conn.streams.should_update_max_streams_bidi() {
                let frame = frame::Frame::MaxStreamsBidi {
                    max: conn.streams.max_streams_bidi_next(),
                };
                frames.push_back(frame);
            }

            if conn.streams.should_update_max_streams_uni() {
                let frame = frame::Frame::MaxStreamsUni {
                    max: conn.streams.max_streams_uni_next(),
                };
                frames.push_back(frame);
            }

            if let Some(limit) = conn.blocked_limit {
                let frame = frame::Frame::DataBlocked { limit };
                frames.push_back(frame);
            }

            //MAX_STREAM_DATA
            for sid in conn.streams.almost_full() {
                // TODO: move side-effect to get_packet_for_path
                let stream = match conn.streams.get_mut(sid) {
                    Some(v) => v,
                    None => {
                        // The stream doesn't exist anymore, so remove it from
                        // the almost full set.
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

                frames.push_back(frame);
            }

            //MAX_DATA
            if conn.almost_full
                && conn.flow_control.max_data()
                    < conn.flow_control.max_data_next()
            {
                // TODO: Compute the new window in get_packet_for_path and overwrite max in MaxData frame?
                conn.flow_control.autotune_window(Instant::now(), path_rtt);

                let frame = frame::Frame::MaxData {
                    max: conn.flow_control.max_data_next(),
                };
                frames.push_back(frame);
            }
            //STOP_SENDING
            for (stream_id, error_code) in conn.streams.stopped() {
                let frame = frame::Frame::StopSending {
                    stream_id: *stream_id,
                    error_code: *error_code,
                };
                frames.push_back(frame);
            }

            //RESET_STREAM
            for (stream_id, (error_code, final_size)) in conn.streams.reset() {
                let frame = frame::Frame::ResetStream {
                    stream_id: *stream_id,
                    error_code: *error_code,
                    final_size: *final_size,
                };
                frames.push_back(frame);
            }

            //STREAM_DATA_BLOCKED
            for (stream_id, limit) in conn.streams.blocked() {
                let frame = frame::Frame::StreamDataBlocked {
                    stream_id: *stream_id,
                    limit: *limit,
                };
                frames.push_back(frame);
            }

            //RETIRE_CONNECTION
            while let Some(seq_num) = conn.ids.next_retire_dcid_seq() {
                if seq_num == dcid_seq {
                    continue;
                }
                let frame = frame::Frame::RetireConnectionId { seq_num };
                frames.push_back(frame);
            }

            //PATH_ABANDON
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
                let (error_code, reason) =
                    match abandoned_path.closing_error_code_and_reason().ok() {
                        Some(v) => v,
                        None => continue,
                    };

                let frame = frame::Frame::PathAbandon {
                    dcid_seq_num,
                    error_code,
                    reason,
                };

                frames.push_back(frame);
            }

            //PATH_STATUS
            while let Some((path_id, seq_num, status)) = conn.paths.path_status()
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

                frames.push_back(frame);
            }
        }
    }

    if path_active || n_paths == 1 {
        if let Some(conn_err) = conn.local_error().as_ref() {
            if conn_err.is_app {
                if pkt_type == packet::Type::Short {
                    let frame = frame::Frame::ApplicationClose {
                        error_code: conn_err.error_code,
                        reason: conn_err.reason.clone(),
                    };

                    frames.push_back(frame);
                } else {
                    let frame = frame::Frame::ConnectionClose {
                        error_code: conn_err.error_code,
                        frame_type: 0,
                        reason: conn_err.reason.clone(),
                    };

                    frames.push_back(frame);
                }
            }
        }
    }

    Ok(())
}

/// used for scheduling stream data
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataToken {
    ///
    Stream {
        /// The stream to send.
        sid: Option<u64>,

        /// If None, a single packet is filled as much data as possible from the streams.
        /// If Some(len), `len` bytes are sent at most, potentially split over multiple consecutive packets.
        len: Option<usize>,

        /// If None, the lowest unsent offset will be picked.
        off: Option<u64>,

        /// Determines send order across paths. The path that has the token with the lowest send_epoch
        /// queued next are processed first. The order among paths with the same next send_epoch is undefined.
        epoch: usize,
    },

    ///
    Dgram {
        ///
        id: Option<u64>,

        /// Determines send order across paths. The path that has the token with the lowest send_epoch
        /// queued next are processed first. The order among paths with the same next send_epoch is undefined.
        epoch: usize,
    },
}

impl std::fmt::Display for DataToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataToken::Stream {
                sid,
                len,
                off,
                epoch,
            } => {
                write!(f, "S")?;
                match sid {
                    Some(sid) => write!(f, "{sid}"),
                    None => write!(f, "n"),
                }?;
                if let Some(off) = off {
                    write!(f, "-{off}")?;
                }
                if let Some(len) = len {
                    write!(f, "+{len}")?;
                }
                if off.is_some() || len.is_some() {
                    write!(f, "B")?;
                }
                write!(f, "#{epoch}")?;
            },
            DataToken::Dgram { id, epoch } => write!(f, "D{id:?}#{epoch}")?,
        };
        Ok(())
    }
}

impl DataToken {
    pub fn epoch(&self) -> usize {
        match self {
            DataToken::Stream { epoch, .. } => *epoch,
            DataToken::Dgram { epoch, .. } => *epoch,
        }
    }

    pub fn set_epoch(&mut self, epoch: usize) {
        *self = match self {
            DataToken::Stream {
                sid,
                len,
                off,
                epoch: _epoch,
            } => DataToken::Stream {
                sid: *sid,
                len: *len,
                off: *off,
                epoch,
            },
            DataToken::Dgram { id, epoch: _epoch } => {
                DataToken::Dgram { id: *id, epoch }
            },
        }
    }
}

///
#[derive(Default)]
pub struct MPConnState<'a> {
    /// Map containing all active (validated and post-handshake) paths.
    pub paths: BTreeMap<usize, MPPath<'a>>,

    /// Map contains all opened but unifinished streams (non-fin or with unacked data).
    pub streams: BTreeMap<u64, MPStream<'a>>,

    /// The size in bytes of the common control frames that are going to be sent this round.
    // common_control_frame_size: usize,
    pub common_control_frames: VecDeque<Frame>,
    // ACKS / MP_ACKS are also control frames. A scheduler might want to ack on the path where the packets
    // have bee received.

    // conn: &'a mut Connection,
    // Wrapping in option to ease tests
    conn: Option<Rc<&'a mut Connection>>,
}

impl std::fmt::Display for MPConnState<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ConnState")?;
        for (_, p) in self.paths.iter() {
            write!(f, " {}", p)?;
        }
        for (_, s) in self.streams.iter() {
            write!(f, " {}", s)?;
        }
        write!(f, " cf={:?}", self.common_control_frames)
    }
}

impl<'a> MPConnState<'a> {
    /// Assemble the current state object. &mut conn needed for control frame construction
    pub fn new(conn: &'a mut super::Connection) -> MPConnState<'a> {
        let mut paths: BTreeMap<_, _> = conn
            .paths
            .iter()
            .filter(|(pid, _)| {
                let ty = conn.write_pkt_type(*pid);
                matches!(ty, Ok(Type::Short)) || matches!(ty, Err(Error::Done))
            })
            // .filter(|(_, p)| p.active())
            .filter_map(|(pid, path)| {
                let dcid_seq = path.active_dcid_seq?;
                let dcid_len = conn.ids.get_dcid(dcid_seq).ok()?.cid.len();

                let next_pn = conn
                    .pkt_num_spaces
                    .spaces
                    .get(Epoch::Application, dcid_seq)
                    .ok()?
                    .next_pkt_num;

                Some((pid, MPPath::new(pid, path, dcid_len, next_pn)))
            })
            .collect();

        let mut cf = VecDeque::new();
        for (pid, path) in paths.iter_mut() {
            get_common_control_frames(
                conn,
                *pid,
                packet::Type::Short,
                Epoch::Application,
                &mut cf,
            )
            .unwrap();
            get_path_specific_control_frames(
                conn,
                *pid,
                packet::Type::Short,
                &mut path.control_queue,
            )
            .unwrap();
            // How do we deal with the packet header overhead?
            // Do we already subtract that here and keep track of how much space remains in the packet?
            let wire_len: usize = path
                .control_queue
                .iter()
                .map(|frame| frame.wire_len())
                .sum();
            path.cwnd_av = path.cwnd_av.saturating_sub(wire_len);
        }

        let conn = Rc::new(conn);
        for (_, path) in paths.iter_mut() {
            path.conn = Some(conn.clone());
        }

        let streams: BTreeMap<_, _> = conn
            .streams
            .iter_streams()
            .map(|(sid, s)| (*sid, MPStream::new(*sid, s, conn.clone())))
            .collect();

        Self {
            paths,
            streams,
            common_control_frames: cf,
            conn: Some(conn),
        }
    }

    /// Iterate over all paths in a round-robin fashion.
    pub fn next_path_roundrobin(&self, prev_pid: usize) -> Option<usize> {
        match self.paths.range((prev_pid)..).next() {
            Some((k, _)) => Some(*k),
            None => self.paths.first_key_value().map(|(k, _)| *k),
        }
    }

    /// Get the stream with the highest priority.
    pub fn highest_prio_stream(&self) -> Option<u64> {
        self.streams
            .iter()
            .filter(|(_, s)| s.buffered > 0) // TODO: consider incremental
            .min_by_key(|(_, s)| s.urgency) // TODO: consider incremental
            .map(|(sid, _)| *sid)
    }

    /// Get the streams in priority order.
    pub fn stream_prio_iter(&self) -> impl Iterator<Item = &MPStream<'_>> {
        self.streams
            .iter()
            .sorted_by_key(|(_, s)| s.urgency)
            .map(|(_, s)| s)
    }

    pub fn adjust_state(&mut self, pid: usize, token: &DataToken) -> Result<()> {
        match token {
            DataToken::Stream { sid, len, .. } => {
                if sid.is_none() {
                    // The Stream token must specify the concrete stream_id
                    return Err(Error::InvalidState);
                }
                let sid = sid.unwrap();
                let stream = self.streams.get_mut(&sid).ok_or(Error::InvalidState)?;
                let path  = self.paths.get_mut(&pid).ok_or(Error::InvalidState)?;
                
                // let cwnd_prev = path.cwnd_av;
                // let buffered_prev = stream.buffered;

                // We set cwnd_av to two packets
                // if path.pto_count > 0 && path.data_queue.len() >= path.loss_probes {
                //     trace!("[Scheduler] Prevent queueing token due to PTO");
                //     return Err(Error::InvalidState);
                // }

                path.update_state_stream_token(stream, *len)?;
                // trace!("[Scheduler] Updated cwnd {cwnd_prev}->{}, buffered {buffered_prev}->{}, len={len:?}, max_dgram_size={}",
                //     path.cwnd_av, stream.buffered, path.max_datagram_size);
            },
            DataToken::Dgram { .. } => todo!("need to know max MTU size and assume that this is sent or read size of dgrams into MPConnState"),
        };

        Ok(())
    }

    /// Add a data token and simulate the cwnd and stream size changes.
    pub fn push_token_and_adjust_state(
        &mut self, pid: usize, token: DataToken,
    ) -> Result<()> {
        self.adjust_state(pid, &token)?;

        let path = self.paths.get_mut(&pid).ok_or(Error::InvalidState)?;
        path.data_queue.push_back(token);

        Ok(())
    }

    /// Checks if all control frames don't count as in-flight (and against the cwnd)
    /// if they are the only frames of the packet.
    pub fn control_frames_zero_size(&self) -> bool {
        self.common_control_frames
            .iter()
            .find(|frame| match frame {
                Frame::ACK { .. }
                | Frame::ACKMP { .. }
                | Frame::ConnectionClose { .. }
                | Frame::ApplicationClose { .. } => false,
                _ => true,
            })
            .is_none()
    }

    /// Persists the scheduling decisions to the QUIC state
    pub fn finalize(mut self) {
        // Drop all Rc conn references
        drop(self.streams);
        for (_, path) in self.paths.iter_mut() {
            path.conn = None;
        }

        let conn = Rc::<&'a mut Connection>::try_unwrap(self.conn.unwrap())
            .ok()
            .unwrap();
        for (_, path) in self.paths {
            path.finalize(conn);
        }
    }
}

///
#[derive(Clone)]
pub struct MPPath<'a> {
    id: usize,
    dcid_len: usize,
    next_pn: u64,
    max_datagram_size: usize,

    cwnd: usize,
    cwnd_av: usize,
    rtt: Duration,
    rttvar: Duration,
    pto_count: u32,
    loss_probes: usize,

    data_queue: VecDeque<DataToken>,
    control_queue: VecDeque<Frame>,
    // send_control_frames: bool,
    // path_specific_control_frame_size: usize,
    conn: Option<Rc<&'a mut Connection>>,
}

impl std::fmt::Display for MPPath<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "P[{}]{{ cwnd {}/{} rtt_ms={} pto={}-{}",
            self.id,
            self.cwnd_av,
            self.cwnd,
            self.rtt.as_millis(),
            self.pto_count,
            self.loss_probes,
        )?;
        write!(f, " [")?;
        for token in &self.data_queue {
            write!(f, " {token}")?;
        }
        write!(f, " ] [")?;
        for token in &self.control_queue {
            write!(f, " {token:?}")?;
        }
        write!(f, " ] }}")
    }
}

/// Used in tests.
impl Default for MPPath<'_> {
    fn default() -> Self {
        Self {
            id: 0,
            dcid_len: 20,
            next_pn: 0,
            max_datagram_size: 1500,
            cwnd: 0,
            cwnd_av: 0,
            rtt: Duration::ZERO,
            rttvar: Duration::ZERO,
            pto_count: 0,
            loss_probes: 0,
            data_queue: Default::default(),
            control_queue: Default::default(),
            conn: None,
        }
    }
}

impl<'a> MPPath<'a> {
    fn new(id: usize, path: &Path, dcid_len: usize, next_pn: u64) -> Self {
        let max_datagram_size = path.recovery.max_datagram_size();
        let loss_probes = path.recovery.loss_probes[Epoch::Application];
        let cwnd_av = if loss_probes > 0 {
            // Not accurate but tries to emulate space for two packets
            2 * max_datagram_size - 50
        } else {
            path.recovery.cwnd_available()
        };
        Self {
            id,
            dcid_len,
            next_pn,
            max_datagram_size,
            cwnd: path.recovery.cwnd(),
            cwnd_av,
            rtt: path.recovery.rtt(),
            rttvar: path.recovery.rttvar(),
            pto_count: path.recovery.pto_count,
            loss_probes,
            data_queue: Default::default(),
            control_queue: Default::default(),
            // send_control_frames: false,
            // path_specific_control_frame_size: 0,
            conn: None,
        }
    }

    fn inflight(&self) -> impl Iterator<Item = MPInflightFrame> + '_ {
        let sent = &self
            .conn
            .as_ref()
            .unwrap()
            .paths
            .get(self.id)
            .unwrap()
            .recovery
            .sent[Epoch::Application];
        sent.iter()
            .filter(|s| s.time_acked.is_none()) // Doesn't happen in practice anyway
            .flat_map(|s| {
                s.frames.iter().map(move |f| MPInflightFrame { frame: f.clone(), time_sent: s.time_sent })
            })
    }

    fn inflight_rev(&self) -> impl Iterator<Item = MPInflightFrame> + '_ {
        let sent = &self
            .conn
            .as_ref()
            .unwrap()
            .paths
            .get(self.id)
            .unwrap()
            .recovery
            .sent[Epoch::Application];
        sent.iter()
            .rev()
            .filter(|s| s.time_acked.is_none()) // Doesn't happen in practice anyway
            .flat_map(|s| {
                s.frames.iter().map(move |f| MPInflightFrame { frame: f.clone(), time_sent: s.time_sent })
            })
    }

    fn finalize(self, conn: &mut Connection) {
        let p = conn.paths.get_mut(self.id).unwrap();
        p.stream_sched_buf = Some(self.data_queue);
        p.frame_sched_buf = Some(self.control_queue);
    }

    /// TODO: take stream flow control limit into account
    fn update_state_stream_token(
        &mut self, stream: &mut MPStream, len: Option<usize>,
    ) -> Result<()> {
        let mut left = std::cmp::min(
            len.unwrap_or(stream.buffered as usize),
            stream.buffered as usize,
        );

        while left > 0 && self.cwnd_av > 0 {
            let overhead = self.stream_overhead(&stream);

            self.next_pn += 1;

            // We assume that the packet is completely filled by the stream frame
            let datagram_size = if left > self.max_datagram_size - overhead {
                self.max_datagram_size
            } else {
                left + overhead
            };
            self.cwnd_av = self.cwnd_av.saturating_sub(datagram_size);

            let stream_payload_len =
                std::cmp::min(self.max_datagram_size - overhead, left);
            left = left.saturating_sub(stream_payload_len);

            stream.buffered =
                stream.buffered.saturating_sub(stream_payload_len as u64);
            stream.lowest_offset += stream_payload_len as u64; // Only an approximation: the lowest offset could be because of a retransmission

            if len.is_none() {
                // Only a single packet will be generated
                break;
            }
        }

        Ok(())
    }

    fn stream_overhead(&self, stream: &MPStream) -> usize {
        let pn_len = octets::varint_len(self.next_pn);
        let quic_hdr_len: usize = 1 + // header type
            self.dcid_len +
            pn_len;

        // Potential source of error
        let frame_hdr_len = 1 + // frame type
            octets::varint_len(stream.id) + // stream_id
            octets::varint_len(stream.lowest_offset) + // offset
            2; // length, always encode as 2-byte varint

        let aead_len = 16;

        quic_hdr_len + frame_hdr_len + aead_len
    }
}

struct MPInflightFrame {
    frame: frame::Frame,
    time_sent: Instant,
}

///
#[derive(Clone)]
pub struct MPStream<'a> {
    id: u64,
    buffered: u64,
    lowest_offset: u64,
    urgency: u8,
    #[allow(dead_code)]
    incremental: bool,

    // Using Option to ease testing
    conn: Option<Rc<&'a mut Connection>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
///
pub struct MPStreamRange {
    off: u64,
    len: usize,
}

impl std::fmt::Display for MPStream<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S[{}]{{ {}B }}", self.id, self.buffered)
    }
}

impl Default for MPStream<'_> {
    fn default() -> Self {
        Self {
            id: 0,
            buffered: 0,
            lowest_offset: 0,
            urgency: 127,
            incremental: true,
            conn: None,
        }
    }
}

impl<'a> MPStream<'a> {
    fn new(
        id: u64, stream: &Stream, conn: Rc<&'a mut Connection>,
    ) -> MPStream<'a> {
        Self {
            id,
            buffered: stream.send.len(),
            lowest_offset: stream.send.off_front(),
            urgency: stream.urgency,
            incremental: stream.incremental,
            conn: Some(conn),
        }
    }

    /// Return all byte ranges that need to be transmitted (includes retransmissions and new data)
    pub fn ranges(&self) -> impl Iterator<Item = MPStreamRange> + '_ {
        self.conn
            .as_ref()
            .unwrap()
            .streams
            .get(self.id)
            .unwrap()
            .send
            .data
            .iter()
            .filter(|b| !b.is_empty())
            .map(|b| MPStreamRange {
                off: b.off(),
                len: b.len(),
            })
    }

    pub fn range_set(&self) -> RangeSet {
        let bufs = self
            .conn
            .as_ref()
            .unwrap()
            .streams
            .get(self.id)
            .unwrap()
            .send
            .data
            .iter()
            .filter(|b| !b.is_empty());
        let mut set = RangeSet::new();
        for buf in bufs {
            set.insert(buf.off(), buf.off() + buf.len() as u64);
        }
        set
    }

    pub fn acked(&self) -> RangeSet {
        let stream = self.conn.as_ref().unwrap().streams.get(self.id).unwrap();
        let mut set = RangeSet::new();
        for range in stream.send.acked_ranges().iter() {
            set.insert(range.start, range.end);
        }
        set
    }
}

/// An efficient set for tracking stream byte offsets using disjoint ranges.
/// Ranges are inclusive of `start` and exclusive of `end` [start, end).
#[derive(Debug, Clone, Default)]
pub struct RangeSet {
    ranges: Vec<(u64, u64)>,
}

impl RangeSet {
    /// New empty RangeSet.
    pub fn new() -> Self {
        Self { ranges: Vec::new() }
    }

    /// Inserts a new byte range [start, end).
    /// Merges with overlapping and directly adjacent ranges.
    pub fn insert(&mut self, mut start: u64, mut end: u64) {
        if start >= end {
            return; // Invalid or empty range
        }

        let mut i = 0;
        while i < self.ranges.len() {
            let (s, e) = self.ranges[i];

            // New range is completely before the current one (and not adjacent)
            if end < s {
                break;
            }

            // New range is completely after the current one (and not adjacent)
            if start > e {
                i += 1;
                continue;
            }

            // Overlapping or adjacent: expand the bounds to merge
            start = cmp::min(start, s);
            end = cmp::max(end, e);

            // Remove the subsumed range. We don't increment `i`
            // so we evaluate the next element at this same index.
            self.ranges.remove(i);
        }

        // Insert the newly merged range at the sorted position
        self.ranges.insert(i, (start, end));
    }

    /// Checks if the exact range [start, end) is completely contained.
    pub fn contains_range(&self, start: u64, end: u64) -> bool {
        if start >= end {
            return true;
        }

        // Linear search is optimal here due to cache locality and small N.
        // For large N, you would use binary search via `binary_search_by`.
        for &(s, e) in &self.ranges {
            if s <= start && e >= end {
                return true;
            }
            // Since ranges are sorted, if the current start is beyond our target,
            // we can exit early.
            if s > start {
                break;
            }
        }
        false
    }

    /// Returns the underlying discrete ranges.
    pub fn ranges(&self) -> &Vec<(u64, u64)> {
        &self.ranges
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_interval_set_new_is_empty() {
        let set = RangeSet::new();
        assert!(set.ranges.is_empty());
    }

    #[test]
    fn test_interval_set_insert_invalid_range() {
        let mut set = RangeSet::new();
        set.insert(10, 10);
        set.insert(20, 10);
        assert!(set.ranges.is_empty(), "Invalid ranges should be ignored");
    }

    #[test]
    fn test_interval_set_insert_disjoint_ranges() {
        let mut set = RangeSet::new();
        set.insert(0, 10);
        set.insert(20, 30);
        set.insert(40, 50);

        assert_eq!(set.ranges, vec![(0, 10), (20, 30), (40, 50)]);
    }

    #[test]
    fn test_interval_set_insert_out_of_order() {
        let mut set = RangeSet::new();
        set.insert(40, 50);
        set.insert(0, 10);
        set.insert(20, 30);

        // Should automatically keep them sorted
        assert_eq!(set.ranges, vec![(0, 10), (20, 30), (40, 50)]);
    }

    #[test]
    fn test_interval_set_merge_adjacent_right() {
        let mut set = RangeSet::new();
        set.insert(0, 10);
        set.insert(10, 20);
        assert_eq!(set.ranges, vec![(0, 20)]);
    }

    #[test]
    fn test_interval_set_merge_adjacent_left() {
        let mut set = RangeSet::new();
        set.insert(10, 20);
        set.insert(0, 10);
        assert_eq!(set.ranges, vec![(0, 20)]);
    }

    #[test]
    fn test_interval_set_merge_overlapping() {
        let mut set = RangeSet::new();
        set.insert(0, 15);
        set.insert(10, 20);
        assert_eq!(set.ranges, vec![(0, 20)]);
    }

    #[test]
    fn test_interval_set_merge_subsumed() {
        let mut set = RangeSet::new();
        set.insert(0, 30);
        set.insert(10, 20); // completely inside existing
        assert_eq!(set.ranges, vec![(0, 30)]);
    }

    #[test]
    fn test_interval_set_merge_subsuming() {
        let mut set = RangeSet::new();
        set.insert(10, 20);
        set.insert(0, 30); // completely covers existing
        assert_eq!(set.ranges, vec![(0, 30)]);
    }

    #[test]
    fn test_interval_set_merge_bridging_gap() {
        let mut set = RangeSet::new();
        set.insert(0, 10);
        set.insert(20, 30);

        // Bridge the gap exactly
        set.insert(10, 20);
        assert_eq!(set.ranges, vec![(0, 30)]);
    }

    #[test]
    fn test_interval_set_merge_bridging_multiple_gaps() {
        let mut set = RangeSet::new();
        set.insert(0, 10);
        set.insert(20, 30);
        set.insert(40, 50);

        // A massive range that swallows two gaps and overlaps three existing ranges
        set.insert(5, 45);
        assert_eq!(set.ranges, vec![(0, 50)]);
    }

    #[test]
    fn test_interval_set_contains_range_exact() {
        let mut set = RangeSet::new();
        set.insert(10, 50);
        assert!(set.contains_range(10, 50));
    }

    #[test]
    fn test_interval_set_contains_range_subset() {
        let mut set = RangeSet::new();
        set.insert(10, 50);
        assert!(set.contains_range(20, 40));
        assert!(set.contains_range(10, 40));
        assert!(set.contains_range(20, 50));
    }

    #[test]
    fn test_interval_set_contains_range_invalid_query() {
        let mut set = RangeSet::new();
        set.insert(10, 50);
        // By definition, an empty range check is trivially satisfied
        assert!(set.contains_range(20, 20));
        assert!(set.contains_range(30, 10));
    }

    #[test]
    fn test_interval_set_contains_range_not_contained() {
        let mut set = RangeSet::new();
        set.insert(10, 50);

        // Completely outside
        assert!(!set.contains_range(0, 9));
        assert!(!set.contains_range(51, 60));

        // Overlapping but extending outside
        assert!(!set.contains_range(0, 20));
        assert!(!set.contains_range(40, 60));

        // Covering entirely but extending outside
        assert!(!set.contains_range(0, 60));
    }

    #[test]
    fn test_interval_set_contains_range_with_gaps() {
        let mut set = RangeSet::new();
        set.insert(0, 10);
        set.insert(20, 30);

        // Query falls perfectly into the gap
        assert!(!set.contains_range(10, 20));

        // Query spans across a gap
        assert!(!set.contains_range(5, 25));
    }
}
