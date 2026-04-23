//! # Multipath Schedulers
//!
use itertools::Itertools;

use crate::frame;
use crate::frame::Frame;
use crate::packet;
use crate::packet::Epoch;
use crate::path::Path;
use crate::rand;
pub use connstate::{
    DataToken, DataTokenTree, MPConnState, MPInflightFrame,
    MPPath, MPStream, MPStreamRange, RangeSet,
};
use crate::stream::Stream;
use crate::Connection;
use crate::Error;
use crate::Result;
use crate::SendInfo;
use crate::SendInstructions;
use crate::Type;

use std::cell::Cell;
use std::cell::RefCell;
use std::cmp;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::convert::TryInto;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;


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
mod acksamepath;
mod cffast;
mod roundrobin;
mod connstate;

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
    /// Schedulet. Reinjects a selected stream early.
    ReinjectStream(u64),
    /// Schedlet. Redundantly sends frames of a selected stream.
    RedundantStream(u64),
    /// Schedlet. Sends control frames on the fastest path.
    CFFast,
    /// Schedlet. Sends ACKs on the corresponding path.
    ACKSamePath,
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
            "cffast" => Ok(CFFast),
            "acksamepath" => Ok(ACKSamePath),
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
            CFFast => write!(f, "CFFast"),
            ACKSamePath => write!(f, "ACKSamePath"),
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
            FrameSchedulerAlgo::CFFast => {
                SchedulerImpl::Frame(Box::new(cffast::CFFast::default()))
            },
            FrameSchedulerAlgo::ACKSamePath => SchedulerImpl::Frame(Box::new(
                acksamepath::ACKSamePath::default(),
            )),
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