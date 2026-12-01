//! # Multipath Schedulers
//!
use itertools::Itertools;

use super::datagrams::MPDatagrams;
use crate::frame;
use crate::frame::Frame;
use crate::packet;
use crate::packet::Epoch;
use crate::rand;
use crate::stream::Stream;
use crate::Connection;
use crate::Error;
use crate::Result;
use crate::Type;

use std::cell::Cell;
use std::cell::RefCell;
use std::cmp;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::convert::TryInto;
use std::fmt::Debug;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;


/// used for scheduling stream data
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataToken {
    /// Generates QUIC STREAM frames.
    Stream {
        /// The stream to send.
        stream_id: u64,

        /// If `None`, Data is emitted starting from the lowest unsent offset (including ranges
        /// queued for retransmission).
        /// If `Some(offset)` data is emitted starting from this offset. If the offset is already
        /// ACKed (not buffered), data from the lowest available offset is taken, restricted by `length`:
        /// If `Some(length)`, data is emitted until `offset` + `length`;
        /// if `None` a single packet is sent with data starting at the lowest offset greater `offset`.
        offset: Option<u64>,

        /// If `None`, a single packet is filled with as much data as possible from the stream. Note that
        /// this means that one can not accurately predict how many bytes from the stream will be sent
        /// (due to MTU differences across paths, additional control frames in the packet, flow control limits).
        /// If `Some(len)`, `len` bytes are sent at most, potentially split over multiple consecutive packets.
        /// The token is requeued at the end of the level group if less than `length` bytes were emitted.
        length: Option<u64>,
        // /// Determines send order across paths. The path that has the token with the lowest send_level
        // /// queued next are processed first. The order among paths with the same next send_level is undefined.
        // level: usize,
    },

    /// Generates QUIC DATAGRAM frames.
    Dgram {
        /// If `None`, datagrams are taken from the front of the send queue.
        /// If `Some(id)`, datagrams are taken in id order from `id` on, including sent ones whose copy is still cached, and datagrams no longer held are skipped.
        id: Option<u64>,

        /// If `None`, a single datagram is sent.
        /// If `Some(count)`, up to `count` datagrams are sent (with `id`, those below `id` + `count`), and the token is requeued until none remain.
        /// `Some(u64::MAX)` makes a standing token.
        count: Option<u64>,

        /// What to do with datagrams the peer has already acknowledged.
        /// Only matters with `Some(id)`, since the front of the send queue holds only datagrams not sent yet.
        acked: AckedDgrams,
    },
}

/// What a `DataToken::Dgram` does with datagrams the peer has already acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckedDgrams {
    /// Skips them, as a stream token skips acknowledged bytes.
    Skip,

    /// Sends them as well, while their copy is still cached.
    Send,
}

impl std::fmt::Display for DataToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataToken::Stream {
                stream_id,
                length,
                offset,
            } => {
                write!(f, "S{stream_id}")?;
                if let Some(offset) = offset {
                    write!(f, "@{offset}")?;
                }
                if let Some(length) = length {
                    if *length < 999999 {
                        write!(f, "+{length}")?;
                    } else {
                        write!(f, "+Hi")?;
                    }
                }
                if offset.is_some() || length.is_some() {
                    write!(f, "B")?;
                }
            },
            DataToken::Dgram { id, count, acked } => {
                write!(f, "D")?;
                if let Some(id) = id {
                    write!(f, "@{id}")?;
                }
                if let Some(count) = count {
                    if *count < 999999 {
                        write!(f, "+{count}")?;
                    } else {
                        write!(f, "+Hi")?;
                    }
                }
                // `*` marks a token that also sends acknowledged datagrams.
                if *acked == AckedDgrams::Send {
                    write!(f, "*")?;
                }
            },
        };
        Ok(())
    }
}

/// Snapshot of the multipath connection state used for scheduling decisions.
#[derive(Default)]
pub struct MPConnState<'a> {
    /// Map containing all active (validated and post-handshake) paths.
    pub paths: BTreeMap<usize, MPPath<'a>>,

    /// Map contains all opened but unifinished streams (non-fin or with unacked data).
    pub streams: BTreeMap<u64, Rc<MPStream<'a>>>,

    /// Control frames that the scheduler needs to assign to paths, e.g., ACK_MP.
    pub unassigned_control_frames: VecDeque<Frame>,

    /// Datagrams queued for sending.
    pub datagrams: MPDatagrams,

    // Wrapping in option to ease tests
    #[allow(clippy::redundant_allocation)]
    conn: Option<Rc<&'a mut Connection>>,

    /// MAX_DATA fetched from quiche (ground truth): the maximum sum of all stream offset.
    #[allow(dead_code)]
    max_data: u64,
    // Static. The number of bytes that can still be sent on streams until `max_data` is reached.
    #[allow(dead_code)]
    max_data_capacity: u64,
    // max_data_available: i64,
    // max_data_consumed: u64       // sum of highest offsets across all streams
    // max_data_pending: u64        // bytes claimed by tokens that would advance offsets
    // max_data_available: u64      // = max_data - max_data_consumed - max_data_pending
}

impl std::fmt::Display for MPConnState<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ConnState")?;
        for (_, p) in self.paths.iter() {
            write!(f, " {p}")?;
        }
        for (_, s) in self.streams.iter() {
            write!(f, " {s}")?;
        }
        write!(f, " cf={:?}", self.unassigned_control_frames)
    }
}

impl<'a> MPConnState<'a> {
    /// Assemble the current state object. &mut conn needed for control frame construction
    pub fn new(conn: &'a mut super::Connection) -> MPConnState<'a> {
        let mut pid_queues: HashMap<usize, (TokenQueue, VecDeque<Frame>)> =
            conn
            .paths
            .iter()
            .filter(|(pid, _)| {
                let ty = conn.write_pkt_type(*pid);
                matches!(ty, Ok(Type::Short)) || matches!(ty, Err(Error::Done))
            })
            // .filter(|(_, p)| p.active())
            .map(|(pid, _)| (pid, (TokenQueue::new(), VecDeque::new())) )
            .collect();

        let mut unassigned_control_frames = VecDeque::new();
        for (pid, (token_queue, control_queue)) in pid_queues.iter_mut() {
            *token_queue = conn.paths.get_mut(*pid).unwrap().token_queue.clone(); // TODO: revert to putting the token tree into an option?
            token_queue.reset_availability();
            get_common_control_frames(
                conn,
                *pid,
                packet::Type::Short,
                Epoch::Application,
                &mut unassigned_control_frames,
            )
            .ok();
            get_path_specific_control_frames(
                conn,
                *pid,
                packet::Type::Short,
                control_queue,
            )
            .unwrap();
        }

        let max_data = conn.flow_control.max_data();
        let max_data_capacity = max_data - conn.flow_control.consumed();

        let datagrams = MPDatagrams::new(&conn.dgram_send_queue);

        let conn = Rc::new(conn);

        let mut paths = BTreeMap::new();
        for (pid, (token_queue, control_queue)) in pid_queues {
            let path = MPPath::new(pid, conn.clone(), token_queue, control_queue);
            paths.insert(pid, path);
        }

        let streams: BTreeMap<_, _> = conn
            .streams
            .iter_streams()
            .map(|(sid, s)| (*sid, Rc::new(MPStream::new(*sid, s, conn.clone()))))
            .collect();

        Self {
            paths,
            streams,
            unassigned_control_frames,
            datagrams,
            conn: Some(conn),
            max_data,
            max_data_capacity,
        }
    }

    /// Get the stream with the highest priority.
    #[deprecated = "replace with use of stream_prio_iter"]
    pub fn highest_prio_stream(&self) -> Option<u64> {
        self.stream_prio_iter()
            .find(|s| s.buffered.get() > 0) // TODO: consider incremental
            .map(|s| s.id)
    }

    /// Returns all streams in priority order (highest priority first).
    pub fn stream_prio_iter(&self) -> impl Iterator<Item = Rc<MPStream<'_>>> {
        self.streams
            .iter()
            .sorted_by(|(_, a), (_, b)| a.cmp(b))
            .map(|(_, s)| s.clone())
    }

    /// Get streams with buffered data in priority order.
    pub fn stream_priority_groups(
        &self,
    ) -> HashMap<usize, Vec<Rc<MPStream<'a>>>> {
        self.streams
            .values()
            // .filter(|s| s.buffered.get() > 0)
            .map(|s| (s.prio_sum(), s.clone()))
            .into_group_map()
    }

    /// Push a data token to the back of the queue and simulate the cwnd, flow control, and stream size changes.
    /// Returns the estimated cwnd available after this token has been processed.
    pub fn push_back_token(
        &mut self, pid: usize, level: usize, token: DataToken,
    ) -> Result<isize> {
        let result = self.update_state_with_token(pid, &token);
        if result.is_ok() {
            let path = self.paths.get_mut(&pid).ok_or(Error::InvalidState)?;
            path.token_queue.push_back(level, token);
        }
        result
    }

    /// Push a data token to the front of the queue and simulate the cwnd, flow control, and stream size changes.
    pub fn push_front_token(
        &mut self, pid: usize, level: usize, token: DataToken,
    ) -> Result<isize> {
        let result = self.update_state_with_token(pid, &token);
        if result.is_ok() {
            let path = self.paths.get_mut(&pid).ok_or(Error::InvalidState)?;
            path.token_queue.push_front(level, token);
        }
        result
    }

    // TODO: flow control update
    fn update_state_with_token(
        &mut self, pid: usize, token: &DataToken,
    ) -> Result<isize> {
        let path = self.paths.get_mut(&pid).ok_or(Error::InvalidState)?;
        match token {
            DataToken::Stream {
                stream_id,
                length,
                offset,
                ..
            } => {
                let token_size = match length {
                    Some(b) => *b,
                    None => {
                        (path.max_datagram_size - path.packet_overhead) as u64
                    },
                };
                let token_size: isize =
                    token_size.try_into().unwrap_or(isize::MAX);
                let prev_cwnd_av = path.cwnd_available;
                path.cwnd_available =
                    path.cwnd_available.saturating_sub(token_size);

                let (prev_bytes_pending, bytes_pending) =
                    if let Some(stream) = self.streams.get_mut(stream_id) {
                        if let Some((start, end)) = match (offset, length) {
                            (None, None) => None, // estimation only since unknown length
                            (None, Some(_length)) => None, // estimation
                            (Some(_offset), None) => None, // length is estimation
                            (Some(offset), Some(length)) => {
                                Some((*offset, offset + *length))
                            },
                        } {
                            stream
                                .explicit_pending_ranges
                                .borrow_mut()
                                .insert(start, end);
                        }

                        let prev_bytes_pending = stream.bytes_pending.get();
                        stream.bytes_pending.set(
                            stream.bytes_pending.get().saturating_add(token_size as u64),
                        );
                        (prev_bytes_pending, stream.bytes_pending.get())
                    } else {
                        debug!(
                        "update_state_with_token: stream {stream_id} not found"
                    );
                        (0, 0)
                    };

                trace!("Updated state with {token}: cwnd_av={}->{}, bytes_pending={}->{}",
                    prev_cwnd_av, path.cwnd_available,
                    prev_bytes_pending, bytes_pending);
            },
            DataToken::Dgram { id, count, acked } => {
                let cost = self.conn.as_ref().map_or(0, |conn| {
                    super::datagrams::token_cost(
                        &conn.dgram_send_queue,
                        *id,
                        *count,
                        *acked,
                    )
                });
                path.cwnd_available = path
                    .cwnd_available
                    .saturating_sub(cost.try_into().unwrap_or(isize::MAX));
            },
        };

        Ok(path.cwnd_available)
    }

    /// Appends a control frame to path `pid` and returnes the updated `cwnd_available`.
    pub fn push_control_frame(
        &mut self, pid: usize, frame: Frame,
    ) -> Result<isize> {
        let path = self.paths.get_mut(&pid).ok_or(Error::InvalidState)?;
        let wire_len: isize = frame.wire_len().try_into().unwrap();
        path.cwnd_available -= wire_len;
        path.control_queue.push_back(frame);
        Ok(path.cwnd_available)
    }

    /// Checks if all control frames don't count as in-flight (and against the cwnd)
    /// if they are the only frames of the packet.
    pub fn control_frames_zero_size(&self) -> bool {
        !self.unassigned_control_frames
            .iter()
            .any(|frame| !matches!(frame,
                Frame::ACK { .. }
                | Frame::ACKMP { .. }
                | Frame::ConnectionClose { .. }
                | Frame::ApplicationClose { .. }
            ))
    }

    /// Resets path-specific control frame queues, returning all non-path-specific frames to the unassigned pool.
    pub fn clear_frame_queue(&mut self) {
        let mut unassigned_control_frames = VecDeque::new();
        for (_, p) in self.paths.iter_mut() {
            // Leave the path-specific control frames in the queue and move the rest back to be re-assigned
            let mut wire_lens = 0;
            p.control_queue.retain(|f| match f {
                Frame::PathChallenge { .. } | Frame::PathResponse { .. } => true,
                _ => {
                    unassigned_control_frames.push_back(f.clone());
                    wire_lens += f.wire_len();
                    false
                },
            });
            p.cwnd_available =
                p.cwnd_available.saturating_add(wire_lens as isize);
        }
        self.unassigned_control_frames
            .append(&mut unassigned_control_frames);
    }

    /// Clears all token queues on all paths and resets the estimated cwnd and stream pending bytes.
    pub fn clear_token_queue(&mut self) {
        for (_, p) in self.paths.iter_mut() {
            p.token_queue.clear();
            p.cwnd_available = p.cwnd_capacity as isize;
            // TODO: subtract frame wire len again
        }

        for (_, s) in self.streams.iter_mut() {
            s.bytes_pending.set(0);
            s.explicit_pending_ranges.borrow_mut().clear();
        }
    }

    /// Iterates over unassigned control frames that do not count as in-flight (e.g. ACKs).
    pub fn zero_size_control_frames(&self) -> impl Iterator<Item = &Frame> {
        self.unassigned_control_frames
            .iter()
            .filter(|frame| matches!(frame,
                Frame::ACK { .. }
                | Frame::ACKMP { .. }
                | Frame::ConnectionClose { .. }
                | Frame::ApplicationClose { .. }
            ))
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

/// Scheduler view of a single path.
#[derive(Clone)]
pub struct MPPath<'a> {
    /// The path id ("space identifier").
    id: usize,

    /// The congestion window size.
    cwnd: usize,
    /// The number of bytes unoccupied in the congestion window (cwnd - inflight).
    cwnd_capacity: usize,
    /// The smoothed RTT of the path.
    rtt: Duration,
    /// The RTT variance of the path.
    rttvar: Duration,
    /// The current probe timoeut (PTO) count.
    pto_count: u32,
    /// The number of loss probes that can/should be sent on this path.
    loss_probes: usize,

    /// Dynamic. The approximate congestion window after all tokens on this have been apolied.
    /// = cwnd_capacity - (appriximate cwnd size of tokens)
    /// This is an estimate; the overhead of packet and stream headers is not necessarily accurately calculated.
    cwnd_available: isize,

    /// The queue for data tokens. Don't push to this queue directly but use MPConnState
    /// push_front_token/push_back_token or clear_queue.
    pub token_queue: TokenQueue,

    /// The queue for token data. Use MPConnState push_control_frame or clear_control_queue.
    pub control_queue: VecDeque<Frame>,

    // Wrapped in Option so that Rc can be dropped before finalize() is called with the mutable conn
    #[allow(clippy::redundant_allocation)]
    conn: Option<Rc<&'a mut Connection>>,

    /// Static per-packet overhead estimation
    packet_overhead: usize,

    /// The maximum datagram size used for cwnd change estimation.
    max_datagram_size: usize,
}

impl std::fmt::Display for MPPath<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "P[{}]{{ cwnd ", self.id)?;
        if self.cwnd_available > -99999 {
            write!(f, "{}", self.cwnd_available)?;
        } else {
            write!(f, "Lo")?;
        }
        write!(
            f,
            "/{}/{} rtt_ms={} pto={}-{}",
            self.cwnd_capacity,
            self.cwnd,
            self.rtt.as_millis(),
            self.pto_count,
            self.loss_probes,
        )?;
        write!(f, " {{{}}}", self.token_queue)?;
        write!(f, " [")?;
        for token in &self.control_queue {
            write!(f, " {token:?}")?;
        }
        write!(f, " ] }}")
    }
}

impl<'a> MPPath<'a> {
    #[allow(clippy::redundant_allocation)]
    fn new(
        id: usize, conn: Rc<&'a mut Connection>, token_queue: TokenQueue,
        control_queue: VecDeque<Frame>,
    ) -> Self {
        let path = conn.paths.get(id).unwrap();

        let max_datagram_size = path.recovery.max_datagram_size();
        let loss_probes = path.recovery.loss_probes[Epoch::Application];
        let cwnd_capacity = if loss_probes > 0 {
            // Not accurate but tries to emulate space for two packets
            2 * max_datagram_size - 50
        } else {
            path.recovery.cwnd_available()
        };
        let mut cwnd_available = cwnd_capacity.try_into().unwrap();

        // Compute the static per-packet byte overhead
        let dcid_seq = path.active_dcid_seq.unwrap();
        let dcid_len = conn.ids.get_dcid(dcid_seq).unwrap().cid.len();
        let next_pn = conn
            .pkt_num_spaces
            .spaces
            .get(Epoch::Application, dcid_seq)
            .map(|e| e.next_pkt_num)
            .unwrap_or(0);
        let pn_len = octets::varint_len(next_pn);
        let packet_overhead = 1 + dcid_len + pn_len + 16; // 1 = header_type, 16 = aead_len

        // TODO        // // How do we deal with the packet header overhead?
        let wire_len: usize =
            control_queue.iter().map(|frame| frame.wire_len()).sum();
        cwnd_available -= wire_len as isize;

        Self {
            id,
            cwnd: path.recovery.cwnd(),
            cwnd_capacity,
            rtt: path.recovery.rtt(),
            rttvar: path.recovery.rttvar(),
            pto_count: path.recovery.pto_count,
            loss_probes,
            cwnd_available,
            token_queue,
            control_queue,
            conn: Some(conn),
            packet_overhead,
            max_datagram_size,
        }
    }

    /// Returns the path identifier ("space identifier").
    pub fn id(&self) -> usize {
        self.id
    }

    /// Returns the congestion window size in bytes.
    pub fn cwnd(&self) -> usize {
        self.cwnd
    }

    /// Returns the number of bytes unoccupied in the congestion window.
    pub fn cwnd_capacity(&self) -> usize {
        self.cwnd_capacity
    }

    /// Returns the smoothed RTT of the path.
    pub fn rtt(&self) -> Duration {
        self.rtt
    }

    /// Returns the RTT variance of the path.
    pub fn rttvar(&self) -> Duration {
        self.rttvar
    }

    /// Returns the current PTO count.
    pub fn pto_count(&self) -> u32 {
        self.pto_count
    }

    /// Returns the estimated remaining congestion window after queued tokens.
    pub fn cwnd_available(&self) -> isize {
        self.cwnd_available
    }

    /// Returns the maximum datagram size used for cwnd estimation.
    pub fn max_datagram_size(&self) -> usize {
        self.max_datagram_size
    }

    /// Returns the per-packet byte overhead estimate.
    pub fn packet_overhead(&self) -> usize {
        self.packet_overhead
    }

    /// Returns all Application epoch in-flight frames on this path, starting with the frame in-flight for the longest time.
    pub fn inflight(&self) -> impl Iterator<Item = MPInflightFrame> + '_ {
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

    /// Returns all Application epoch in-flight frames on this path, starting with the frame sent most recently.
    pub fn inflight_rev(&self) -> impl Iterator<Item = MPInflightFrame> + '_ {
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
        p.token_queue = self.token_queue;
        p.control_frame_queue = Some(self.control_queue);
    }
}

#[cfg(test)]
impl<'a> MPPath<'a> {
    /// Manually change the RTT.
    pub fn set_rtt(&mut self, rtt: Duration) {
        self.rtt = rtt
    }

    /// Manually change rttvar.
    pub fn set_rttvar(&mut self, rttvar: Duration) {
        self.rttvar = rttvar;
    }

    /// Manually change the cwnd_capacity and reset cwnd_available.
    pub fn set_cwnd_capacity(&mut self, cwnd_capacity: usize) {
        self.cwnd_capacity = cwnd_capacity;
        self.cwnd_available = cwnd_capacity as isize;
    }
}

/// An in-flight frame together with the time it was sent.
pub struct MPInflightFrame {
    /// The frame that is currently in-flight.
    pub frame: frame::Frame,
    /// The time at which the frame was sent.
    pub time_sent: Instant,
}

/// Scheduler view of a single stream.
#[derive(Clone)]
pub struct MPStream<'a> {
    id: u64,

    /// Number of bytes that are queued for sending (retransmissions + unsent data)
    buffered: Cell<u64>,

    /// Dynamic. Bytes covered by queued tokens: these can be covering retransmissions, reinjections (redundant data), and unsent data.
    bytes_pending: Cell<u64>,

    /// The stream offset limit set by flow control.
    #[allow(dead_code)]
    max_stream_data: u64,

    /// Priority of the stream
    urgency: u8,
    incremental: bool,

    /// Using Option to ease testing
    #[allow(clippy::redundant_allocation)]
    conn: Rc<&'a mut Connection>,

    /// Byte ranges that need to be sent (either as retransmissions after loss or unsent).
    #[allow(dead_code)]
    ranges: RangeSet,

    /// Dynamic. Byte ranges covered by queued tokens that have offset and length specified.
    /// The covered ranges of all other tokens can only be estimated.
    explicit_pending_ranges: RefCell<RangeSet>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// A contiguous byte range of a stream (offset, length).
pub struct MPStreamRange {
    off: u64,
    len: u64,
}

impl std::fmt::Display for MPStream<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S[{}]{{ ", self.id)?;

        let bytes_pending = self.bytes_pending.get();
        if bytes_pending < 999999 {
            write!(f, "{}", self.bytes_pending.get())?;
        } else {
            write!(f, "Hi")?;
        }

        write!(f, "/{}B }}", self.buffered.get())?;
        Ok(())
    }
}

impl<'a> MPStream<'a> {
    #[allow(clippy::redundant_allocation)]
    fn new(
        id: u64, stream: &Stream, conn: Rc<&'a mut Connection>,
    ) -> MPStream<'a> {
        Self {
            id,
            buffered: Cell::new(stream.send.len()),
            bytes_pending: Cell::new(stream.send.len()),
            max_stream_data: stream.send.max_off(),
            urgency: stream.urgency,
            incremental: stream.incremental,
            conn,
            ranges: Default::default(),
            explicit_pending_ranges: Default::default(),
        }
    }

    /// Returns the stream identifier.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Returns the number of bytes queued for sending (retransmissions + unsent data).
    pub fn buffered(&self) -> u64 {
        self.buffered.get()
    }

    /// Returns the number of bytes covered by queued tokens.
    pub fn bytes_pending(&self) -> u64 {
        self.bytes_pending.get()
    }

    /// Return all byte ranges that need to be transmitted (includes retransmissions and new data)
    /// TODO: migrate to range_set
    #[deprecated = "use range_set()"]
    pub fn ranges(&self) -> impl Iterator<Item = MPStreamRange> + '_ {
        self.conn
            .as_ref()
            .streams
            .get(self.id)
            .unwrap()
            .send
            .data
            .iter()
            .filter(|b| !b.is_empty())
            .map(|b| MPStreamRange {
                off: b.off(),
                len: b.len() as u64,
            })
    }

    /// TODO: memorize result
    pub fn range_set(&self) -> RangeSet {
        let bufs = self
            .conn
            .as_ref()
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

    /// Returns the set of byte ranges that have been acknowledged by the peer.
    pub fn acked(&self) -> RangeSet {
        let stream = self.conn.as_ref().streams.get(self.id).unwrap();
        let mut set = RangeSet::new();
        for range in stream.send.acked_ranges().iter() {
            set.insert(range.start, range.end);
        }
        set
    }

    // Expresses the priority of this stream as a number where lower numbers correspond to higher precedence
    fn prio_sum(&self) -> usize {
        self.urgency as usize * 2 + self.incremental as usize
    }
}

/// The smaller MPStream has the higher precedence (priority):
/// Smaller urgency -> higher precedence
/// incremental streams -> higher precedence
/// smaller round-robin -> higher precedence
impl Ord for MPStream<'_> {
    fn cmp(&self, other: &Self) -> cmp::Ordering {
        self.urgency
            .cmp(&other.urgency)
            .then(self.incremental.cmp(&other.incremental).reverse())
    }
}

impl PartialOrd for MPStream<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for MPStream<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.urgency == other.urgency && self.incremental == other.incremental
    }
}

impl Eq for MPStream<'_> {}

/// Maps from priority level to an ordered list of [`DataToken`]s, forming a priority queue
/// for multipath scheduling decisions.
///
/// Each entry in the map corresponds to one *level* — an abstract scheduling round.
/// Levels are processed in ascending key order: the lowest level is always
/// considered first. Within an level, tokens are processed in FIFO insertion order.
///
/// Each token carries an *availability* flag. A token with `available = false` is
/// skipped by [`TokenQueue::pop_front`] but remains in the queue. The tree also
/// has a global availability switch ([`TokenQueue::set_unavailable`]) that suppresses
/// all token delivery regardless of individual flags; call
/// [`TokenQueue::reset_availability`] to restore normal operation.
///
/// # Invariant
/// Within each level, either every token is unavailable or the tokens are arranged so
/// that available tokens appear before unavailable ones (i.e. available tokens are
/// pushed via [`push_back`]/[`push_front`] and unavailable ones via
/// [`push_unavailable`]). This keeps [`smallest_available_level`] and [`pop_front`]
/// consistent.
#[derive(Debug, Clone)]
pub struct TokenQueue {
    tree: BTreeMap<usize, VecDeque<(bool, DataToken)>>,
    available: bool,
}

impl std::fmt::Display for TokenQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, (level, tokens)) in self.tree.iter().enumerate() {
            if i > 0 {
                write!(f, " ")?;
            }
            write!(f, "{level}:[")?;
            for (j, (_, token)) in tokens.iter().enumerate() {
                if j > 0 {
                    write!(f, " ")?;
                }
                write!(f, "{token}")?;
            }
            write!(f, "]")?;
        }
        Ok(())
    }
}

impl Default for TokenQueue {
    fn default() -> Self {
        Self {
            tree: Default::default(),
            available: true,
        }
    }
}

impl TokenQueue {
    /// Creates a new, empty [`TokenQueue`] with the global availability flag set to `true`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends `token` to the back of `level`'s queue, marked as available.
    ///
    /// Creates the level entry if it does not yet exist. The token will be popped
    /// after any tokens already present in `level`.
    pub fn push_back(&mut self, level: usize, token: DataToken) {
        let tokens = self.tree.entry(level).or_default();
        tokens.push_back((true, token));
    }

    /// Prepends `token` to the front of `level`'s queue, marked as available.
    ///
    /// Creates the level entry if it does not yet exist. The token will be the
    /// next one popped from this level.
    pub fn push_front(&mut self, level: usize, token: DataToken) {
        let tokens = self.tree.entry(level).or_default();
        tokens.push_front((true, token));
    }

    /// Appends `token` to the back of `level`'s queue, marked as **unavailable**.
    ///
    /// Unavailable tokens are visible in the queue but skipped by [`pop_front`].
    /// They become eligible after [`reset_availability`] is called.
    pub fn push_unavailable(&mut self, level: usize, token: DataToken) {
        let tokens = self.tree.entry(level).or_default();
        tokens.push_back((false, token));
    }

    /// Marks the entire tree as globally unavailable.
    ///
    /// After calling this, [`smallest_available_level`] returns `None`
    /// regardless of individual token flags, signalling to the scheduler that
    /// this path should not be selected next.
    /// Call [`reset_availability`] to restore normal operation.
    pub fn set_unavailable(&mut self) {
        self.available = false;
    }

    /// Resets the global availability flag and marks every token as available.
    ///
    /// This reverses a previous [`set_unavailable`] call and also makes any
    /// tokens that were queued via [`push_unavailable`] eligible for popping.
    fn reset_availability(&mut self) {
        self.available = true;
        for (_, tokens) in self.tree.iter_mut() {
            for (available, _) in tokens.iter_mut() {
                *available = true;
            }
        }
    }

    /// Removes all tokens from all epochs.
    fn clear(&mut self) {
        self.tree.clear();
    }

    /// Returns the smallest level key that contains at least one available token.
    ///
    /// Returns `None` when the tree is globally unavailable (see [`set_unavailable`])
    /// or when every level contains only unavailable tokens.
    pub fn smallest_available_level(&self) -> Option<usize> {
        if !self.available {
            return None;
        }

        self.tree
            .iter()
            .find(|(_, tokens)| tokens.iter().any(|(available, _)| *available))
            .map(|(level, _)| *level)
    }

    /// Removes and returns the first available token from the lowest-numbered level
    /// that contains at least one available token.
    ///
    /// Levels whose tokens are all marked unavailable are skipped. When the last
    /// token is removed from a level, the level entry is dropped from the map.
    ///
    /// Returns `None` when the tree is empty, globally unavailable, or every level
    /// contains only unavailable tokens.
    pub fn pop_front(&mut self) -> Option<(usize, DataToken)> {
        if !self.available {
            return None;
        }

        let mut result = None;
        let mut remove_level = false;
        for (level, tokens) in self.tree.iter_mut() {
            if let Some(pos) = tokens.iter().position(|(available, _)| *available)
            {
                let (available, token) = tokens.remove(pos).unwrap();
                assert!(available);
                // If this was the last token from that level, remove the level
                remove_level = tokens.is_empty();
                result = Some((*level, token));
                break;
            }
        }
        if remove_level {
            self.tree.remove(&result.as_ref().unwrap().0);
        }
        result
    }

    /// Returns the level keys present in the tree, in ascending order.
    pub fn levels(&self) -> Vec<usize> {
        self.tree.keys().cloned().collect()
    }

    /// Moves all tokens from `old_epoch` to `new_epoch`.
    ///
    /// Tokens are appended (in their original insertion order) after any tokens
    /// already present in `new_epoch`. The `old_epoch` entry is removed.
    ///
    /// Returns [`Error::InvalidState`] if `old_epoch` does not exist.
    pub fn move_level(
        &mut self, old_level: usize, new_level: usize,
    ) -> Result<()> {
        let mut value =
            self.tree.remove(&old_level).ok_or(Error::InvalidState)?;
        let new = self.tree.entry(new_level).or_default();
        new.append(&mut value);
        Ok(())
    }

    /// Returns an iterator over all tokens at `level`, or `None` if the level does not exist.
    pub fn iter_level(
        &self, level: usize,
    ) -> Option<impl Iterator<Item = &(bool, DataToken)>> {
        self.tree.get(&level).map(|t| t.iter())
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

    /// Removes all ranges.
    pub fn clear(&mut self) {
        self.ranges.clear()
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

    /// Returns a new `RangeSet` containing all ranges of `self` that are not in `other`.
    /// Also known as the set difference (A - B).
    pub fn subtract(&self, other: &Self) -> Self {
        let mut result = Vec::new();
        let mut i = 0;
        let mut j = 0;

        let a_ranges = &self.ranges;
        let b_ranges = &other.ranges;

        // If self is empty, the difference is also empty
        if a_ranges.is_empty() {
            return Self::new();
        }

        let mut current_a = a_ranges[0];

        while i < a_ranges.len() && j < b_ranges.len() {
            let b = b_ranges[j];

            // 1. `b` is completely before `current_a` -> Skip `b`
            if b.1 <= current_a.0 {
                j += 1;
            }
            // 2. `b` is completely after `current_a` -> `current_a` is safe to keep
            else if b.0 >= current_a.1 {
                result.push(current_a);
                i += 1;
                if i < a_ranges.len() {
                    current_a = a_ranges[i];
                }
            }
            // 3. There is an overlap between `current_a` and `b`
            else {
                // If `current_a` has a safe prefix before `b` starts, save it
                if current_a.0 < b.0 {
                    result.push((current_a.0, b.0));
                }

                // Push the start of `current_a` past the end of `b`
                current_a.0 = cmp::max(current_a.0, b.1);

                // Check if `current_a` has been completely consumed by `b`
                if current_a.0 >= current_a.1 {
                    i += 1; // Move to the next range in A
                    if i < a_ranges.len() {
                        current_a = a_ranges[i];
                    }
                } else {
                    // `current_a` still has a remainder, meaning `b` is fully consumed
                    j += 1; // Move to the next range in B
                }
            }
        }

        // Push any remaining valid segment of the current `a`
        if i < a_ranges.len() && current_a.0 < current_a.1 {
            result.push(current_a);
            i += 1;
        }

        // Push all remaining ranges from `a_ranges` that had no more `b_ranges` to check against
        while i < a_ranges.len() {
            result.push(a_ranges[i]);
            i += 1;
        }

        Self { ranges: result }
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
            .get(epoch, space_id)?;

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
            // A lost frame queues its sequence number again, so the list can hold repeats.
            for seq_num in conn.ids.retire_dcid_seqs().unique() {
                if seq_num == dcid_seq {
                    continue;
                }
                let frame = frame::Frame::RetireConnectionId { seq_num };
                frames.push_back(frame);
            }

            //PATH_ABANDON
            // For PATH_ABANDON and PATH_STATUS the builder takes off the front entry for each frame it writes, so both loops stop at the first entry they cannot build.
            for pid in conn.paths.path_abandons() {
                let abandoned_path = match conn.paths.get(pid).ok() {
                    Some(v) => v,
                    None => break,
                };
                let dcid_seq_num = match abandoned_path
                    .active_scid_seq
                    .ok_or(Error::InvalidState)
                    .ok()
                {
                    Some(v) => v,
                    None => break,
                };
                let (error_code, reason) =
                    match abandoned_path.closing_error_code_and_reason().ok() {
                        Some(v) => v,
                        None => break,
                    };

                let frame = frame::Frame::PathAbandon {
                    dcid_seq_num,
                    error_code,
                    reason,
                };

                frames.push_back(frame);
            }

            //PATH_STATUS
            for (path_id, seq_num, status) in
                conn.paths.path_statuses_to_advertise()
            {
                let status_path = match conn.paths.get(path_id).ok() {
                    Some(v) => v,
                    None => break,
                };

                let dcid_seq_num = match status_path.active_scid_seq {
                    Some(v) => v,
                    None => break,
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

    // Helper function to create a RangeSet from a list of tuples
    fn build_set(ranges: &[(u64, u64)]) -> RangeSet {
        let mut set = RangeSet::new();
        for &(start, end) in ranges {
            set.insert(start, end);
        }
        set
    }

    #[test]
    fn test_subtract_empty_sets() {
        let empty_a = RangeSet::new();
        let empty_b = RangeSet::new();
        let non_empty = build_set(&[(10, 20)]);

        // Empty - Empty = Empty
        assert_eq!(empty_a.subtract(&empty_b).ranges(), &vec![]);

        // Empty - NonEmpty = Empty
        assert_eq!(empty_a.subtract(&non_empty).ranges(), &vec![]);

        // NonEmpty - Empty = NonEmpty
        assert_eq!(non_empty.subtract(&empty_b).ranges(), &vec![(10, 20)]);
    }

    #[test]
    fn test_subtract_disjoint_ranges() {
        let a = build_set(&[(10, 20)]);

        // B is completely before A
        let b_before = build_set(&[(0, 5)]);
        assert_eq!(a.subtract(&b_before).ranges(), &vec![(10, 20)]);

        // B is completely after A
        let b_after = build_set(&[(30, 40)]);
        assert_eq!(a.subtract(&b_after).ranges(), &vec![(10, 20)]);
    }

    #[test]
    fn test_subtract_exact_match() {
        let a = build_set(&[(10, 20), (30, 40)]);
        let b = build_set(&[(10, 20), (30, 40)]);

        // A - A = Empty
        assert_eq!(a.subtract(&b).ranges(), &vec![]);
    }

    #[test]
    fn test_subtract_partial_overlap() {
        let a = build_set(&[(10, 30)]);

        // B overlaps the front of A
        let b_front = build_set(&[(5, 15)]);
        assert_eq!(a.subtract(&b_front).ranges(), &vec![(15, 30)]);

        // B overlaps the back of A
        let b_back = build_set(&[(25, 35)]);
        assert_eq!(a.subtract(&b_back).ranges(), &vec![(10, 25)]);
    }

    #[test]
    fn test_subtract_total_containment() {
        let a = build_set(&[(10, 30)]);

        // B completely engulfs A
        let b_larger = build_set(&[(5, 35)]);
        assert_eq!(a.subtract(&b_larger).ranges(), &vec![]);

        // A and B share boundaries
        let b_exact_bounds = build_set(&[(10, 30)]);
        assert_eq!(a.subtract(&b_exact_bounds).ranges(), &vec![]);
    }

    #[test]
    fn test_subtract_splitting() {
        let a = build_set(&[(10, 40)]);

        // B is completely inside A, splitting A into two parts
        let b_inside = build_set(&[(20, 30)]);
        assert_eq!(a.subtract(&b_inside).ranges(), &vec![(10, 20), (30, 40)]);
    }

    #[test]
    fn test_subtract_multiple_splits() {
        let a = build_set(&[(0, 100)]);

        // B punches multiple holes in A
        let b = build_set(&[(10, 20), (30, 40), (60, 80)]);
        assert_eq!(
            a.subtract(&b).ranges(),
            &vec![(0, 10), (20, 30), (40, 60), (80, 100)]
        );
    }

    #[test]
    fn test_subtract_complex_interleaved() {
        let a = build_set(&[(0, 10), (20, 30), (40, 50)]);

        // B overlaps the back of the first, completely swallows the second,
        // and overlaps the front of the third.
        let b = build_set(&[(5, 25), (28, 45)]);

        assert_eq!(
            a.subtract(&b).ranges(),
            &vec![
                (0, 5),   // Remainder of the first range
                (25, 28), // Remainder of the second range (between the two B ranges)
                (45, 50)  // Remainder of the third range
            ]
        );
    }

    #[test]
    fn test_subtract_b_exhausted_early() {
        let a = build_set(&[(10, 20), (30, 40), (50, 60)]);
        let b = build_set(&[(15, 35)]);

        // B should alter the first two ranges, and the third should be appended as-is
        assert_eq!(a.subtract(&b).ranges(), &vec![(10, 15), (35, 40), (50, 60)]);
    }

    // --- TokenQueue tests ---

    fn stream_token(id: u64) -> DataToken {
        DataToken::Stream {
            stream_id: id,
            offset: None,
            length: None,
        }
    }

    #[test]
    fn test_dtt_new_is_empty() {
        let tree = TokenQueue::new();
        assert!(tree.levels().is_empty());
        // A fresh tree is available globally but has no epochs, so nothing to pop.
        assert_eq!(tree.smallest_available_level(), None);
    }

    #[test]
    fn test_dtt_push_back_fifo_order() {
        let mut tree = TokenQueue::new();
        tree.push_back(0, stream_token(1));
        tree.push_back(0, stream_token(2));
        tree.push_back(0, stream_token(3));

        let (e, t) = tree.pop_front().unwrap();
        assert_eq!((e, t), (0, stream_token(1)));
        let (e, t) = tree.pop_front().unwrap();
        assert_eq!((e, t), (0, stream_token(2)));
        let (e, t) = tree.pop_front().unwrap();
        assert_eq!((e, t), (0, stream_token(3)));
        assert_eq!(tree.pop_front(), None);
    }

    #[test]
    fn test_dtt_push_front_jumps_to_head() {
        let mut tree = TokenQueue::new();
        tree.push_back(0, stream_token(1));
        tree.push_back(0, stream_token(2));
        tree.push_front(0, stream_token(99)); // goes to front

        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(99));
        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(1));
    }

    #[test]
    fn test_dtt_level_ordering_smallest_first() {
        let mut tree = TokenQueue::new();
        // Insert in non-sequential order.
        tree.push_back(5, stream_token(5));
        tree.push_back(1, stream_token(1));
        tree.push_back(3, stream_token(3));

        assert_eq!(tree.smallest_available_level(), Some(1));

        let (e, t) = tree.pop_front().unwrap();
        assert_eq!((e, t), (1, stream_token(1)));
        let (e, t) = tree.pop_front().unwrap();
        assert_eq!((e, t), (3, stream_token(3)));
        let (e, t) = tree.pop_front().unwrap();
        assert_eq!((e, t), (5, stream_token(5)));
    }

    #[test]
    fn test_dtt_level_removed_after_last_pop() {
        let mut tree = TokenQueue::new();
        tree.push_back(7, stream_token(1));

        tree.pop_front();

        assert!(
            tree.levels().is_empty(),
            "level entry must be removed once empty"
        );
    }

    #[test]
    fn test_dtt_push_unavailable_skipped_by_pop_front() {
        let mut tree = TokenQueue::new();
        tree.push_unavailable(0, stream_token(1)); // level 0: unavailable only
        tree.push_back(1, stream_token(2)); // level 1: available

        // Epoch 0 is skipped; the smallest *available* epoch is 1.
        assert_eq!(tree.smallest_available_level(), Some(1));

        let (e, t) = tree.pop_front().unwrap();
        assert_eq!((e, t), (1, stream_token(2)));

        // Epoch 0's unavailable token still occupies the tree.
        assert_eq!(tree.levels(), vec![0]);
        assert_eq!(tree.pop_front(), None);
    }

    #[test]
    fn test_dtt_mixed_availability_within_level() {
        let mut tree = TokenQueue::new();
        tree.push_back(0, stream_token(1)); // available
        tree.push_unavailable(0, stream_token(2)); // unavailable

        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(1));

        // Token 2 is still present but unavailable.
        assert_eq!(tree.smallest_available_level(), None);
        assert_eq!(tree.pop_front(), None);
        assert_eq!(tree.levels(), vec![0]);
    }

    #[test]
    fn test_dtt_set_unavailable_hides_from_smallest_level() {
        let mut tree = TokenQueue::new();
        tree.push_back(0, stream_token(1));
        tree.push_back(1, stream_token(2));

        tree.set_unavailable();

        // The global flag suppresses smallest_available_level() …
        assert_eq!(tree.smallest_available_level(), None);
        assert_eq!(tree.pop_front(), None);
        assert_eq!(tree.levels(), vec![0, 1]);
    }

    #[test]
    fn test_dtt_reset_availability_restores_global_and_individual_flags() {
        let mut tree = TokenQueue::new();
        tree.push_unavailable(0, stream_token(1)); // per-token: unavailable
        tree.set_unavailable(); // global: unavailable

        // Global flag hides all epochs from scheduling queries.
        assert_eq!(tree.smallest_available_level(), None);
        assert_eq!(tree.pop_front(), None);

        tree.reset_availability();

        // After reset, both flags are cleared: the level is visible again …
        assert_eq!(tree.smallest_available_level(), Some(0));
        // … and the previously unavailable token can now be popped.
        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(1));
    }

    #[test]
    fn test_dtt_clear_empties_all_levels() {
        let mut tree = TokenQueue::new();
        tree.push_back(0, stream_token(1));
        tree.push_back(1, stream_token(2));

        tree.clear();

        assert!(tree.levels().is_empty());
        assert_eq!(tree.pop_front(), None);
    }

    #[test]
    fn test_dtt_levels_sorted_ascending() {
        let mut tree = TokenQueue::new();
        tree.push_back(10, stream_token(1));
        tree.push_back(2, stream_token(2));
        tree.push_back(7, stream_token(3));

        assert_eq!(tree.levels(), vec![2, 7, 10]);
    }

    #[test]
    fn test_dtt_move_level_appends_to_destination() {
        let mut tree = TokenQueue::new();
        tree.push_back(0, stream_token(1));
        tree.push_back(0, stream_token(2));
        tree.push_back(1, stream_token(3)); // already in destination

        tree.move_level(0, 1).unwrap();

        assert_eq!(tree.levels(), vec![1]);
        // Epoch 1 now contains [3, 1, 2]: original destination tokens first.
        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(3));
        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(1));
        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(2));
    }

    #[test]
    fn test_dtt_move_level_nonexistent_returns_error() {
        let mut tree = TokenQueue::new();
        assert!(tree.move_level(99, 0).is_err());
    }

    #[test]
    fn test_dtt_move_level_preserves_availability_flags() {
        let mut tree = TokenQueue::new();
        tree.push_back(0, stream_token(1)); // available
        tree.push_unavailable(0, stream_token(2)); // unavailable

        tree.move_level(0, 1).unwrap();

        // The available token should be popped, the unavailable one skipped.
        let (_, t) = tree.pop_front().unwrap();
        assert_eq!(t, stream_token(1));
        assert_eq!(tree.pop_front(), None);
    }

    #[test]
    fn an_announced_path_status_reaches_the_peer() {
        use crate::scheduler::datagrams::testing::*;
        let mut pipe = two_path_pipe();
        announce_second_path_status(&mut pipe, crate::PathStatus::Standby);

        send_round(&mut pipe, &mut dgram_path(0));

        let (local, peer) = second_path();
        let events: Vec<_> =
            std::iter::from_fn(|| pipe.server.path_event_next()).collect();
        assert!(events.iter().any(|e| matches!(
            e,
            crate::PathEvent::PeerPathStatus(addrs, crate::PathStatus::Standby)
                if *addrs == (peer, local)
        )));
    }

    #[test]
    fn an_abandoned_path_is_announced_to_the_peer() {
        use crate::scheduler::datagrams::testing::*;
        let mut pipe = two_path_pipe();
        abandon_second_path(&mut pipe);

        send_round(&mut pipe, &mut dgram_path(0));

        let (local, peer) = second_path();
        let paths = &pipe.server.paths;
        let pid = paths.path_id_from_addrs(&(peer, local)).unwrap();
        assert!(paths.get(pid).unwrap().is_closing());
    }

    #[test]
    fn a_retired_connection_id_reaches_the_peer() {
        use crate::scheduler::datagrams::testing::*;
        let mut pipe = two_path_pipe();
        let mut scid = [0; 16];
        crate::rand::rand_bytes(&mut scid);
        let scid = crate::ConnectionId::from_ref(&scid);
        let seq = pipe.server.new_source_cid(&scid, 2, false).unwrap();
        pipe.advance().unwrap();
        pipe.client.retire_destination_cid(seq).unwrap();

        send_round(&mut pipe, &mut dgram_path(0));

        assert_eq!(pipe.server.retired_scid_next(), Some(scid.into_owned()));
    }
}