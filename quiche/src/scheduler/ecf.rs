use std::{
    collections::{HashMap, HashSet, VecDeque}, fmt::Debug, time, u64
};

use libc::LOG_NDELAY;

use crate::{
    frame::Frame,
    packet,
    path::{Path, StreamData},
    Connection, Error, Type,
};

pub static FRAME: super::SchedulerFn = super::SchedulerFn::Frame(frame_scheduler);

#[derive(Debug, Default)]
pub struct State {
    prev_stream_id: u64,
    waiting: HashSet<u64>,
}

#[derive(Debug)]
struct PathInfo {
    pid: usize,
    cwnd: u64,
    cwnd_av: u64,
    rtt: u64,    // micros
    rttvar: u64, // micros
}

impl PathInfo {
    fn new(pid: usize, p: &Path) -> Self {
        Self {
            pid,
            cwnd: p.recovery.cwnd() as u64,
            cwnd_av: p.recovery.cwnd_available() as u64,
            rtt: p.recovery.rtt().as_micros() as u64,
            rttvar: p.recovery.rttvar().as_micros() as u64,
        }
    }
}

impl std::fmt::Display for PathInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "P[{}]{{ cwnd {}/{} rtt {} }}", self.pid, self.cwnd_av, self.cwnd, self.rtt)
    }
}

#[derive(Debug)]
enum PathType {
    FAST, // pf
    SLOW, // ps
}

fn path_ready(conn: &Connection, pid: usize) -> bool {
    let pkt_type = match conn.write_pkt_type(pid) {
        Ok(v) => v,
        Err(e) if e == Error::Done => {
            // debug!("[pid={pid}] no need to write a packet, proceed with Short");
            Type::Short
        },
        Err(e) => {
            error!("[pid={pid}] no need to write a packet: {e}");
            return false;
        },
    };

    // debug!("[pid={pid}] called for pkt_type {pkt_type:?} and epoch {epoch:?}, continue");
    let epoch = pkt_type.to_epoch().expect("to_epoch");
    epoch == packet::Epoch::Application
}

fn path_has_pto(conn: &Connection, pid: usize) -> bool {
    conn.paths.get(pid).unwrap().recovery.pto_count > 0
}

fn frame_scheduler(
    conn: &mut Connection, now: time::Instant,
) -> crate::Result<()> {
    let mut cf_generator = super::ControlFrameConstructor::new(conn);

    super::process_lost_frames(conn, packet::Epoch::Application);

    // First schedule path-specific control frames
    let all_pids: Vec<_> = conn.paths.iter().map(|(pid, _)| pid).collect();
    for pid in all_pids {
        cf_generator.switch_path(); // Reset all path-related fields

        // Reset previous (not-executed) scheduling decisions
        let path = conn.paths.get_mut(pid).unwrap();
        path.frame_sched_buf = None;
        path.stream_sched_buf = None;

        while let Some(frame) = cf_generator.get_path_specific(
            conn,
            pid,
            packet::Type::Short,
            packet::Epoch::Application,
        ) {
            let queue = conn
                .paths
                .get_mut(pid)
                .unwrap()
                .frame_sched_buf
                .get_or_insert(VecDeque::new());
            queue.push_back(frame);
        }
    }

    // The fastest path by RTT
    let pf = conn
        .paths
        .iter()
        .filter(|(pid, _)| path_ready(conn, *pid))
        .filter(|(pid, _)| !path_has_pto(conn, *pid))
        .min_by(|a, b| a.1.recovery.rtt().cmp(&b.1.recovery.rtt()))
        .map(|(pid, p)| PathInfo::new(pid, p));
    if pf.is_none() {
        // No usable path yet
        return Ok(());
    }
    let mut pf = pf.unwrap();

    // The fastest path that also has cwnd available
    let mut ps = conn
        .paths
        .iter()
        .filter(|(pid, _)| path_ready(conn, *pid))
        .filter(|(pid, _)| !path_has_pto(conn, *pid))
        .filter(|(_, p)| p.recovery.cwnd_available() > 0)
        .filter(|(pid, _)| pf.pid != *pid)
        .min_by(|a, b| a.1.recovery.rtt().cmp(&b.1.recovery.rtt()))
        .map(|(pid, p)| PathInfo::new(pid, p));

    // Schedule control frames on the fastest path
    while let Some(frame) = cf_generator.get(
        conn,
        pf.pid,
        packet::Type::Short,
        packet::Epoch::Application,
    ) {
        let queue = conn
            .paths
            .get_mut(pf.pid)
            .unwrap()
            .frame_sched_buf
            .get_or_insert(VecDeque::new());
        queue.push_back(frame);
    }

    // All streams with data to send
    let mut streams: HashMap<_, _> = conn.streams.get_stream_sizes()
        .iter()
        .filter(|(_, (stream_size, _))| *stream_size > 0)
        .map(|(&k, &v)| (k, v)) // Destructure the references to copy the inner values
        .collect();
    let mut stream_ids: Vec<_> = streams
        .iter()
        // .filter(|(_, (stream_size, _))| *stream_size > 0)
        .map(|(id, _)| *id)
        .collect();
    stream_ids.sort();

    let mut it = -1;
    while !streams.is_empty() {
        it += 1;
        // trace!(
        //     "ecf <- streams={:?}, ids={:?}, prev_id={}, pf={:?}, ps={:?}",
        //     streams,
        //     stream_ids,
        //     conn.scheduler.ecf_state.prev_stream_id,
        //     pf,
        //     ps
        // );
        let result = ecf(
            conn,
            &streams,
            &stream_ids,
            conn.scheduler.ecf_state.prev_stream_id,
            &pf,
            &ps,
        );
        // trace!("ecf -> {result:?}");
        if log_enabled!(log::Level::Trace) {
            let ps_str = match ps {
                Some(ref v) => format!("Some({v})"),
                None => "None".to_string(),
            };
            trace!("ECF {it}: streams={:?}, ids={:?}), prev_id={}, pf={pf}, ps={ps_str} -> {result:?}", streams, stream_ids, conn.scheduler.ecf_state.prev_stream_id);
        }
        match result {
            Some((path_type, stream_id)) => {
                conn.scheduler.ecf_state.prev_stream_id = stream_id;

                let packet_size = OVERHEAD + L;
                let (stream_size, _) = streams.get_mut(&stream_id).unwrap();
                *stream_size = stream_size.saturating_sub(packet_size);
                if *stream_size == 0 {
                    streams.remove(&stream_id);
                    // Inefficient
                    let idx = stream_ids
                        .iter()
                        .position(|id| *id == stream_id)
                        .unwrap();
                    stream_ids.remove(idx);
                }

                let path = match path_type {
                    PathType::FAST => &mut pf,
                    PathType::SLOW => ps.as_mut().unwrap(),
                };
                path.cwnd_av = path.cwnd_av.saturating_sub(packet_size);

                let token_sid = stream_id;
                let token_len = L as usize;
                let queue = conn.paths.get_mut(path.pid).unwrap().stream_sched_buf.get_or_insert(VecDeque::new());
                
                // TODO fix: coalescing causes perf to drop dramatically; the token is probably not pushed back if the length is not fully used.
                // Try to merge into previous token; no difference in functionality
                // if let Some(prev_token) = queue.back_mut() {
                //     if let StreamData::Stream { sid, len } = prev_token  {
                //         if token_sid == *sid {
                //             *len += token_len;
                //         }
                //     }
                // } else {
                    let token = StreamData::Stream {
                        sid: token_sid,
                        len: token_len,
                    };
                    queue.push_back(token);
                // }


                if matches!(path_type, PathType::SLOW) && path.cwnd_av == 0 {
                    // TODO: should recalculate the slowest path; this only works for the case of two paths.
                    ps = None;
                }
            },
            None => break,
        };
    }

    Ok(())
}

const L: u64 = 1400;

// Usual overhead: 40 = 21 (QUIC header) + 3 (packet number) + 16 (crypto overhead)
const OVERHEAD: u64 = 21 + 4 + 16 + 10;

fn ecf(
    conn: &mut Connection, streams: &HashMap<u64, (u64, u64)>,
    stream_ids: &Vec<u64>, prev_stream_id: u64, pf: &PathInfo,
    ps: &Option<PathInfo>,
) -> Option<(PathType, u64)> {
    // Round-robin: find next stream to send
    let stream_idx = stream_ids
        .iter()
        .position(|stream_id| *stream_id > prev_stream_id)
        .unwrap_or(0);

    if pf.cwnd_av > 0 {
        let stream_id = stream_ids[stream_idx];
        return Some((PathType::FAST, stream_id));
    }

    if ps.is_none() {
        return None;
    }
    let ps = ps.as_ref().unwrap();

    // Maximum of the rttvars
    let delta = std::cmp::max(pf.rttvar, ps.rttvar);

    for i in 0..stream_ids.len() {
        let next_stream_idx = (stream_idx + i) % stream_ids.len();
        let stream_id = stream_ids[next_stream_idx];
        let (stream_size, _) = streams.get(&stream_id).unwrap();

        // Calculate k = BytesUntilCompletion(stream)
        let left = stream_size / L;
        let k = if left == 0 {
            // stream_size is smaller than L, i.e., fits into a single packet
            *stream_size
        } else {
            let weight = 1 / stream_ids.len(); // Weight of all streams is equal
            let g = (1 - weight) / weight;
            L * (g as u64 * (left - 1) + left)
        };

        let n = 1 + (k / pf.cwnd);
        let beta = if conn.scheduler.ecf_state.waiting.contains(&stream_id) {
            4
        } else {
            0
        };
        if n as u64 * pf.rtt < (1 + beta) * (ps.rtt + delta) {
            if (k / ps.cwnd) * ps.rtt >= 2 * pf.rtt + delta {
                conn.scheduler.ecf_state.waiting.insert(stream_id);
                continue;
            } else {
                return Some((PathType::SLOW, stream_id));
            }
        } else {
            conn.scheduler.ecf_state.waiting.remove(&stream_id);
            return Some((PathType::SLOW, stream_id));
        }
    }

    None
}

fn find_stream_higher_than(conn: &Connection, stream_id: u64) -> Option<u64> {
    conn.streams
        .flushable
        .iter()
        .filter_map(|(_, (a, b))| {
            let a_min =
                a.iter().filter(|id| id.0 > stream_id).map(|id| id.0).min();
            let b_min = b.iter().filter(|id| **id > stream_id).min();
            let min_id = std::cmp::min(
                a_min.unwrap_or(stream_id),
                *b_min.unwrap_or(&stream_id),
            );
            if min_id == stream_id {
                None
            } else {
                Some(min_id)
            }
        })
        .min()
}

fn find_stream_min(conn: &Connection) -> Option<u64> {
    conn.streams
        .flushable
        .iter()
        .filter_map(|(_, (a, b))| {
            let a_min = a.iter().map(|id| id.0).min();
            let b_min = b.iter().min();
            let min_id = std::cmp::min(
                a_min.unwrap_or(u64::MAX),
                *b_min.unwrap_or(&u64::MAX),
            );
            if min_id == u64::MAX {
                None
            } else {
                Some(min_id)
            }
        })
        .min()
}
