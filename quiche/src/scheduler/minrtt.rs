use std::{net::SocketAddr, time::Duration};

use crate::{
    packet::Epoch, path::Path, scheduler::DataToken, Connection, Error,
    SendInstructions,
};

const IDLE_PROBE_TIMEOUT: Duration = Duration::from_millis(100);
const DUP_ACK: bool = false;

#[derive(Debug, Default)]
pub struct MinRTT {}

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

// TODO: Also suited better for the per-packet algo, right?
// impl super::FrameScheduler for MinRTT {
//     fn schedule(&mut self, state: &mut super::MPConnState) -> crate::Result<()> {
//         let mut ordered_paths: Vec<(usize, usize, Duration)> = state
//             .paths
//             .iter()
//             .map(|(pid, p)| (*pid, p.cwnd_av, p.rtt))
//             .collect();
//         ordered_paths.sort_by(|(_, _, a), (_, _, b)| a.partial_cmp(&b).unwrap());
//         ordered_paths.reverse();

//         for (pid, mut cwnd, _) in ordered_paths {
//             // TODO: assign control frames

//             let mut stream_sched_buf: VecDeque<DataToken> = VecDeque::new();

//             // TODO: reenable datagram support
//             // let max_dgram_len = conn.dgram_max_writable_len();
//             // let dgrams_to_emit = max_dgram_len.is_some();
//             // let stream_to_emit = conn.streams.has_flushable();

//             // //TODO: think //about when to //send datagrams
//             // let do_dgram = dgrams_to_emit && (conn.emit_dgram || !stream_to_emit);
//             // if do_dgram && path_active && !is_closing {
//             //     for _ in 0..conn.dgram_send_queue.len() {
//             //         let frame = DataToken::Dgram { id: None };
//             //         stream_sched_buf.push_back(frame);
//             //     }
//             // }

//             //Push streams
//             'outer: for (noninc_queue, inc_queue) in
//                 conn.streams.flushable.values()
//             {
//                 for stream in noninc_queue {
//                     let sid = stream.0;
//                     let (stream_size, stream_off) = match stream_sizes.get(&sid) {
//                         Some(v) => *v,
//                         None => continue,
//                     };

//                     let send_len = std::cmp::min(cwnd, stream_size as usize);
//                     if send_len == 0 {
//                         continue;
//                     }
//                     let token = DataToken::Stream {
//                         sid: Some(sid),
//                         off: Some(stream_off),
//                         len: send_len,
//                     };
//                     stream_sizes.insert(
//                         sid,
//                         (
//                             stream_size - send_len as u64,
//                             stream_off + send_len as u64,
//                         ),
//                     );
//                     debug!("noninc, pid={pid} cwnd={cwnd} scheduled {token:?}, size={stream_size}");
//                     cwnd -= send_len;
//                     stream_sched_buf.push_back(token);

//                     if cwnd == 0 {
//                         break 'outer;
//                     }
//                 }
//                 for stream in inc_queue {
//                     let sid = *stream;
//                     let stream_size = match stream_sizes.get(&sid) {
//                         Some(v) => v.0,
//                         None => continue,
//                     };
//                     let stream_off = match stream_sizes.get(&sid) {
//                         Some(v) => v.1,
//                         None => continue,
//                     };

//                     let send_len = std::cmp::min(cwnd, stream_size as usize);
//                     if send_len == 0 {
//                         continue;
//                     }
//                     let token = DataToken::StreamOff {
//                         sid,
//                         off: stream_off,
//                         len: send_len,
//                     };
//                     stream_sizes.insert(
//                         sid,
//                         (
//                             stream_size - send_len as u64,
//                             stream_off + send_len as u64,
//                         ),
//                     );
//                     debug!("inc, pid={pid} cwnd={cwnd} scheduled {token:?}, size={stream_size}");
//                     cwnd -= send_len;
//                     stream_sched_buf.push_back(token);
//                     //println!("scheduled to stream queue!");

//                     if cwnd == 0 {
//                         break 'outer;
//                     }
//                 }
//             }

//             let path = conn.paths.get_mut(pid).expect(
//                 "failed to get mutable best path after deriving scheduling decision",
//             );

//             //println!("I scheduled these frames {:?} to path {}", frame_sched_buf, pid);
//             //println!("I scheduled this {:?} to path {}", stream_sched_buf, pid);
//             if DUP_ACK {
//                 path.frame_sched_buf = match path.frame_sched_buf.take() {
//                     Some(mut v) => {
//                         v.append(&mut frame_sched_buf);
//                         Some(v)
//                     },
//                     None => Some(frame_sched_buf),
//                 };
//             } else {
//                 path.frame_sched_buf = Some(frame_sched_buf);
//             }
//             path.stream_sched_buf = Some(stream_sched_buf);
//         }

//         Ok(())
//     }
// }

impl super::SimulatedPacketScheduler for MinRTT {
    fn next_path(
        &mut self, state: &mut super::MPConnState,
    ) -> crate::Result<(usize, DataToken)> {
        let sid = state.highest_prio_stream().ok_or(Error::Done)?;

        let (pid, path) = state
            .paths
            .iter_mut()
            .filter(|(_, p)| p.cwnd_av > 0)
            .min_by(|(_, a), (_, b)| a.rtt.partial_cmp(&b.rtt).unwrap())
            .ok_or(Error::Done)?;

        // Send all control frames on the fastest path
        path.control_queue.append(&mut state.common_control_frames);

        let token = DataToken::Stream {
            sid: Some(sid),
            len: Some(path.cwnd_av),
            off: None,
        };
        Ok((*pid, token))
    }
}
