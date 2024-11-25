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
    ControlFrameConstructor, MultipathScheduler, SchedulingDecisions,
    StreamScheduler,
};

///
#[derive(Debug, Default)]
pub struct DupScheduler {}

impl StreamScheduler for DupScheduler {
    fn derive_scheduling_decision(
        &mut self, conn: &mut Connection, _now: time::Instant,
    ) -> crate::Result<()> {
        let mut ordered_paths: Vec<(usize, usize, Duration)> = conn
            .paths
            .iter()
            .map(|p| (p.0, p.1.recovery.cwnd_available(), p.1.recovery.rtt()))
            .collect();
        ordered_paths.sort_by(|p1, p2| p1.2.partial_cmp(&p2.2).unwrap());
        //ordered_paths.reverse(); //leave best path at the back

        let mut cf_generator = ControlFrameConstructor::new(conn);

        let (pid, mut cwnd, _) = match ordered_paths.pop() {
            Some(v) => v,
            None => return Err(crate::Error::Done),
        };
        let pkt_type = conn.write_pkt_type(pid)?;
        let epoch = pkt_type.to_epoch()?;

        if pkt_type != packet::Type::Short {
            return Ok(());
        }

        super::process_lost_frames(conn, epoch);

        let is_closing = conn.local_error().is_some();
        let path = conn
            .paths
            .get_mut(pid)
            .expect("failed to get mutable path reference");
        let path_active = path.active();

        let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();
        let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();

        while let Some(frame) =
            cf_generator.get_next_control_frame(conn, pid, pkt_type, epoch)
        {
            let frame_size = frame.wire_len();
            if cwnd > frame_size {
                cwnd -= frame_size;
                frame_sched_buf.push_back(frame);
            } else {
                break;
            }
        }

        let crypto_space = conn.pkt_num_spaces.crypto.get_mut(epoch);
        if crypto_space.crypto_stream.is_flushable() && path_active && !is_closing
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

        if do_dgram && path_active && !is_closing {
            let num = conn.dgram_send_queue.len();
            let frame = StreamData::Dgram { num };
            stream_sched_buf.push_back(frame);
        }

        let mut stream_sizes = conn.streams.get_stream_sizes();

        //Push streams
        'outer: for (_prio, (noninc_queue, inc_queue)) in &conn.streams.flushable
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
                    (stream_size - send_len as u64, stream_off + send_len as u64),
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
                    (stream_size - send_len as u64, stream_off + send_len as u64),
                );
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
