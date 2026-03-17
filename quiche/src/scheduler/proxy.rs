use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};

use crate::{
    frame::{self, Frame},
    packet,
    path::StreamData,
    Connection, Error, Type,
};

#[derive(Debug)]
pub struct Proxy {
    idle_timeout: Duration,
    flow_path: HashMap<u64, usize>,
}

impl Default for Proxy {
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_millis(100),
            flow_path: HashMap::new(),
        }
    }
}

impl super::FrameScheduler for Proxy {
    fn schedule(&mut self, conn: &mut Connection) -> crate::Result<()> {
        let mut cf_generator = super::ControlFrameConstructor::new(conn);

        super::process_lost_frames(conn, packet::Epoch::Application);

        let all_pids: Vec<_> = conn
            .paths
            .iter()
            // .filter(|(pid, p)| p.active())
            .map(|(pid, _)| pid)
            .collect();

        let is_closing = conn.local_error().is_some();

        let mut common_control_frames: VecDeque<Frame> = VecDeque::new();

        // Gather all control frames
        for pid in &all_pids {
            cf_generator.switch_path(); // Reset all path-related fields

            let pkt_type = match conn.write_pkt_type(*pid) {
                Ok(v) => v,
                Err(e) if e == Error::Done => {
                    debug!("[pid={pid}] no need to write a packet, proceed with Short");
                    Type::Short
                },
                Err(e) => {
                    error!("[pid={pid}] no need to write a packet: {e}");
                    // empty frame and stream queue?
                    continue;
                },
            };

            let epoch = pkt_type.to_epoch().expect("to_epoch");
            if epoch != packet::Epoch::Application {
                debug!("[pid={pid}] called for pkt_type {pkt_type:?} and epoch {epoch:?}, continue");
                // Only schedule on paths where we send 1-RTT packets; until then multipath is not
                // enabled and we do not need to schedule anything!
                continue;
            }

            while let Some(frame) = cf_generator.get(conn, *pid, pkt_type, epoch)
            {
                common_control_frames.push_back(frame);
            }
        }

        // Send control frames on all paths
        for pid in &all_pids {
            let pkt_type = match conn.write_pkt_type(*pid) {
                Ok(v) => v,
                Err(e) if e == Error::Done => Type::Short,
                Err(_) => continue,
            };

            let epoch = pkt_type.to_epoch().expect("to_epoch");

            if epoch != packet::Epoch::Application {
                // Only schedule on paths where we send 1-RTT packets; until then multipath is not
                // enabled and we do not need to schedule anything!
                continue;
            }

            let path = conn.paths.get(*pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );

            let mut path_control_frames: VecDeque<Frame> =
                common_control_frames.clone();
            let path_active = path.active();

            let idle_timeout = path
                .recovery
                .last_sent_of_ack_eliciting_pkt()
                .map(|s| {
                    self.idle_timeout.saturating_sub(s.elapsed())
                        == Duration::ZERO
                })
                .unwrap_or(false);
            if idle_timeout {
                // PING frame must fit
                // Only do this if pto_count is 0?
                trace!(
                    "[{pid}] Ping since last sent {} ms ago",
                    path.recovery
                        .last_sent_of_ack_eliciting_pkt()
                        .unwrap()
                        .elapsed()
                        .as_millis()
                );
                path_control_frames.push_front(Frame::Ping);
            }

            while let Some(frame) =
                cf_generator.get_path_specific(conn, *pid, pkt_type, epoch)
            {
                path_control_frames.push_front(frame);
            }

            let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();
            //TODO: schedule stream data stuff as well, with congestion control in mind!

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

            // TODO: also handle STREAM frames

            let path = conn.paths.get_mut(*pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );
            path.frame_sched_buf = Some(path_control_frames);
            path.stream_sched_buf = Some(stream_sched_buf);
        }

        // TODO: how are loss probes handled?
        // TODO: while reading from the TUN interface, the packet could be classified (by flow or just by priority)
        // and written to a particular queue

        let next_dgram_len = conn.dgram_send_queue.peek_front_len();
        if is_closing || next_dgram_len.is_none() {
            // log::trace!("PreferPath: dgram_send_queue={dgram_send_queue_len}");
            return Ok(());
        }

        // Usual overhead: 40 = 21 (QUIC header) + 3 (packet number) + 16 (crypto overhead)
        let min_cwnd = next_dgram_len.unwrap() + 21 + 4 + 16 + 10;

        let av_pids = {
            let mut v: Vec<_> = conn
                .paths
                .iter()
                .filter(|(_, p)| {
                    p.active()
                        && p.recovery.cwnd_available() >= min_cwnd
                        && p.recovery.pto_count == 0
                })
                .map(|(pid, p)| {
                    (pid, p.recovery.rtt(), p.recovery.cwnd_available())
                })
                .collect();
            v.sort_by_key(|(_, rtt, _)| *rtt);
            v
        };

        let mut av_cwnds: HashMap<usize, _> =
            av_pids.iter().map(|(pid, _, cwnd)| (*pid, *cwnd)).collect();

        // Schedule flows to path to not send some packet on another pat
        // let mut flow_dgrams = HashMap::new();
        // for (flow_id, dgram_id) in conn.dgram_send_queue.queue_byte_sizes().iter() {
        //     flow_dgrams.entry(*flow_id).or_insert_with(|| Vec::new()).push(*dgram_id);
        // }

        for e in conn.dgram_send_queue.iter() {
            let mut distribute = false;
            if let Some(pid) = self.flow_path.get(&e.flow) {
                if let Some(av_cwnd) = av_cwnds.get_mut(pid) {
                    if e.data.len() < *av_cwnd {
                        let frame = StreamData::Dgram { id: Some(e.id) };
                        conn.paths
                            .get_mut(*pid)
                            .unwrap()
                            .stream_sched_buf
                            .get_or_insert(VecDeque::new())
                            .push_back(frame);
                        *av_cwnd -= e.data.len();
                    } else if e.queued_at.elapsed() > Duration::from_millis(100) {
                        distribute = true;
                    }
                    // else: try to schedule it to this flow in the next scheduler iteration
                } else {
                    // else: path is not available right now (cwnd full/pto)
                    if e.queued_at.elapsed() > Duration::from_millis(100) {
                        distribute = true;
                    }
                }
            } else {
                distribute = true;
            }

            if distribute {
                for (pid, _, _) in av_pids.iter() {
                    let av_cwnd = av_cwnds.get_mut(pid).unwrap();
                    if e.data.len() < *av_cwnd {
                        let frame = StreamData::Dgram { id: Some(e.id) };
                        conn.paths
                            .get_mut(*pid)
                            .unwrap()
                            .stream_sched_buf
                            .get_or_insert(VecDeque::new())
                            .push_back(frame);
                        *av_cwnd -= e.data.len();
                        self.flow_path.insert(e.flow, *pid);
                    }
                }
            }
        }

        // TODO: how to shift traffic to better performing paths?

        // TODO: are loss probes handled correctly?

        Ok(())
    }
}
