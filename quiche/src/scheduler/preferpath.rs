use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use crate::{
    frame::{self, Frame},
    packet,
    path::StreamData,
    Connection, Error, Type,
};

#[derive(Debug)]
pub struct PreferPath {
    pub prefer_pid: usize,
    idle_timeout: Duration,
    start_dgram_id: u64,
}

impl Default for PreferPath {
    fn default() -> Self {
        Self {
            prefer_pid: 1,
            idle_timeout: Duration::from_millis(100),
            start_dgram_id: 0,
        }
    }
}

impl super::FrameScheduler for PreferPath {
    fn schedule(&mut self, conn: &mut Connection) -> crate::Result<()> {
        let now = Instant::now();

        let mut cf_generator = super::ControlFrameConstructor::new(conn);

        super::process_lost_frames(conn, packet::Epoch::Application);

        let all_pids: Vec<_> = conn
            .paths
            .iter()
            // .filter(|(pid, p)| p.active())
            .map(|(pid, _)| pid)
            .collect();

        let preferred_pid = self.prefer_pid;

        let dgrams_early_retrans =
            self.get_dgrams_early_retransmit(conn, preferred_pid, now);
        if let Some(StreamData::Dgram { id: Some(id) }) =
            dgrams_early_retrans.last()
        {
            trace!(
                "Early retransmit of dgrams {}->{id}: {:?}",
                self.start_dgram_id,
                dgrams_early_retrans
            );
            self.start_dgram_id = *id;
        }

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

            // let path = conn.paths.get(*pid).expect(
            //     "failed to get mutable best path after deriving scheduling decision",
            // );
            //TODO: for some reason only tries to schedule some frames??
            //What about congestion control?
            //println!("trying to get frames to schedule now!");
            while let Some(frame) = cf_generator.get(conn, *pid, pkt_type, epoch)
            {
                // TODO: save and send control frames on all paths (frames which are not )
                //println!("I am trying to schedule a frame: {:?}", frame);
                //TODO: only check frames that are congestion controlled
                //cwnd_check
                // let frame_size = frame.wire_len();
                // TODO: look at cwnd
                //TODO: ignore when acks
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

            let mut stream_sched_buf: VecDeque<StreamData> =
                if pid != &preferred_pid {
                    VecDeque::from(dgrams_early_retrans.clone())
                } else {
                    VecDeque::new()
                };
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

        let next_dgram_len = conn.dgram_send_queue.peek_front_len();
        if is_closing || next_dgram_len.is_none() {
            // log::trace!("PreferPath: dgram_send_queue={dgram_send_queue_len}");
            return Ok(());
        }

        // Usual overhead: 40 = 21 (QUIC header) + 3 (packet number) + 16 (crypto overhead)
        let next_dgram_len = next_dgram_len.unwrap();
        let min_cwnd = next_dgram_len + 21 + 4 + 16 + 10;

        let alt_pid = conn
            .paths
            .iter()
            .filter(|(pid, p)| {
                pid != &preferred_pid
                    && p.active()
                    && p.recovery.cwnd_available() >= min_cwnd
            })
            .min_by_key(|(_, p)| p.recovery.rtt())
            .map(|(pid, p)| (pid, p.recovery.rtt()));

        let use_preferred = if let Ok(p) = conn.paths.get(preferred_pid) {
            let timeout = p.recovery.rtt()
                + p.recovery.rttvar() * 4
                + p.recovery.max_ack_delay;
            let oldest_unacked_send_time = p.recovery.sent
                [packet::Epoch::Application]
                .iter()
                .find(|s| s.ack_eliciting && s.time_acked.is_none())
                .map(|s| s.time_sent);
            let timed_out = if let Some(time_sent) = oldest_unacked_send_time {
                (now - time_sent) >= timeout
            } else {
                false
            };
            let rtt_acceptable = alt_pid
                .map(|(_, rtt)| p.recovery.rtt() <= rtt * 10)
                .unwrap_or(true);

            let decision = p.active()
                && p.recovery.cwnd_available() >= min_cwnd
                // && (p.recovery.pto_count == 0 || p.recovery.cwnd_available() == usize::MAX)
                // Do I need the check cwnd_available == MAX?
                && p.recovery.pto_count == 0
                && !timed_out
                && rtt_acceptable;

            trace!("use_preferred [{preferred_pid}] {decision}: active={} && cwnd_needed={}>{} && pto={} && rtt_ok={rtt_acceptable} ({}/{:?} ms) && timed_out={} (sent {} ms ago, timeout {} ms])",
                    p.active(), p.recovery.cwnd_available(), min_cwnd, p.recovery.pto_count, p.recovery.rtt().as_millis(), alt_pid.map(|(_, rtt)| rtt.as_millis()), timed_out, (now - oldest_unacked_send_time.unwrap_or(now)).as_millis(), timeout.as_millis());
            decision
        } else {
            false
        };

        // TODO: schedule loss probes
        let send_pid = if use_preferred {
            Some(preferred_pid)
        } else {
            alt_pid.map(|(pid, _)| pid)
        };

        if let Some(send_pid) = send_pid {
            let path = conn.paths.get_mut(send_pid).expect(
                "failed to get mutable best path after deriving scheduling decision",
            );

            //Push DGRAM Frames
            // let max_dgram_len = conn.dgram_max_writable_len();
            // let dgrams_to_emit = max_dgram_len.is_some();
            // let stream_to_emit = conn.streams.has_flushable();

            //TODO: think //about when to //send datagrams
            // if do_dgram && path_active && !is_closing {

            let mut stream_sched_buf = path
                .stream_sched_buf
                .take()
                .unwrap_or_else(|| VecDeque::new());
            for _ in 0..conn.dgram_send_queue.len() {
                let frame = StreamData::Dgram { id: None };
                stream_sched_buf.push_back(frame);
            }
            path.stream_sched_buf = Some(stream_sched_buf);
        } else {
            warn!("Not picking path to send queued datagrams on");
        }

        Ok(())
    }
}

impl PreferPath {
    // Find datagrams that are in-flight on the preferred path and that are not ACKed in time
    // on another path. Remember to update `conn.scheduler.pp_state.start_dgram_id`.
    fn get_dgrams_early_retransmit(
        &self, conn: &Connection, pid: usize, now: Instant,
    ) -> Vec<StreamData> {
        if let Ok(p) = conn.paths.get(pid) {
            let timeout = p.recovery.rtt()
                + p.recovery.rttvar() * 4
                + p.recovery.max_ack_delay;
            let start_dgram_id = self.start_dgram_id;
            p.recovery.sent[packet::Epoch::Application]
                .iter()
                .take_while(|s| s.time_sent < (now - timeout))
                .filter(|s| s.ack_eliciting && s.time_acked.is_none())
                .flat_map(|s| {
                    s.frames.iter().filter_map(|f| {
                        if let Frame::DatagramHeader { id, .. } = f {
                            Some(id)
                        } else {
                            None
                        }
                    })
                })
                .filter_map(|id| id.filter(|id| id > &start_dgram_id))
                .map(|id| StreamData::Dgram { id: Some(id) })
                .collect()
        } else {
            Vec::new()
        }
    }
}
