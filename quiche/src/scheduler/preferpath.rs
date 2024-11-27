use std::{collections::VecDeque, time};

use crate::{frame::{self, Frame}, packet, path::{Path, StreamData}, Connection, PathStatus, SendInstructions};

#[derive(Debug)]
pub struct State {
    prefer_pid: usize,
}

impl Default for State {
    fn default() -> Self {
        Self { prefer_pid: 1 }
    }
}

pub fn derive_scheduling_decision(
    conn: &mut Connection, _now: time::Instant,
) -> crate::Result<()> {
    let mut cf_generator = super::ControlFrameConstructor::new(conn);

    super::process_lost_frames(conn, packet::Epoch::Application);

    let all_pids: Vec<_> = conn
        .paths
        .iter()
        // .filter(|(pid, p)| p.active())
        .map(|(pid, _)| pid)
        .collect();

    let is_closing = conn.local_error().is_some();

    // Schedule control frames
    for pid in all_pids {
        cf_generator.switch_path(); // Reset all path-related fields

        //TODO: for some reason we are stuck in the handshake epoch
        let pkt_type = match conn.write_pkt_type(pid) {
            Ok(v) => v,
            Err(e) => {
                debug!("[pid={pid}] no need to write a packet: {e}");
                // empty frame and stream queue?
                continue
            },
        };

        let epoch = pkt_type.to_epoch().expect("to_epoch");
        if pkt_type != packet::Type::Short || epoch != packet::Epoch::Application {
            info!("[pid={pid}] called for pkt_type {pkt_type:?} and epoch {epoch:?}, continue");
            // Only schedule on paths where we send 1-RTT packets; until then multipath is not
            // enabled and we do not need to schedule anything!
            continue;
        }

        let path = conn.paths.get(pid).expect(
            "failed to get mutable best path after deriving scheduling decision",
        );
        let path_active = path.active();

        let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();

        while let Some(frame) = cf_generator.get_path_specific(conn, pid, pkt_type, epoch) {
            frame_sched_buf.push_back(frame);
        }

        //TODO: for some reason only tries to schedule some frames??
        //What about congestion control?
        //println!("trying to get frames to schedule now!");
        while let Some(frame) = cf_generator.get(conn, pid, pkt_type, epoch) {
            // TODO: save and send control frames on all paths (frames which are not )
            //println!("I am trying to schedule a frame: {:?}", frame);
            //TODO: only check frames that are congestion controlled
            //cwnd_check
            let frame_size = frame.wire_len();
            // TODO: look at cwnd
            //TODO: ignore when acks
            frame_sched_buf.push_back(frame);
        }

        let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();
        //TODO: schedule stream data stuff as well, with congestion control in mind!

        // Push Crypto Frames: is not called as far as I can see
        let crypto_space = conn.pkt_num_spaces.crypto.get_mut(epoch);
        if crypto_space.crypto_stream.is_flushable() && path_active && !is_closing {
            let len = frame::MAX_CRYPTO_OVERHEAD; //TODO: change to something that makes sense
            let frame = StreamData::Crypto { len };
            stream_sched_buf.push_back(frame);
            debug!("Pushed crypto frame");
        }

        // TODO: also handle STREAM frames
        let path = conn.paths.get_mut(pid).expect(
            "failed to get mutable best path after deriving scheduling decision",
        );
        path.frame_sched_buf = Some(frame_sched_buf);
        path.stream_sched_buf = Some(stream_sched_buf);
    }

    let next_dgram_len = conn.dgram_send_queue.peek_front_len();
    let dgram_send_queue_len = conn.dgram_send_queue.len();

    // TODO: how are loss probes handled?

    if is_closing || next_dgram_len.is_none() {
        log::trace!("PreferPath: dgram_send_queue={dgram_send_queue_len}");
        return Ok(());
    }

    // Usual overhead: 40 = 21 (QUIC header) + 3 (packet number) + 16 (crypto overhead)
    let next_dgram_len = next_dgram_len.unwrap();
    let min_cwnd = next_dgram_len + 21 + 4 + 16 + 10;

    log::trace!("PreferPath: dgram_send_queue={dgram_send_queue_len}, min_cwnd={min_cwnd}");

    let preferred_pid = conn.scheduler.pp_state.prefer_pid;

    let use_preferred = if let Ok(p) = conn.paths.get(preferred_pid) {
        // Preferred path is available
        p.active()
            && p.recovery.cwnd_available() >= min_cwnd
            // && (p.recovery.pto_count == 0 || p.recovery.cwnd_available() == usize::MAX)
            // Do I need the check cwnd_available == MAX?
            && p.recovery.pto_count == 0
    } else {
        false
    };

    let send_pid = if use_preferred {
        Some(preferred_pid)
    } else {
        conn
            .paths
            .iter()
            .filter(|(pid, p)| pid != &preferred_pid
                && p.active()
                && p.recovery.cwnd_available() >= min_cwnd)
            .min_by_key(|(_, p)| p.recovery.rtt())
            .map(|(pid, _)| pid)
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
        let dgram_send_queue_len = conn.dgram_send_queue.len();
        let frame = StreamData::Dgram { num: dgram_send_queue_len };
        trace!("[{send_pid}] Schedule dgram {frame:?}");

        let mut stream_sched_buf = path.stream_sched_buf.take().unwrap_or_else(|| VecDeque::new());
        stream_sched_buf.push_back(frame);
        path.stream_sched_buf = Some(stream_sched_buf);
    } else {
        warn!("Not picking path to send datagrams on");
    }

    Ok(())
}

pub static FRAME: super::SchedulerFn = super::SchedulerFn::Frame(derive_scheduling_decision);