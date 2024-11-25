use std::{
    collections::{HashMap, VecDeque},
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

#[derive(Debug, Default)]
///
pub struct DgramScheduler {
    data_pid: Option<usize>,
    dgram_pid: Option<usize>,
}

impl DgramScheduler {
    ///
    pub fn new(
        data_pid: Option<usize>, dgram_pid: Option<usize>,
    ) -> DgramScheduler {
        DgramScheduler {
            data_pid,
            dgram_pid,
        }
    }

    ///
    pub fn set_dgram_pid(&mut self, pid: usize) {
        self.dgram_pid = Some(pid);
    }

    ///
    pub fn set_data_pid(&mut self, pid: usize) {
        self.data_pid = Some(pid);
    }
}

impl StreamScheduler for DgramScheduler {
    fn derive_scheduling_decision(
        &mut self, conn: &mut Connection, _now: time::Instant,
    ) -> crate::Result<()> {
        let paths: HashMap<usize, usize> = conn
            .paths
            .iter()
            .map(|p| (p.1.recovery.cwnd_available(), p.0))
            .collect();

        let mut cf_generator = ControlFrameConstructor::new(conn);

        // let max_dram_len = conn.dgram_max_writable_len();

        let alt_pid = match paths.iter().map(|p| p.0).max() {
            Some(max_cwnd) if paths.get(max_cwnd).is_some() => {
                paths.get(max_cwnd).unwrap().clone()
            },
            _ => conn.paths.get_active_path_id()?,
        };

        let dgram_pid = match self.dgram_pid {
            Some(pid) => pid,
            None => alt_pid,
        };

        let data_pid = match self.data_pid {
            Some(pid) => pid,
            None => alt_pid,
        };

        let mut dgram_sched_buf: VecDeque<StreamData> = VecDeque::new();

        let dgram_pkt_type = conn.write_pkt_type(dgram_pid)?;
        if dgram_pkt_type == packet::Type::Short {
            let path = conn.paths.get_mut(dgram_pid)?;

            if path.active() && !path.is_closing() {
                let num = conn.dgram_send_queue_len();
                let frame = StreamData::Dgram { num };
                dgram_sched_buf.push_back(frame);
            }
        }

        let data_pkt_type = conn.write_pkt_type(data_pid)?;
        let data_epoch = data_pkt_type.to_epoch()?;

        let mut frame_sched_buf: VecDeque<Frame> = VecDeque::new();
        while let Some(frame) = cf_generator.get_next_control_frame(
            conn,
            data_pid,
            data_pkt_type,
            data_epoch,
        ) {
            frame_sched_buf.push_back(frame);
        }

        let mut stream_sched_buf: VecDeque<StreamData> = VecDeque::new();
        let data_path = conn.paths.get_mut(data_pid)?;

        //crypto frames
        let crypto_space = conn.pkt_num_spaces.crypto.get_mut(data_epoch);

        if crypto_space.crypto_stream.is_flushable()
            && data_path.active()
            && !data_path.is_closing()
        {
            let len = frame::MAX_CRYPTO_OVERHEAD; //TODO: change to something that makes sense
            let frame = StreamData::Crypto { len };
            stream_sched_buf.push_back(frame);
        }

        //Push streams
        let stream_sizes = conn.streams.get_stream_sizes();
        for (_prio, (noninc_queue, inc_queue)) in &conn.streams.flushable {
            for stream in noninc_queue {
                let sid = stream.0;
                let (stream_size, stream_off) = match stream_sizes.get(&sid) {
                    Some(v) => *v,
                    None => continue,
                };

                let token = StreamData::StreamOff {
                    sid,
                    off: stream_off,
                    len: stream_size as usize,
                };
                stream_sched_buf.push_back(token);
                //println!("scheduled to stream queue!");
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

                let token = StreamData::StreamOff {
                    sid,
                    off: stream_off,
                    len: stream_size as usize,
                };
                stream_sched_buf.push_back(token);
            }
        }

        data_path.frame_sched_buf = Some(frame_sched_buf);
        data_path.stream_sched_buf = Some(stream_sched_buf);

        let dgram_path = conn.paths.get_mut(dgram_pid)?;
        if let Some(mut buf) = dgram_path.stream_sched_buf.take() {
            dgram_sched_buf.append(&mut buf);
        }
        dgram_path.stream_sched_buf = Some(dgram_sched_buf);

        Ok(())
    }
}
