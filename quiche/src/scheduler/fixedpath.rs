use std::collections::HashMap;

use itertools::Itertools;
use crate::packet::{self, Epoch};


#[derive(Debug, Default)]
pub struct FixedPath {
    stream_mapping: HashMap<u64, usize>,
}

impl super::FrameScheduler for FixedPath {
    fn schedule(&mut self, conn: &mut crate::Connection) -> crate::Result<()> {
        // TODO: handle control frames

        let mut map_path_streams: HashMap<usize, Vec<u64>> = conn
            .paths
            .iter()
            .filter(|(path_id, p)| {
                log::trace!(
                    "path={} rtt={} cwnd={}/{} active={}, pto={}, lost_queued={}",
                    path_id,
                    p.recovery.rtt().as_millis(),
                    p.recovery.cwnd_available(),
                    p.recovery.cwnd(),
                    p.active(),
                    p.recovery.pto_count,
                    !p.recovery.lost[Epoch::Application].is_empty(),
                );
                p.active()
                // && p.recovery.cwnd_available() >= 0
                // Don't send on PTOed paths unless loss probes are queued (that will be reinjected by send_single)
                && !path_has_pto(conn, *path_id)
            })
            .map(|(path_id, _)| (path_id, vec![]))
            .collect();

        // get all streams and process them round-robin; assign L * 5 or so per stream
        let stream_ids: Vec<u64> = conn.streams.get_stream_sizes().keys().copied().collect();
        let mappings = stream_ids.iter()
            .map(|stream_id| (*stream_id, self.stream_mapping.get(stream_id).copied()))
            .sorted_by_key(|(_, path)| *path)
            .chunk_by(|(_, path)| *path);
        

        for (path, chunk) in &mappings {
            // let stream_ids : Vec<_> = chunk.collect();
            match path {
                Some(path_id) => {
                    let mut path_stream_ids : Vec<u64> = chunk.into_iter().map(|(stream_id, _)| stream_id).collect();
                    match map_path_streams.get_mut(&path_id) {
                        // Process already assigned streams
                        Some(path_streams) => {
                            path_streams.append(&mut path_stream_ids);
                        }
                        // Process new streams that are yet unassigned
                        None => {
                            let path_max_streams = map_path_streams
                                .iter()
                                .max_by_key(|(_, stream_ids)| stream_ids.len());
                            for (path_id, stream_ids) in map_path_streams
                                .iter_mut()
                                .sorted_by_key(|(_, stream_ids)| stream_ids.len()) {
                                    todo!()
                                }
                        },
                    }
                },
                None => todo!(),
            } 
        }


        Ok(())
    }
}

fn path_has_pto(conn: &crate::Connection, pid: usize) -> bool {
    conn.paths.get(pid).unwrap().recovery.pto_count > 0
}