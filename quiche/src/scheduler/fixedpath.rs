use std::collections::HashMap;

use itertools::Itertools;

#[allow(dead_code)]
#[derive(Debug, Default)]
pub struct FixedPath {
    stream_mapping: HashMap<u64, usize>,
}

impl super::FrameScheduler for FixedPath {
    fn schedule(
        &mut self, state: &mut crate::scheduler::MPConnState,
    ) -> crate::Result<()> {
        // TODO: handle control frames

        let mut map_path_streams: HashMap<usize, Vec<u64>> = state
            .paths
            .iter()
            .filter(|(_path_id, p)| p.pto_count() == 0)
            .map(|(path_id, _)| (*path_id, vec![]))
            .collect();

        // get all streams and process them round-robin; assign L * 5 or so per stream
        let mappings = state
            .streams
            .keys()
            .map(|stream_id| {
                (*stream_id, self.stream_mapping.get(stream_id).copied())
            })
            .sorted_by_key(|(_, path)| *path)
            .chunk_by(|(_, path)| *path);

        for (path, chunk) in &mappings {
            // let stream_ids : Vec<_> = chunk.collect();
            match path {
                Some(path_id) => {
                    let mut path_stream_ids: Vec<u64> = chunk
                        .into_iter()
                        .map(|(stream_id, _)| stream_id)
                        .collect();
                    match map_path_streams.get_mut(&path_id) {
                        // Process already assigned streams
                        Some(path_streams) => {
                            path_streams.append(&mut path_stream_ids);
                        },
                        // Process new streams that are yet unassigned
                        None => {
                            let _path_max_streams = map_path_streams
                                .iter()
                                .max_by_key(|(_, stream_ids)| stream_ids.len());
                            for (_path_id, _stream_ids) in map_path_streams
                                .iter_mut()
                                .sorted_by_key(|(_, stream_ids)| stream_ids.len())
                            {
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

#[allow(dead_code)]
fn path_has_pto(conn: &crate::Connection, pid: usize) -> bool {
    conn.paths.get(pid).unwrap().recovery.pto_count > 0
}
