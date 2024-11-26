use std::net::SocketAddr;

use crate::{Connection, PathStatus, SendInstructions};

#[derive(Debug, Default)]
pub struct State {
    prev_path: usize,
}

fn packet_get_best_data_path<'a>(
    conn: &mut Connection, consider_unavailable: bool, consider_full_cwnd: bool,
) -> Option<usize> {
    // let mut consider_standby = false; // TODO: implement
    let av_paths: Vec<_> = conn
            .paths
            .iter()
            .filter(|(path_id, p)| {
                trace!("RR({}, {}): P{} status={:?} active={} ({:?} {:?} {}) cwnd={}/{} pto_count={}",
                    consider_unavailable, consider_full_cwnd,
                    path_id, p.status(),
                    p.active(),
                    "?", "?", p.active_dcid_seq.is_some(),
                    p.recovery.cwnd_available(), p.recovery.cwnd(), p.recovery.pto_count);

                if !consider_unavailable && p.status() != PathStatus::Available {
                    return false;
                }
                if !consider_full_cwnd && p.recovery.cwnd_available() == 0 {
                    return false;
                }
                p.active()
            })
            .collect();

    if av_paths.is_empty() {
        trace!("RR: no path for stream data available");
        return None;
    }
    let (path_id, path) = av_paths
        .iter()
        .find(|(path_id, _)| *path_id > conn.scheduler.rr_state.prev_path)
        .unwrap_or(&av_paths[0]);
    conn.scheduler.rr_state.prev_path = *path_id;
    trace!(
        "RR: select P{} ({} av_paths), {} -> {}",
        path_id,
        av_paths.len(),
        path.local_addr(),
        path.peer_addr()
    );
    return Some(*path_id);
}

fn packet_get_best_ack_path<'a>(conn: &'a Connection) -> Option<usize> {
    // When using multiple packet number spaces, let's force ACK_MP sending
    // on their corresponding paths.
    if conn.is_multipath_enabled() {
        if let Some(pid) = conn
            .pkt_num_spaces
            .spaces
            .application_data_space_ids()
            .find_map(|seq| {
                conn.pkt_num_spaces
                    .is_ready(crate::packet::Epoch::Application, Some(seq))
                    .then(|| {
                        conn.ids.get_scid(seq).ok().and_then(|e| {
                            e.path_id.and_then(|pid| {
                                conn.paths.get(pid).ok().and_then(|p| {
                                    (p.active()
                                        && p.status() == PathStatus::Available)
                                        .then_some(pid)
                                })
                            })
                        })
                    })
                    .flatten()
            })
        {
            trace!("RR: schedule ACKs on path {}", pid);
            return Some(pid);
        }
    }
    // trace!("RR: not scheduling path for ACKs");
    None
}

fn packet_get_sp_fallback<'a>(conn: &'a Connection) -> Option<usize> {
    // Get a path for single-path connections
    if let Some((pid, _p)) = conn.paths.get_active_with_pid() {
        trace!("RR: SP fallback: path {}", pid);
        Some(pid)
    } else {
        trace!("RR: SP fallback: no path");
        None
    }
}

fn get_best_path<'a>(
    conn: &'a mut Connection,
) -> Option<(SocketAddr, SocketAddr, SendInstructions)> {
    if let Some((pid, p)) = super::get_probing_path(conn) {
        log::debug!("RR probe path {}", pid);
        return Some((p.local_addr(), p.peer_addr(), SendInstructions::all()));
    }

    if !conn.paths.multipath() {
        return super::resolve_pid(conn, packet_get_sp_fallback(conn));
    }

    let dgrams_to_emit = conn.dgram_send_queue.has_pending();
    let stream_to_emit = conn.streams.has_flushable();
    let scheduled_pid = if dgrams_to_emit || stream_to_emit {
        packet_get_best_data_path(conn, false, false)
    } else {
        packet_get_best_ack_path(conn)
    }
    .or_else(|| packet_get_best_data_path(conn, false, true));

    super::resolve_pid(conn, scheduled_pid)
}

pub static ROUNDROBIN_PACKET: super::SchedulerFn =
    super::SchedulerFn::Packet(get_best_path);
