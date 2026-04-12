use itertools::Itertools;

use crate::{scheduler::DataToken, Error};

/// A frame scheduler that redundantly sends frames of one specific stream on
/// every available path.
///
/// # Purpose
///
/// `RedundantStream` is designed to improve the delivery latency and reliability
/// of a single high-priority stream by transmitting its frames simultaneously on
/// multiple paths.  For every `DataToken::Stream` that is already queued on any
/// path and that belongs to the configured `stream_id`, the scheduler inserts an
/// identical token at the **front** of the data queue of the *fastest other
/// path* (measured by smoothed RTT).
///
/// # Selection of the target path
///
/// Paths are ranked by their smoothed RTT (ascending).  For each token the
/// scheduler looks for the fastest path that is *different* from the path the
/// token is already queued on.  With three or more paths the fastest path is
/// always preferred, regardless of which path carries the original token.
///
/// # Preconditions
///
/// * The scheduler only makes sense with `DataToken::Stream` tokens that carry
///   an explicit `off` and `len` (i.e. tokens produced by frame schedulers that
///   specify the exact byte range to be sent, not wildcard tokens).
/// * Non-stream tokens (`DataToken::Dgram`) and tokens for other stream IDs are
///   ignored.
///
/// # Limitations
///
/// The scheduler does not check whether the destination path has sufficient
/// congestion-window space (`cwnd_av`).  It is the responsibility of the
/// surrounding send logic to drop tokens that cannot be sent.
#[derive(Debug)]
pub struct RedundantStream {
    stream_id: Option<u64>,
}

impl RedundantStream {
    /// Create a new `RedundantStream` scheduler that duplicates frames of
    /// `stream_id` to the fastest other path.
    pub fn new(stream_id: u64) -> Self {
        Self {
            stream_id: Some(stream_id),
        }
    }
}

impl super::FrameScheduler for RedundantStream {
    fn schedule(
        &mut self, state: &mut crate::scheduler::MPConnState,
    ) -> crate::Result<()> {
        let target_stream_id = self.stream_id.ok_or(Error::Done)?;

        // Collect all tokens that belong to the target stream, together with
        // the path they currently live on.  We snapshot them here so that we
        // can borrow `state.paths` mutably below.
        let tokens: Vec<_> = state
            .paths
            .iter()
            .flat_map(|(pid, p)| {
                p.data_queue
                    .iter()
                    .filter(|t| {
                        if let DataToken::Stream { sid, .. } = t {
                            sid.map_or(false, |s| s == target_stream_id)
                        } else {
                            false
                        }
                    })
                    .map(move |t| (*pid, t.clone()))
            })
            .collect();

        // Build a path ordering by ascending RTT so we can quickly find the
        // fastest path that differs from the token's source path.
        let ordered_pids: Vec<_> = state
            .paths
            .iter()
            .sorted_by_key(|(_, p)| p.rtt)
            .map(|(pid, _)| *pid)
            .collect();

        for (src_pid, token) in tokens {
            // Find the fastest path that is not the source path.
            let send_pid = ordered_pids
                .iter()
                .find(|ordered_pid| **ordered_pid != src_pid);

            if let Some(send_pid) = send_pid {
                // Reconstruct the token, preserving sid/off/len and resetting
                // epoch to 0 so the send logic treats it as a fresh frame.
                let dup_token = match token {
                    DataToken::Stream { sid, len, off, .. } => {
                        // The filter above guarantees sid == Some(target_stream_id).
                        let Some(sid) = sid else { continue };
                        DataToken::Stream {
                            sid: Some(sid),
                            len,
                            off,
                            epoch: 0,
                        }
                    },
                    // Dgram tokens are excluded by the filter above; this arm
                    // is here only for exhaustiveness.
                    DataToken::Dgram { id, .. } => {
                        DataToken::Dgram { id, epoch: 0 }
                    },
                };
                state
                    .paths
                    .get_mut(send_pid)
                    .unwrap()
                    .data_queue
                    .push_front(dup_token);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::scheduler::{DataToken, FrameScheduler, MPConnState, MPPath};

    use super::*;

    // ── Helpers ──────────────────────────────────────────────────────────────

    fn make_stream_token(sid: u64, off: u64, len: usize) -> DataToken {
        DataToken::Stream {
            sid: Some(sid),
            len: Some(len),
            off: Some(off),
            epoch: 1,
        }
    }

    /// Build a minimal MPConnState backed by an established Pipe, then clear
    /// the paths map so individual tests can insert their own MPPath stubs.
    fn make_state(pipe: &mut crate::testing::Pipe) -> MPConnState<'_> {
        let mut state = MPConnState::new(&mut pipe.client);
        state.paths.clear();
        state
    }

    fn make_path(id: usize, rtt_ms: u64) -> MPPath<'static> {
        let mut p = MPPath::default();
        p.id = id;
        p.rtt = Duration::from_millis(rtt_ms);
        p.cwnd_av = 10_000;
        p
    }

    // ── Basic correctness ─────────────────────────────────────────────────────

    /// When all data queues are empty the scheduler does nothing.
    #[test]
    fn test_no_tokens_returns_ok() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        state.paths.insert(0, make_path(0, 10));
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        assert_eq!(state.paths[&0].data_queue.len(), 0);
        assert_eq!(state.paths[&1].data_queue.len(), 0);
    }

    /// A token for a stream OTHER than the target is not duplicated.
    #[test]
    fn test_wrong_stream_not_duplicated() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(99, 0, 10)); // stream 99, not 0
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        assert_eq!(state.paths[&1].data_queue.len(), 0);
        assert_eq!(state.paths[&0].data_queue.len(), 1);
    }

    /// A token for the target stream on one path is duplicated to the other path,
    /// preserving sid, off, and len while resetting epoch to 0.
    #[test]
    fn test_token_is_duplicated_to_other_path() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(0, 0, 10));
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // The token must have been pushed to the front of p1.
        assert_eq!(state.paths[&1].data_queue.len(), 1);
        assert_eq!(
            state.paths[&1].data_queue[0],
            DataToken::Stream {
                sid: Some(0),
                len: Some(10),
                off: Some(0),
                epoch: 0,
            }
        );
        // The original token on p0 is untouched.
        assert_eq!(state.paths[&0].data_queue.len(), 1);
    }

    /// The byte offset is preserved in the duplicate token.
    #[test]
    fn test_offset_is_preserved_in_duplicate() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(0, 1400, 1200));
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        scheduler.schedule(&mut state).unwrap();

        assert_eq!(
            state.paths[&1].data_queue[0],
            DataToken::Stream {
                sid: Some(0),
                len: Some(1200),
                off: Some(1400),
                epoch: 0,
            }
        );
    }

    // ── Path selection ────────────────────────────────────────────────────────

    /// The duplicate goes to the path with the LOWEST RTT different from the
    /// source path.
    #[test]
    fn test_duplicate_goes_to_fastest_path() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        // Three paths: p2 is fastest (10 ms), p0 is medium (50 ms), p1 is slowest (100 ms).
        // Token lives on the slowest path (p1).
        let mut p1 = make_path(1, 100);
        p1.data_queue.push_back(make_stream_token(0, 0, 10));

        state.paths.insert(0, make_path(0, 50));
        state.paths.insert(1, p1);
        state.paths.insert(2, make_path(2, 10));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // p2 (RTT 10 ms) is the fastest OTHER path → it receives the copy.
        assert_eq!(
            state.paths[&2].data_queue.len(),
            1,
            "fastest path should receive the duplicate"
        );
        assert_eq!(state.paths[&0].data_queue.len(), 0);
        assert_eq!(state.paths[&1].data_queue.len(), 1); // original unchanged
    }

    /// When the token is already on the fastest path, the duplicate goes to the
    /// next-fastest path (first different one in RTT-sorted order).
    #[test]
    fn test_duplicate_skips_source_path() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        // p0 is fastest, p1 is slowest. Token is already on p0.
        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(0, 0, 10));
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 100));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // p0 is the source, so the copy must go to p1 (only other option).
        assert_eq!(state.paths[&1].data_queue.len(), 1);
        assert_eq!(state.paths[&0].data_queue.len(), 1); // original unchanged
    }

    /// With only one path there is no destination for a duplicate; nothing
    /// changes.
    #[test]
    fn test_single_path_no_duplication() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(0, 0, 10));
        state.paths.insert(0, p0);

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        assert_eq!(state.paths[&0].data_queue.len(), 1);
    }

    // ── Multiple tokens ───────────────────────────────────────────────────────

    /// Multiple contiguous tokens on one path are each duplicated individually.
    #[test]
    fn test_multiple_tokens_all_duplicated() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(0, 0, 5));
        p0.data_queue.push_back(make_stream_token(0, 5, 5));
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // Both tokens must appear on p1.
        assert_eq!(state.paths[&1].data_queue.len(), 2);
    }

    /// When tokens for the target stream live on multiple paths, each one is
    /// independently duplicated to the fastest other path.
    #[test]
    fn test_tokens_on_multiple_source_paths_are_duplicated() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        // Three paths.  p0 (10 ms) and p1 (50 ms) each hold one token;
        // p2 (100 ms) is empty.
        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(0, 0, 5));

        let mut p1 = make_path(1, 50);
        p1.data_queue.push_back(make_stream_token(0, 5, 5));

        state.paths.insert(0, p0);
        state.paths.insert(1, p1);
        state.paths.insert(2, make_path(2, 100));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // Token from p1 (50 ms) → fastest other = p0 (10 ms).
        // Token from p0 (10 ms) → fastest other ≠ p0, so p1 (50 ms).
        // p2 should receive nothing.
        let p0_extra = state.paths[&0].data_queue.len() - 1; // original token counts
        let p1_extra = state.paths[&1].data_queue.len() - 1;
        let p2_len = state.paths[&2].data_queue.len();

        assert_eq!(p0_extra, 1, "p0 should receive the duplicate from p1");
        assert_eq!(p1_extra, 1, "p1 should receive the duplicate from p0");
        assert_eq!(p2_len, 0, "p2 should receive no duplicate");
    }

    // ── Ignored token kinds ───────────────────────────────────────────────────

    /// Datagram tokens in the queue are not duplicated.
    #[test]
    fn test_dgram_tokens_ignored() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(DataToken::Dgram {
            id: Some(0),
            epoch: 1,
        });
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // Dgram is not a stream token → nothing duplicated.
        assert_eq!(state.paths[&1].data_queue.len(), 0);
    }

    /// Tokens for the target stream co-exist with tokens for other streams;
    /// only the target-stream tokens are duplicated.
    #[test]
    fn test_only_target_stream_tokens_duplicated() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(make_stream_token(0, 0, 10)); // target
        p0.data_queue.push_back(make_stream_token(4, 0, 10)); // other stream
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        assert_eq!(scheduler.schedule(&mut state), Ok(()));

        // Only one token (stream 0) should be duplicated.
        assert_eq!(state.paths[&1].data_queue.len(), 1);
        assert_eq!(
            state.paths[&1].data_queue[0],
            DataToken::Stream {
                sid: Some(0),
                len: Some(10),
                off: Some(0),
                epoch: 0,
            }
        );
    }

    // ── Epoch reset ───────────────────────────────────────────────────────────

    /// The duplicate token always has epoch 0, even when the original has a
    /// non-zero epoch.
    #[test]
    fn test_epoch_is_reset_to_zero() {
        let mut pipe = crate::testing::Pipe::new().unwrap();
        pipe.handshake().unwrap();
        let mut state = make_state(&mut pipe);

        let mut p0 = make_path(0, 10);
        p0.data_queue.push_back(DataToken::Stream {
            sid: Some(0),
            len: Some(10),
            off: Some(0),
            epoch: 3, // non-zero epoch
        });
        state.paths.insert(0, p0);
        state.paths.insert(1, make_path(1, 20));

        let mut scheduler = RedundantStream::new(0);
        scheduler.schedule(&mut state).unwrap();

        match state.paths[&1].data_queue[0] {
            DataToken::Stream { epoch, .. } => {
                assert_eq!(epoch, 0, "duplicate token epoch must be reset to 0")
            },
            _ => panic!("expected Stream token"),
        }
    }
}
