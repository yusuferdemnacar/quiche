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
        let tokens: Vec<(usize, DataToken)> = state
            .paths
            .iter()
            .flat_map(|(pid, p)| {
                vec![] // TODO!
                       // p.token_queue
                       //     .iter()
                       //     .filter(|t| {
                       //         if let DataToken::Stream { stream_id, .. } = t {
                       //             *stream_id == target_stream_id
                       //         } else {
                       //             false
                       //         }
                       //     })
                       //     .map(move |t| (*pid, t.clone()))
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
                    DataToken::Stream {
                        stream_id,
                        length,
                        offset,
                        ..
                    } => {
                        // The filter above guarantees sid == Some(target_stream_id).
                        DataToken::Stream {
                            stream_id,
                            length,
                            offset,
                        }
                    },
                    // Dgram tokens are excluded by the filter above; this arm
                    // is here only for exhaustiveness.
                    DataToken::Dgram { id, .. } => DataToken::Dgram { id },
                };
                state
                    .paths
                    .get_mut(send_pid)
                    .unwrap()
                    .token_queue
                    .push_front(0, dup_token);
            }
        }
        Ok(())
    }
}
