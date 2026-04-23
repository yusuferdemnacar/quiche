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

        // Is the stream already created / already done?
        // Not needed for correctness but avoids log messages
        if !state.streams.contains_key(&target_stream_id) {
            return Err(Error::Done);
        }

        let token = DataToken::Stream {
            stream_id: target_stream_id,
            offset: Some(0),
            length: Some(u64::MAX),
        };

        let pids_token_missing: Vec<_> = state
            .paths
            .iter()
            .filter(|(_, path)| {
                path.token_queue
                    .iter_level(0)
                    .map(|mut it| {
                        it.find(|(_, t)| match t {
                            DataToken::Stream {
                                stream_id,
                                offset,
                                length,
                            } => {
                                *stream_id == target_stream_id
                                    && offset.is_some()
                                    && length.is_some()
                            },
                            DataToken::Dgram { .. } => false,
                        })
                        // If no such token on level 0 was found, it needs to be inserted
                        .is_none()
                    })
                    // If level 0 has no tokens, the token needs to be inserted
                    .unwrap_or(true)
            })
            .map(|(pid, _)| *pid)
            .collect();

        if !pids_token_missing.is_empty() {
            trace!("RedundantStream: push token to paths {pids_token_missing:?}");
        }

        for pid in pids_token_missing {
            state.push_back_token(pid, 0, token.clone())?;
        }

        Ok(())
    }
}
