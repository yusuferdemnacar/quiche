use std::time::Instant;

use crate::{Error, frame, scheduler::DataToken};

#[derive(Debug, Default)]
pub struct PrioStream {
    stream_id: Option<u64>,
}

impl PrioStream {
    pub fn new(stream_id: u64) -> Self {
        Self {
            stream_id: Some(stream_id),
        }
    }
}

impl super::FrameScheduler for PrioStream {
    fn schedule(
        &mut self, state: &mut crate::scheduler::MPConnState,
    ) -> crate::Result<()> {
        let target_stream_id = self.stream_id.ok_or(Error::Done)?;

        // let mut need_reinject: Vec<_> = state.paths.iter()
        //     .flat_map(|(pid, p)| {
        //         let now = Instant::now();
        //         p.inflight()
        //             .filter(|f| {
        //                 match &f.frame {
        //                     frame::Frame::StreamHeader { stream_id, .. } if target_stream_id == *stream_id => true,
        //                     _ => false,
        //                 }
        //             })
        //             // .filter(|f| {
        //             //     trace!("PrioStream: matched {:?}", f.frame);
        //             //     true
        //             // })
        //             .filter(|f| f.time_sent + p.rtt + p.rttvar*4 > now)
        //             .map(|f| {
        //                 match f.frame {
        //                     frame::Frame::StreamHeader { stream_id, offset, length, .. } =>
        //                         DataToken::Stream {
        //                             sid: Some(stream_id),
        //                             len: Some(length),
        //                             off: Some(offset),
        //                             epoch: 0
        //                         },
        //                     _ => unreachable!(),
        //                 }
        //             })
        //             //.map(|f| (*pid, f))
        //     }).collect();

       // Need to make sure that reinjected frames are only reinjected once

        // state.paths.iter()
        //     .flat_map(|(pid, p)| {
        //         need_reinject.retain(|f| {
                    
        //         });
        //     });

        // for (pid, tokens) in reinject {
        //     for  

        //     trace!("PrioStream: reinject {tokens:?}");
        //     let p = state.paths.get_mut(&pid).unwrap();
        //     for token in tokens.into_iter().rev() {
        //         p.data_queue.push_front(token);
        //     }
        // }
        Ok(())
    }
}
