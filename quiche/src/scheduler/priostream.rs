#[derive(Debug, Default)]
pub struct PrioStream {
    stream_id: Option<u64>,
}

impl PrioStream {
    fn new(stream_id: u64) -> Self {
        Self {
            stream_id: Some(stream_id),
        }
    }
}

impl super::FrameScheduler for PrioStream {
    fn schedule(
        &mut self, state: &mut crate::scheduler::MPConnState,
    ) -> crate::Result<()> {
        if self.stream_id.is_none() {
            return Ok(());
        }
        let stream_id = self.stream_id.unwrap();

        for (pid, p) in state.paths.iter() {
            todo!()
            // p.recovery.sent[packet::Epoch::Application]
            //     .iter()
        }

        Ok(())
    }
}
