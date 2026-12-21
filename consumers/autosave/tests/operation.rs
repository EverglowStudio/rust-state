use autosave_consumer::SaveRequested;
use rust_state::{Input, Operation, OperationContext, OperationStep, run_operation};
use std::{
    pin::pin,
    task::{Context as PollContext, Poll, Waker},
};

struct Save;

impl Operation for Save {
    type ExpectedReply = u32;
    fn expected(revision: &Self::Work) -> u32 {
        *revision
    }
    fn accepts(&self, _: u64, revision: &u32, reply: &Self::Reply) -> bool {
        revision == reply
    }
    const SCHEMA: &'static str = "autosave.write/v1";
    type Intent = SaveRequested;
    type Reply = u32;
    type Work = u32;
    type Fact = ();
    type Metric = ();
    type Output = u32;

    fn reduce(
        &mut self,
        input: &Input<SaveRequested, u32>,
        _: &mut OperationContext<()>,
    ) -> OperationStep<u32, u32> {
        match input {
            Input::Send(request) => OperationStep::Continue(request.revision),
            Input::Receive { reply, .. } => OperationStep::Finish(*reply),
        }
    }
}

#[test]
fn a_serial_save_guards_both_steps_even_without_metrics() {
    let mut guarded = 0;
    let result = {
        let operation = run_operation(
            Save,
            SaveRequested {
                revision: 8,
                idle_ms: 300,
            },
            Vec::new(),
            |mut writes, revision| async move {
                writes.push(revision);
                Ok((writes, revision))
            },
            || (0, None::<()>),
            |_, _| {
                guarded += 1;
                Ok::<_, ()>(())
            },
            |_, batch, _| {
                assert!(batch.metrics.is_empty());
                Ok(())
            },
        );
        // The in-memory driver is always ready, so one poll runs the whole request.
        pin!(operation).poll(&mut PollContext::from_waker(Waker::noop()))
    };
    assert_eq!(result, Poll::Ready(Ok((8, vec![8]))));
    assert_eq!(guarded, 2);
}
