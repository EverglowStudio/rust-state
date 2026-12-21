use autosave_consumer::SaveRequested;
use rust_state::{Context, Feature, Input, Store, run_operation};
use std::{
    pin::pin,
    task::{Context as PollContext, Poll, Waker},
};

struct Save(Option<u32>);

impl Feature for Save {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    fn accepts(&self, _: u64, _: &(), _: &Self::Reply) -> bool {
        true
    }
    const SCHEMA: &'static str = "autosave.write/v1";
    type Intent = SaveRequested;
    type Reply = u32;
    type Work = u32;
    type Fact = ();
    type Metric = ();
    type View = Option<u32>;

    fn view(&self) -> Self::View {
        self.0
    }

    fn reduce(&mut self, input: &Input<SaveRequested, u32>, cx: &mut Context<u32, ()>) {
        match input {
            Input::Send(request) => {
                cx.run(request.revision);
            }
            Input::Receive { reply, .. } => self.0 = Some(*reply),
        }
    }
}

#[test]
fn a_serial_save_guards_both_steps_even_without_metrics() {
    let mut store = Store::new(Save(None));
    let mut guarded = 0;
    let result = {
        let operation = run_operation(
            SaveRequested {
                revision: 8,
                idle_ms: 300,
            },
            |input| store.dispatch(input),
            Vec::new(),
            |mut writes, revision| async move {
                writes.push(revision);
                Ok((writes, revision))
            },
            |events| {
                assert!(events.is_empty());
                guarded += 1;
                Ok::<_, ()>(())
            },
        );
        // The in-memory driver is always ready, so one poll runs the whole request.
        pin!(operation).poll(&mut PollContext::from_waker(Waker::noop()))
    };
    assert_eq!(result, Poll::Ready(Ok((8, vec![8]))));
    assert_eq!(guarded, 2);
    assert!(store.pending().is_empty());
}
