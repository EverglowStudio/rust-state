//! Drive two independent panes from one mailbox. Reply order is deliberately reversed.
use rust_state::{Context, Feature, Input, TaskId, TestStore};
use std::num::NonZeroUsize;

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Default, PartialEq)]
struct Panes {
    tasks: [Option<TaskId>; 2],
    values: [u32; 2],
}

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy)]
enum Edit {
    Load(usize),
    Cancel(usize),
}

// Capture borrows this command before transferring it to the driver.
#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(PartialEq)]
struct Fetch(usize);

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq)]
struct Loaded {
    pane: usize,
    at_ms: u64,
}

impl Feature for Panes {
    type ExpectedReply = usize;
    fn expected(work: &Fetch) -> usize {
        work.0
    }
    const SCHEMA: &'static str = "panes/v1";
    type Intent = Edit;
    type Reply = (usize, u32);
    type Work = Fetch;
    type View = [u32; 2];
    type Fact = Loaded;
    type Metric = usize;

    fn view(&self) -> Self::View {
        self.values
    }

    fn accepts(
        &self,
        id: TaskId,
        expected: &Self::ExpectedReply,
        &(pane, _): &Self::Reply,
    ) -> bool {
        *expected == pane && self.tasks.get(pane) == Some(&Some(id))
    }

    fn reduce(&mut self, input: &Input<Edit, Self::Reply>, cx: &mut Context<Fetch, Loaded>) {
        match *input {
            Input::Send(Edit::Load(pane)) => {
                cx.run_latest(&mut self.tasks[pane], Fetch(pane));
            }
            Input::Send(Edit::Cancel(pane)) => cx.cancel_slot(&mut self.tasks[pane]),
            Input::Receive {
                reply: (pane, value),
                ..
            } => {
                self.tasks[pane] = None;
                self.values[pane] = value;
                cx.fact(Loaded {
                    pane,
                    at_ms: cx.now_ms(),
                });
            }
        }
    }

    fn metrics(
        &self,
        _: &Input<Edit, Self::Reply>,
        step: &rust_state::Step<Fetch, Loaded>,
    ) -> Vec<usize> {
        // Only the pane index leaves the feature. Replies and timestamps stay local.
        step.facts.iter().map(|loaded| loaded.pane).collect()
    }
}

#[test]
fn replacing_one_pane_never_retires_a_sibling_or_accepts_its_reply() {
    let recording = TestStore::record(
        Panes::default(),
        [0, 0],
        // Leave room for more assertions. The limit is an upper bound.
        NonZeroUsize::new(16).unwrap(),
        |s| {
            let old = s.send(Edit::Load(0), |e| {
                e.run_latest(|p| &mut p.tasks[0], Fetch(0))
            });
            let left = s.send(Edit::Load(0), |e| {
                e.run_latest(|p| &mut p.tasks[0], Fetch(0))
            });
            let right = s.send(Edit::Load(1), |e| {
                e.run_latest(|p| &mut p.tasks[1], Fetch(1))
            });
            s.late(old, (0, 8));
            s.invalid_reply(left, (1, 9));
            s.advance_ms(60);
            s.receive(right, (1, 23), |e| {
                e.state.tasks[1] = None;
                e.state.values[1] = 23;
                e.view[1] = 23;
                assert_eq!(e.now_ms(), 60);
                e.fact(Loaded { pane: 1, at_ms: 60 });
                e.metric(1);
            });
            s.send(Edit::Cancel(0), |e| e.cancel_slot(|p| &mut p.tasks[0]));
            s.send(Edit::Cancel(0), |_| {});
            s.late(left, (0, 37));
        },
    );
    assert_eq!(recording.checkpoint_seq(), 0);
    assert_eq!(recording.steps(), 9);
    assert_eq!(recording.metrics().collect::<Vec<_>>(), [(6, &1)]);
    assert_eq!(recording.replay().unwrap().values, [0, 23]);
}

#[test]
#[should_panic(expected = "tasks.active: unfinished tasks (1)")]
fn recording_cannot_bypass_exhaustive_completion() {
    TestStore::record(Panes::default(), [0, 0], NonZeroUsize::MIN, |s| {
        s.send(Edit::Load(1), |e| {
            e.run_latest(|p| &mut p.tasks[1], Fetch(1))
        });
    });
}

#[test]
#[should_panic(expected = "step 2 metrics[0]: unexpected")]
fn recording_never_fills_in_an_omitted_expectation() {
    TestStore::record(Panes::default(), [0, 0], NonZeroUsize::MIN, |s| {
        let id = s.send(Edit::Load(0), |e| {
            e.run_latest(|p| &mut p.tasks[0], Fetch(0))
        });
        s.receive(id, (0, 0), |e| {
            e.state.tasks[0] = None;
            e.fact(Loaded { pane: 0, at_ms: 0 });
        });
    });
}

#[test]
#[should_panic(expected = "step 1 cancel_slot: expected an occupied slot")]
fn expecting_cancellation_cannot_pass_as_a_noop() {
    let mut test = TestStore::new(Panes::default(), [0, 0]);
    test.send(Edit::Cancel(0), |e| e.cancel_slot(|p| &mut p.tasks[0]));
    test.finish();
}

#[test]
#[should_panic(expected = "step 2 recording limit exceeded")]
fn a_recorded_test_must_retain_every_step() {
    TestStore::record(Panes::default(), [0, 0], NonZeroUsize::MIN, |s| {
        s.send(Edit::Cancel(0), |_| {});
        s.send(Edit::Cancel(1), |_| {});
    });
}

/// The same feature can also run on a real mailbox and use a synthetic QA tape.
#[cfg(all(feature = "runtime", feature = "qa", not(target_arch = "wasm32")))]
#[tokio::test]
async fn live_panes_cancel_one_load_and_report_the_other_only_once() {
    use futures_util::StreamExt;
    use rust_state::Engine;
    use tokio::sync::oneshot;

    let (held, left) = oneshot::channel();
    let (ready, right) = oneshot::channel();
    let mut calls = [Some(left), Some(right)];
    let fetch = move |Fetch(pane): Fetch| {
        let reply = calls[pane].take().unwrap();
        async move { (pane, reply.await.unwrap()) }
    };
    let engine = Engine::record(
        Panes::default(),
        fetch,
        rust_state::QaMode::Full,
        rust_state::QaLimits::new(
            NonZeroUsize::new(4).unwrap(),
            NonZeroUsize::new(65536).unwrap(),
        ),
    )
    .unwrap();
    engine.enable_metrics(true);
    let mut fast = engine.updates();
    let mut slow = engine.updates();
    assert_eq!(fast.next().await.unwrap().unwrap().view, [0, 0]);

    engine.dispatch(Edit::Load(0)).await.unwrap();
    engine.dispatch(Edit::Load(1)).await.unwrap();
    engine.dispatch(Edit::Cancel(0)).await.unwrap();
    ready.send(23).unwrap();
    let visible = fast.next().await.unwrap().unwrap();
    assert_eq!(visible.view, [0, 23]);
    assert_eq!(slow.next().await.unwrap().unwrap(), visible);
    assert_eq!(engine.drain_metrics().events, [1]);

    let recording = engine.finish_recording().await.unwrap().unwrap();
    assert!(held.is_closed());
    assert!(fast.next().await.is_none());
    assert!(slow.next().await.is_none());
    assert_eq!(recording.replay().unwrap().values, visible.view);
    assert_eq!(
        recording
            .full_oracle()
            .unwrap()
            .metrics()
            .collect::<Vec<_>>(),
        [(4, &1)]
    );
    assert!(engine.drain_metrics().events.is_empty());
}
