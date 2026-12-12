use super::{Admission, Effect, Feature, Input, Store, TaskId};
use std::fmt::Debug;

/// Strict test harness. Each call checks the entire state and ordered outputs.
/// No timer, thread, SDK mock or implicit completion is involved.
#[must_use = "call finish() after asserting all steps"]
pub struct TestStore<S> {
    store: Store<S>,
    finished: bool,
    now_ms: u64,
}

impl<S> TestStore<S>
where
    S: Feature + Clone + Debug + PartialEq,
    S::Work: Debug + PartialEq,
    S::Fact: Debug + PartialEq,
{
    pub fn new(state: S) -> Self {
        Self {
            store: Store::new(state),
            finished: false,
            now_ms: 0,
        }
    }

    /// Advance the injected clock. Deliver any due timer explicitly with receive.
    pub fn advance_ms(&mut self, delta: u64) {
        self.now_ms = self.now_ms.checked_add(delta).expect("test clock overflow");
    }

    #[track_caller]
    pub fn send(
        &mut self,
        intent: S::Intent,
        change: impl FnOnce(&mut S),
        effects: impl AsRef<[Effect<S::Work>]>,
        facts: impl AsRef<[S::Fact]>,
    ) {
        self.check(
            Input::Send(intent),
            Admission::Applied,
            change,
            effects.as_ref(),
            facts.as_ref(),
        );
    }

    #[track_caller]
    pub fn receive(
        &mut self,
        id: TaskId,
        reply: S::Reply,
        change: impl FnOnce(&mut S),
        effects: impl AsRef<[Effect<S::Work>]>,
        facts: impl AsRef<[S::Fact]>,
    ) {
        self.check(
            Input::Receive { id, reply },
            Admission::Applied,
            change,
            effects.as_ref(),
            facts.as_ref(),
        );
    }

    /// Explicitly exercise a cancellation race or duplicate delivery.
    #[track_caller]
    pub fn late(&mut self, id: TaskId, reply: S::Reply) {
        assert!(
            (1..=self.store.tasks.last).contains(&id),
            "task was never issued"
        );
        self.check(
            Input::Receive { id, reply },
            Admission::Stale,
            |_| {},
            &[],
            &[],
        );
    }

    #[track_caller]
    pub fn reject(&mut self, id: TaskId, reply: S::Reply, reason: Admission) {
        assert!(matches!(
            reason,
            Admission::UnknownTask | Admission::InvalidReply
        ));
        let active = self.store.pending().clone();
        self.check(Input::Receive { id, reply }, reason, |_| {}, &[], &[]);
        assert_eq!(self.store.pending(), &active, "rejection consumed a task");
    }

    #[track_caller]
    fn check(
        &mut self,
        input: Input<S::Intent, S::Reply>,
        admission: Admission,
        change: impl FnOnce(&mut S),
        effects: &[Effect<S::Work>],
        facts: &[S::Fact],
    ) {
        let mut expected = self.store.state().clone();
        change(&mut expected);
        let step = self.store.dispatch_at(self.now_ms, input);
        let seq = step.seq;
        assert_eq!(step.admission, admission, "step {seq} admission");
        assert_eq!(self.store.state(), &expected, "step {seq} state");
        assert_eq!(step.effects, effects, "step {seq} effects");
        assert_eq!(step.facts, facts, "step {seq} facts");
    }

    #[track_caller]
    pub fn finish(mut self) {
        self.finished = true;
        assert!(
            self.store.pending().is_empty(),
            "unfinished tasks: {:?}",
            self.store.pending()
        );
    }
}

impl<S> Drop for TestStore<S> {
    fn drop(&mut self) {
        if !self.finished && !std::thread::panicking() {
            panic!("TestStore dropped without finish()");
        }
    }
}
