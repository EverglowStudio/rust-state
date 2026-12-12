use super::{Admission, Effect, Feature, Input, Store, TaskId};
use std::fmt::Debug;

/// Write the expected UI and telemetry independently of the production mapper.
pub struct Expected<W, F, V, M> {
    pub effects: Vec<Effect<W>>,
    pub facts: Vec<F>,
    pub view: V,
    pub metrics: Vec<M>,
}

impl<W, F, V: Default, M> Default for Expected<W, F, V, M> {
    fn default() -> Self {
        Self {
            effects: vec![],
            facts: vec![],
            view: V::default(),
            metrics: vec![],
        }
    }
}

type ExpectedOf<S> = Expected<
    <S as Feature>::Work,
    <S as Feature>::Fact,
    <S as Feature>::View,
    <S as Feature>::Metric,
>;

/// Exhaustive deterministic assertions. No task runs until the test supplies a reply.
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
    S::View: Debug + PartialEq,
    S::Metric: Debug + PartialEq,
{
    pub fn new(state: S) -> Self {
        Self {
            store: Store::new(state),
            finished: false,
            now_ms: 0,
        }
    }

    pub fn advance_ms(&mut self, delta: u64) {
        self.now_ms = self.now_ms.checked_add(delta).expect("test clock overflow");
    }

    #[track_caller]
    pub fn send(
        &mut self,
        intent: S::Intent,
        change: impl FnOnce(&mut S),
        expected: ExpectedOf<S>,
    ) {
        self.check(Input::Send(intent), Admission::Applied, change, expected);
    }

    #[track_caller]
    pub fn receive(
        &mut self,
        id: TaskId,
        reply: S::Reply,
        change: impl FnOnce(&mut S),
        expected: ExpectedOf<S>,
    ) {
        self.check(
            Input::Receive { id, reply },
            Admission::Applied,
            change,
            expected,
        );
    }

    #[track_caller]
    pub fn late(&mut self, id: TaskId, reply: S::Reply) {
        self.unchanged(id, reply, Admission::Stale);
    }

    #[track_caller]
    pub fn reject(&mut self, id: TaskId, reply: S::Reply, reason: Admission) {
        assert!(matches!(
            reason,
            Admission::UnknownTask | Admission::InvalidReply
        ));
        self.unchanged(id, reply, reason);
    }

    #[track_caller]
    fn unchanged(&mut self, id: TaskId, reply: S::Reply, reason: Admission) {
        let active = self.store.pending().clone();
        let expected = Expected {
            effects: vec![],
            facts: vec![],
            view: self.store.state().view(),
            metrics: vec![],
        };
        self.check(Input::Receive { id, reply }, reason, |_| {}, expected);
        assert_eq!(self.store.pending(), &active, "rejection consumed a task");
    }

    #[track_caller]
    fn check(
        &mut self,
        input: Input<S::Intent, S::Reply>,
        admission: Admission,
        change: impl FnOnce(&mut S),
        expected: ExpectedOf<S>,
    ) {
        let mut state = self.store.state().clone();
        change(&mut state);
        let tx = self.store.dispatch_at(self.now_ms, input);
        let step = tx.step;
        let seq = step.seq;
        assert_eq!(step.admission, admission, "step {seq} admission");
        assert_eq!(self.store.state(), &state, "step {seq} state");
        assert_eq!(step.effects, expected.effects, "step {seq} effects");
        assert_eq!(step.facts, expected.facts, "step {seq} facts");
        assert_eq!(tx.view, expected.view, "step {seq} view");
        assert_eq!(tx.metrics, expected.metrics, "step {seq} metrics");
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
