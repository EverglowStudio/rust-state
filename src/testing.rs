use super::{Admission, Effect, Feature, Input, Store, TaskId};
use std::{fmt::Debug, vec::IntoIter};

/// Edit the previous expected state and view, and account for each output in order.
/// The expectations start from the values supplied to [`TestStore::new`].
pub struct Expected<'a, S: Feature> {
    pub state: &'a mut S,
    pub view: &'a mut S::View,
    seq: u64,
    effects: IntoIter<Effect<S::Work>>,
    facts: IntoIter<S::Fact>,
    metrics: IntoIter<S::Metric>,
}

impl<S> Expected<'_, S>
where
    S: Feature,
    S::Work: Debug + PartialEq,
    S::Fact: Debug + PartialEq,
    S::Metric: Debug + PartialEq,
{
    /// Check the next command and capture its ID for a state assertion or a later reply.
    #[track_caller]
    pub fn run(&mut self, work: S::Work) -> TaskId {
        match self.effects.next() {
            Some(Effect::Run { id, work: actual }) => {
                assert_eq!(actual, work, "step {} effects: run", self.seq);
                id
            }
            other => panic!(
                "step {} effects: expected run {work:?}, got {other:?}",
                self.seq
            ),
        }
    }

    #[track_caller]
    pub fn cancel(&mut self, id: TaskId) {
        assert_eq!(
            self.effects.next(),
            Some(Effect::Cancel { id }),
            "step {} effects: cancel",
            self.seq
        );
    }

    #[track_caller]
    pub fn fact(&mut self, fact: S::Fact) {
        assert_eq!(self.facts.next(), Some(fact), "step {} facts", self.seq);
    }

    #[track_caller]
    pub fn metric(&mut self, metric: S::Metric) {
        assert_eq!(
            self.metrics.next(),
            Some(metric),
            "step {} metrics",
            self.seq
        );
    }
}

/// Exhaustive deterministic assertions. No task runs until the test supplies a reply.
/// Return captured IDs from a step to refer to its tasks in subsequent steps.
/// An empty closure asserts unchanged state and view, and no commands, facts or metrics.
#[must_use = "call finish() after asserting all steps"]
pub struct TestStore<S: Feature> {
    store: Store<S>,
    expected_state: S,
    expected_view: S::View,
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
    /// Supply the initial view independently of the feature's projection.
    #[track_caller]
    pub fn new(state: S, expected_view: S::View) -> Self {
        assert_eq!(state.view(), expected_view, "initial view");
        Self {
            store: Store::new(state.clone()),
            expected_state: state,
            expected_view,
            finished: false,
            now_ms: 0,
        }
    }

    pub fn advance_ms(&mut self, delta: u64) {
        self.now_ms = self.now_ms.checked_add(delta).expect("test clock overflow");
    }

    #[track_caller]
    pub fn send<T>(
        &mut self,
        intent: S::Intent,
        expect: impl FnOnce(&mut Expected<'_, S>) -> T,
    ) -> T {
        self.check(Input::Send(intent), Admission::Applied, expect)
    }

    #[track_caller]
    pub fn receive<T>(
        &mut self,
        id: TaskId,
        reply: S::Reply,
        expect: impl FnOnce(&mut Expected<'_, S>) -> T,
    ) -> T {
        self.check(Input::Receive { id, reply }, Admission::Applied, expect)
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
        self.check(Input::Receive { id, reply }, reason, |_| {});
        assert_eq!(self.store.pending(), &active, "rejection consumed a task");
    }

    #[track_caller]
    fn check<T>(
        &mut self,
        input: Input<S::Intent, S::Reply>,
        admission: Admission,
        expect: impl FnOnce(&mut Expected<'_, S>) -> T,
    ) -> T {
        let tx = self.store.dispatch_at(self.now_ms, input);
        let seq = tx.step.seq;
        assert_eq!(tx.step.admission, admission, "step {seq} admission");
        let mut expected = Expected {
            state: &mut self.expected_state,
            view: &mut self.expected_view,
            seq,
            effects: tx.step.effects.into_iter(),
            facts: tx.step.facts.into_iter(),
            metrics: tx.metrics.into_iter(),
        };
        let result = expect(&mut expected);
        assert_eq!(expected.effects.next(), None, "step {seq} effects");
        assert_eq!(expected.facts.next(), None, "step {seq} facts");
        assert_eq!(expected.metrics.next(), None, "step {seq} metrics");
        assert_eq!(self.store.state(), expected.state, "step {seq} state");
        assert_eq!(&tx.view, expected.view, "step {seq} view");
        result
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

impl<S: Feature> Drop for TestStore<S> {
    fn drop(&mut self) {
        if !self.finished && !std::thread::panicking() {
            panic!("TestStore dropped without finish()");
        }
    }
}
