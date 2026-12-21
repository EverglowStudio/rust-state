use super::{Admission, Effect, Feature, Input, Recording, Store, TaskId};
use std::{collections::BTreeSet, num::NonZeroUsize};

struct Outputs<'a, T> {
    seq: u64,
    channel: &'static str,
    values: &'a [T],
    index: usize,
}

impl<'a, T> Outputs<'a, T> {
    fn new(seq: u64, channel: &'static str, values: &'a [T]) -> Self {
        Self {
            seq,
            channel,
            values,
            index: 0,
        }
    }

    #[track_caller]
    fn take(&mut self) -> (usize, &'a T) {
        let i = self.index;
        let Some(value) = self.values.get(i) else {
            panic!("step {} {}[{i}]: missing", self.seq, self.channel);
        };
        self.index += 1;
        (i, value)
    }

    #[track_caller]
    fn check(&mut self, expected: T)
    where
        T: PartialEq,
    {
        let (i, actual) = self.take();
        assert!(
            *actual == expected,
            "step {} {}[{i}]: mismatch",
            self.seq,
            self.channel
        );
    }

    #[track_caller]
    fn finish(&self) {
        assert!(
            self.index == self.values.len(),
            "step {} {}[{}]: unexpected",
            self.seq,
            self.channel,
            self.index
        );
    }
}

impl<W: PartialEq> Outputs<'_, Effect<W>> {
    #[track_caller]
    fn run(&mut self, work: W) -> TaskId {
        let (i, effect) = self.take();
        let seq = self.seq;
        let Effect::Run { id, work: actual } = effect else {
            panic!("step {seq} effects[{i}]: expected Run, got Cancel");
        };
        assert!(*actual == work, "step {seq} effects[{i}].work: mismatch");
        *id
    }

    #[track_caller]
    fn cancel(&mut self, id: TaskId) {
        let (i, effect) = self.take();
        let seq = self.seq;
        let Effect::Cancel { id: actual } = effect else {
            panic!("step {seq} effects[{i}]: expected Cancel, got Run");
        };
        assert!(*actual == id, "step {seq} effects[{i}].id: mismatch");
    }
}

/// Edit the previous expected state and view, and account for each output in order.
/// The expectations start from the values supplied to [`TestStore::new`].
pub struct Expected<'a, S: Feature> {
    pub state: &'a mut S,
    pub view: &'a mut S::View,
    now_ms: u64,
    draining: &'a mut BTreeSet<TaskId>,
    effects: Outputs<'a, Effect<S::Work>>,
    facts: Outputs<'a, S::Fact>,
    metrics: Outputs<'a, S::Metric>,
}

impl<S> Expected<'_, S>
where
    S: Feature,
    S::Work: PartialEq,
    S::Fact: PartialEq,
    S::Metric: PartialEq,
{
    /// Current logical time in the test. No system clock is read.
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Check the next command and capture its ID for a state assertion or a later reply.
    #[track_caller]
    pub fn run(&mut self, work: S::Work) -> TaskId {
        self.effects.run(work)
    }

    #[track_caller]
    pub fn cancel(&mut self, id: TaskId) {
        self.effects.cancel(id);
    }

    #[track_caller]
    pub fn notify(&mut self, work: S::Work) {
        self.effects.check(Effect::Notify { work });
    }

    #[track_caller]
    pub fn drain(&mut self, id: TaskId) {
        self.cancel(id);
        assert!(
            self.draining.insert(id),
            "step {} tasks.draining: duplicate",
            self.effects.seq
        );
    }

    #[track_caller]
    pub fn drained(&mut self, id: TaskId) {
        assert!(
            self.draining.remove(&id),
            "step {} tasks.draining: unknown",
            self.effects.seq
        );
    }

    /// Expect a cancellation for an occupied slot, then a run. Update only
    /// the expected slot. Clear it explicitly when asserting a completion.
    #[track_caller]
    pub fn run_latest(
        &mut self,
        slot: impl FnOnce(&mut S) -> &mut Option<TaskId>,
        work: S::Work,
    ) -> TaskId {
        let slot = slot(self.state);
        if let Some(previous) = *slot {
            self.effects.cancel(previous);
        }
        let id = self.effects.run(work);
        *slot = Some(id);
        id
    }

    /// Require an occupied slot, assert its cancellation and clear it.
    /// To assert that a repeated cancellation is a no-op, use `|_| {}`.
    #[track_caller]
    pub fn cancel_slot(&mut self, slot: impl FnOnce(&mut S) -> &mut Option<TaskId>) {
        let Some(id) = slot(self.state).take() else {
            panic!(
                "step {} cancel_slot: expected an occupied slot",
                self.effects.seq
            );
        };
        self.cancel(id);
    }

    #[track_caller]
    pub fn fact(&mut self, fact: S::Fact) {
        self.facts.check(fact);
    }

    #[track_caller]
    pub fn metric(&mut self, metric: S::Metric) {
        self.metrics.check(metric);
    }
}

/// Exhaustive deterministic assertions. No task runs until the test supplies a reply.
/// Return captured IDs from a step to refer to its tasks in subsequent steps.
/// An empty closure asserts unchanged state and view, and no commands, facts or metrics.
/// Diagnostics use zero-based output positions and never print values or task IDs.
#[must_use = "call finish() after asserting all steps"]
pub struct TestStore<S: Feature> {
    store: Store<S>,
    expected_state: S,
    draining: BTreeSet<TaskId>,
    expected_view: S::View,
    recording: Option<(NonZeroUsize, Box<Recording<S>>)>,
    finished: bool,
    now_ms: u64,
}

impl<S> TestStore<S>
where
    S: Feature + Clone + PartialEq,
    S::Work: PartialEq,
    S::Fact: PartialEq,
    S::View: PartialEq,
    S::Metric: PartialEq,
{
    /// Supply the initial view independently of the feature's projection.
    #[track_caller]
    pub fn new(state: S, expected_view: S::View) -> Self {
        assert!(state.view() == expected_view, "initial view: mismatch");
        Self {
            store: Store::new(state.clone()),
            expected_state: state,
            draining: BTreeSet::new(),
            expected_view,
            recording: None,
            finished: false,
            now_ms: 0,
        }
    }

    /// Run an exhaustive test and return its bounded recording. The closure
    /// supplies the same assertions as [`Self::new`]. Completion is checked
    /// automatically. Exceeding `limit` fails the test at the first extra step.
    /// For a rolling window, use [`crate::Recorder`] instead. Record only
    /// synthetic data because the tape retains inputs and state.
    #[track_caller]
    pub fn record(
        state: S,
        expected_view: S::View,
        limit: NonZeroUsize,
        script: impl FnOnce(&mut Self),
    ) -> Recording<S> {
        let mut test = Self::new(state, expected_view);
        test.recording = Some((limit, Box::new(Recording::start(&test.store))));
        script(&mut test);
        let (_, tape) = test.recording.take().unwrap();
        test.finish();
        *tape
    }

    /// Advance the logical clock and return its new value in milliseconds.
    #[track_caller]
    pub fn advance_ms(&mut self, delta: u64) -> u64 {
        self.now_ms = self.now_ms.checked_add(delta).expect("test clock overflow");
        self.now_ms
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

    /// Assert the task already completed or was cancelled.
    #[track_caller]
    pub fn late(&mut self, id: TaskId, reply: S::Reply) {
        self.unchanged(id, reply, Admission::Stale);
    }

    /// Assert this store has never issued the task ID.
    #[track_caller]
    pub fn unknown_task(&mut self, id: TaskId, reply: S::Reply) {
        self.unchanged(id, reply, Admission::UnknownTask);
    }

    /// Assert the feature rejected the reply and the task remains active.
    #[track_caller]
    pub fn invalid_reply(&mut self, id: TaskId, reply: S::Reply) {
        self.unchanged(id, reply, Admission::InvalidReply);
    }

    #[track_caller]
    fn unchanged(&mut self, id: TaskId, reply: S::Reply, reason: Admission) {
        let active = self.store.pending().clone();
        self.check(Input::Receive { id, reply }, reason, |_| {});
        assert!(
            self.store.pending() == &active,
            "step {} tasks.active: mismatch",
            self.store.seq
        );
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
        assert!(
            tx.step.admission == admission,
            "step {seq} admission: expected {admission:?}, got {:?}",
            tx.step.admission
        );
        let mut expected = Expected {
            state: &mut self.expected_state,
            draining: &mut self.draining,
            view: &mut self.expected_view,
            now_ms: self.now_ms,
            effects: Outputs::new(seq, "effects", &tx.step.effects),
            facts: Outputs::new(seq, "facts", &tx.step.facts),
            metrics: Outputs::new(seq, "metrics", &tx.metrics),
        };
        let result = expect(&mut expected);
        expected.effects.finish();
        expected.facts.finish();
        expected.metrics.finish();
        assert!(
            self.store.state() == expected.state,
            "step {seq} state: mismatch"
        );
        assert!(tx.view == *expected.view, "step {seq} view: mismatch");
        assert!(
            self.store.draining() == &self.draining,
            "step {seq} tasks.draining: mismatch"
        );
        if let Err(path) = self.store.check() {
            panic!("step {seq} {path}: invariant");
        }
        if let Some((limit, tape)) = &mut self.recording {
            assert!(
                tape.steps() < limit.get(),
                "step {seq} recording limit exceeded"
            );
            tape.append(&self.store, *limit, tx);
        }
        result
    }

    #[track_caller]
    pub fn finish(mut self) {
        self.finished = true;
        assert!(
            self.store.draining().is_empty(),
            "step {} tasks.draining: unfinished cleanup",
            self.store.seq
        );
        assert!(
            self.store.pending().is_empty(),
            "step {} tasks.active: unfinished tasks ({})",
            self.store.seq,
            self.store.pending().len()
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
