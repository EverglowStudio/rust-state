use super::{Admission, Effect, Feature, Input, Recording, Step, Store, TaskId};
use std::num::NonZeroUsize;

mod check;
#[cfg(feature = "testing-explore")]
mod explore;
#[cfg(feature = "testing-explore")]
mod scenario;
use check::Ledger;
pub use check::{Check, TaskSnapshot, check};
pub(crate) use check::{Location, declared};
#[cfg(feature = "testing-explore")]
pub use explore::{FailureScript, Scheduled, explore};
#[cfg(feature = "testing-explore")]
pub use scenario::{Fields, Scenario, ScenarioExpected};

struct Outputs<'a, T> {
    seq: Location,
    channel: &'static str,
    values: &'a [T],
    index: usize,
}

impl<'a, T> Outputs<'a, T> {
    fn new(seq: Location, channel: &'static str, values: &'a [T]) -> Self {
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
            panic!("{} {}[{i}]: missing", self.seq, self.channel);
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
            "{} {}[{i}]: mismatch",
            self.seq,
            self.channel
        );
    }

    #[track_caller]
    fn finish(&self) {
        assert!(
            self.index == self.values.len(),
            "{} {}[{}]: unexpected",
            self.seq,
            self.channel,
            self.index
        );
    }
}

impl<W: PartialEq> Outputs<'_, Effect<W>> {
    #[track_caller]
    fn run(&mut self, work: W, ledger: &mut Ledger) -> TaskId {
        let (i, effect) = self.take();
        let seq = self.seq;
        let Effect::Run { id, work: actual } = effect else {
            panic!(
                "{seq} effects[{i}]: expected Run, got {}",
                if matches!(effect, Effect::Notify { .. }) {
                    "Notify"
                } else {
                    "Cancel"
                }
            );
        };
        assert!(*actual == work, "{seq} effects[{i}].work: mismatch");
        ledger.last += 1;
        assert!(
            *id == ledger.last && ledger.active.insert(*id),
            "{seq} tasks.active: invalid allocation"
        );
        *id
    }

    #[track_caller]
    fn cancel(&mut self, id: TaskId, ledger: &mut Ledger) {
        let (i, effect) = self.take();
        let seq = self.seq;
        let Effect::Cancel { id: actual } = effect else {
            panic!(
                "{seq} effects[{i}]: expected Cancel, got {}",
                if matches!(effect, Effect::Notify { .. }) {
                    "Notify"
                } else {
                    "Run"
                }
            );
        };
        assert!(*actual == id, "{seq} effects[{i}].id: mismatch");
        assert!(
            ledger.active.remove(&id),
            "{seq} tasks.active: unexpected cancellation"
        );
    }
}

/// Edit the previous expected state and view, and account for each output in order.
/// The expectations start from the values supplied to [`TestStore::new`].
pub struct Expected<'a, S: Feature, State = S, View = <S as Feature>::View> {
    pub state: &'a mut State,
    pub view: &'a mut View,
    now_ms: u64,
    ledger: &'a mut Ledger,
    effects: Outputs<'a, Effect<S::Work>>,
    facts: Outputs<'a, S::Fact>,
    metrics: Outputs<'a, S::Metric>,
}

impl<'a, S, State, View> Expected<'a, S, State, View>
where
    S: Feature,
    S::Work: PartialEq,
    S::Fact: PartialEq,
    S::Metric: PartialEq,
{
    fn new(
        (state, view): (&'a mut State, &'a mut View),
        ledger: &'a mut Ledger,
        store: &Store<S>,
        input: &Input<S::Intent, S::Reply>,
        step: &'a Step<S::Work, S::Fact>,
        metrics: &'a [S::Metric],
        admission: Admission,
    ) -> Self {
        let seq = Location::of(store);
        assert!(
            step.admission == admission,
            "{seq} admission: expected {admission:?}, got {:?}",
            step.admission
        );
        if let (Admission::Applied, Input::Receive { id, .. }) = (admission, input) {
            assert!(
                ledger.active.remove(id),
                "{seq} tasks.active: unexpected completion"
            );
        }
        Self {
            state,
            view,
            ledger,
            now_ms: store.time_ms(),
            effects: Outputs::new(seq, "effects", &step.effects),
            facts: Outputs::new(seq, "facts", &step.facts),
            metrics: Outputs::new(seq, "metrics", metrics),
        }
    }

    #[track_caller]
    fn finish(&self) {
        self.effects.finish();
        self.facts.finish();
        self.metrics.finish();
    }

    /// Current logical time in the test. No system clock is read.
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Check the next command and capture its ID for a state assertion or a later reply.
    #[track_caller]
    pub fn run(&mut self, work: S::Work) -> TaskId {
        self.effects.run(work, self.ledger)
    }

    #[track_caller]
    pub fn cancel(&mut self, id: TaskId) {
        self.effects.cancel(id, self.ledger);
    }

    #[track_caller]
    pub fn notify(&mut self, work: S::Work) {
        self.effects.check(Effect::Notify { work });
    }

    #[track_caller]
    pub fn drain(&mut self, id: TaskId) {
        self.cancel(id);
        assert!(
            self.ledger.draining.insert(id),
            "{} tasks.draining: duplicate",
            self.effects.seq
        );
    }

    #[track_caller]
    pub fn drained(&mut self, id: TaskId) {
        assert!(
            self.ledger.draining.remove(&id),
            "{} tasks.draining: unknown",
            self.effects.seq
        );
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

impl<S: Feature> Expected<'_, S>
where
    S::Work: PartialEq,
    S::Fact: PartialEq,
    S::Metric: PartialEq,
{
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
            self.effects.cancel(previous, self.ledger);
        }
        let id = self.effects.run(work, self.ledger);
        *slot = Some(id);
        id
    }

    /// Require an occupied slot, assert its cancellation and clear it.
    /// To assert that a repeated cancellation is a no-op, use `|_| {}`.
    #[track_caller]
    pub fn cancel_slot(&mut self, slot: impl FnOnce(&mut S) -> &mut Option<TaskId>) {
        let Some(id) = slot(self.state).take() else {
            panic!(
                "{} cancel_slot: expected an occupied slot",
                self.effects.seq
            );
        };
        self.cancel(id);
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
    ledger: Ledger,
    property: Option<Check<S>>,
    expected_view: S::View,
    recording: Option<(NonZeroUsize, Box<Recording<S>>)>,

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
        assert!(
            state.view() == expected_view,
            "schema {} phase idle step 0 initial view: mismatch",
            S::SCHEMA
        );
        Self {
            store: Store::new(state.clone()),
            expected_state: state,
            ledger: Ledger::default(),
            property: None,
            expected_view,
            recording: None,

            now_ms: 0,
        }
    }

    /// Install the same property used for exploration and replay.
    pub fn with_check(mut self, property: Check<S>) -> Self {
        self.property = Some(property);
        self
    }

    /// Supply the product intent that withdraws a task and starts cleanup.
    #[track_caller]
    pub fn withdraw<T>(
        &mut self,
        id: TaskId,
        intent: S::Intent,
        expect: impl FnOnce(&mut Expected<'_, S>) -> T,
    ) -> T {
        self.send(intent, |e| {
            e.drain(id);
            expect(e)
        })
    }

    /// Supply the product acknowledgement and retire its cleanup obligation.
    #[track_caller]
    pub fn drained<T>(
        &mut self,
        id: TaskId,
        intent: S::Intent,
        expect: impl FnOnce(&mut Expected<'_, S>) -> T,
    ) -> T {
        self.send(intent, |e| {
            e.drained(id);
            expect(e)
        })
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
        self.check(Input::Receive { id, reply }, reason, |_| {});
    }

    #[track_caller]
    fn check<T>(
        &mut self,
        input: Input<S::Intent, S::Reply>,
        admission: Admission,
        expect: impl FnOnce(&mut Expected<'_, S>) -> T,
    ) -> T {
        let tx = self.store.dispatch_at(self.now_ms, input);
        let seq = Location::of(&self.store);
        let mut expected = Expected::new(
            (&mut self.expected_state, &mut self.expected_view),
            &mut self.ledger,
            &self.store,
            &tx.input,
            &tx.step,
            &tx.metrics,
            admission,
        );
        let result = expect(&mut expected);
        expected.finish();
        assert!(
            self.store.state() == expected.state,
            "{seq} state: mismatch"
        );
        assert!(tx.view == *expected.view, "{seq} view: mismatch");
        self.ledger.verify(&self.store, &tx.step, self.property);
        if let Some((limit, tape)) = &mut self.recording {
            assert!(tape.steps() < limit.get(), "{seq} recording limit exceeded");
            tape.append(&self.store, *limit, tx);
        }
        result
    }

    #[track_caller]
    pub fn finish(self) {
        self.finish_prefix(&[], &[]);
    }

    /// Require exactly these active and draining tasks. Duplicate IDs are errors.
    #[track_caller]
    pub fn finish_prefix(mut self, active: &[TaskId], draining: &[TaskId]) {
        self.ledger.finish(&self.store, active, draining);
    }
}
