use super::{Check, Expected, Ledger, Location};
use crate::{Admission, Feature, Input, Store, TaskId};
use std::collections::BTreeSet;

/// A per-step manifest of static, public field paths. Every path must be
/// compared to an independent expectation or explicitly omitted once.
pub struct Fields<'a, T> {
    at: Location,
    channel: &'static str,
    actual: Option<&'a T>,
    remaining: BTreeSet<&'static str>,
}

impl<'a, T> Fields<'a, T> {
    fn new(
        at: Location,
        channel: &'static str,
        actual: Option<&'a T>,
        paths: &[&'static str],
    ) -> Self {
        let remaining: BTreeSet<_> = paths.iter().copied().collect();
        assert!(
            remaining.len() == paths.len() && !remaining.contains(""),
            "{at} {channel}: invalid manifest"
        );
        Self {
            at,
            channel,
            actual,
            remaining,
        }
    }

    #[track_caller]
    fn consume(&mut self, field: &'static str) {
        assert!(
            self.remaining.remove(field),
            "{} {}.{field}: unknown or duplicate",
            self.at,
            self.channel
        );
    }

    #[track_caller]
    pub fn field<V: PartialEq>(
        &mut self,
        field: &'static str,
        project: impl FnOnce(&'a T) -> V,
        expected: V,
    ) {
        self.consume(field);
        let actual = self.actual.expect("headless scenarios have no view fields");
        assert!(
            project(actual) == expected,
            "{} {}.{field}: mismatch",
            self.at,
            self.channel
        );
    }

    #[track_caller]
    pub fn omit(&mut self, field: &'static str) {
        self.consume(field);
    }

    #[track_caller]
    fn finish(&self) {
        if let Some(field) = self.remaining.first() {
            panic!("{} {}.{field}: unaccounted", self.at, self.channel);
        }
    }
}

pub type ScenarioExpected<'a, 's, S> =
    Expected<'a, S, Fields<'s, S>, Fields<'s, <S as Feature>::View>>;

/// Select the product fields to cover once, then explicitly account for them
/// at every step. Admission, task transitions and all outputs remain exhaustive.
#[must_use = "call finish() or finish_prefix() after asserting all steps"]
pub struct Scenario<S: Feature> {
    store: Store<S>,
    state_fields: Vec<&'static str>,
    view_fields: Vec<&'static str>,
    ledger: Ledger,
    property: Option<Check<S>>,
}

impl<S: Feature> Scenario<S>
where
    S::Work: PartialEq,
    S::Fact: PartialEq,
    S::Metric: PartialEq,
{
    pub fn new(state: S, state_fields: &[&'static str], view_fields: &[&'static str]) -> Self {
        assert!(
            !view_fields.is_empty(),
            "use Scenario::headless to skip projection"
        );
        let mut scenario = Self::headless(state, state_fields);
        scenario.view_fields = view_fields.to_vec();
        scenario
    }

    /// The view is never constructed. Metrics remain subject to assertions.
    pub fn headless(state: S, state_fields: &[&'static str]) -> Self {
        assert!(!state_fields.is_empty(), "declare at least one state field");
        Self {
            store: Store::new(state),
            state_fields: state_fields.to_vec(),
            view_fields: Vec::new(),
            ledger: Ledger::default(),
            property: None,
        }
    }

    pub fn with_check(mut self, property: Check<S>) -> Self {
        self.property = Some(property);
        self
    }

    #[track_caller]
    pub fn step<T>(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
        admission: Admission,
        expect: impl FnOnce(&mut ScenarioExpected<'_, '_, S>) -> T,
    ) -> T {
        let step = self.store.step_at(time_ms, &input);
        let at = Location::of(&self.store);
        let metrics = if step.admission == Admission::Applied {
            self.store.state().metrics(&input, &step)
        } else {
            Vec::new()
        };
        let view = (!self.view_fields.is_empty()).then(|| self.store.state().view());
        let mut state = Fields::new(at, "state", Some(self.store.state()), &self.state_fields);
        let mut view = Fields::new(at, "view", view.as_ref(), &self.view_fields);
        let mut expected = Expected::new(
            (&mut state, &mut view),
            &mut self.ledger,
            &self.store,
            &input,
            &step,
            &metrics,
            admission,
        );
        let result = expect(&mut expected);
        expected.finish();
        state.finish();
        view.finish();
        self.ledger.verify(&self.store, &step, self.property);
        result
    }

    #[track_caller]
    pub fn finish(self) {
        self.finish_prefix(&[], &[]);
    }

    #[track_caller]
    pub fn finish_prefix(mut self, active: &[TaskId], draining: &[TaskId]) {
        self.ledger.finish(&self.store, active, draining);
    }
}
