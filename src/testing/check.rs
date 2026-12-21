use crate::{Feature, Step, Store, TaskId};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

/// A read-only view of the post-step obligations, including admission credentials.
pub struct TaskSnapshot<'a, S: Feature> {
    pub last: TaskId,
    pub active: &'a BTreeSet<TaskId>,
    pub draining: &'a BTreeSet<TaskId>,
    pub expected: &'a BTreeMap<TaskId, S::ExpectedReply>,
}

/// Return only a static property path. Private values and IDs stay out of diagnostics.
pub type Check<S> = fn(
    &S,
    TaskSnapshot<'_, S>,
    &Step<<S as Feature>::Work, <S as Feature>::Fact>,
) -> Result<(), &'static str>;

/// The common validation point for scripts, scenarios, generation and replay.
pub fn check<S: Feature>(
    store: &Store<S>,
    step: &Step<S::Work, S::Fact>,
    property: Option<Check<S>>,
) -> Result<(), &'static str> {
    store.check()?;
    if step.seq != store.sequence() {
        return Err("step.seq");
    }
    if let Some(property) = property {
        property(
            store.state(),
            TaskSnapshot {
                last: store.tasks.last,
                active: store.pending(),
                draining: store.draining(),
                expected: &store.expected,
            },
            step,
        )?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Location {
    pub schema: &'static str,
    pub phase: &'static str,
    pub seq: u64,
}

impl Location {
    pub(crate) fn of<S: Feature>(store: &Store<S>) -> Self {
        Self {
            schema: S::SCHEMA,
            phase: match (store.pending().is_empty(), store.draining().is_empty()) {
                (true, true) => "idle",
                (true, false) => "draining",
                (false, true) => "active",
                (false, false) => "active+draining",
            },
            seq: store.sequence(),
        }
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "schema {} phase {} step {}",
            self.schema, self.phase, self.seq
        )
    }
}

pub(crate) fn declared(actual: &BTreeSet<TaskId>, expected: &[TaskId]) -> bool {
    actual.len() == expected.len() && actual == &expected.iter().copied().collect()
}

#[derive(Default)]
pub(super) struct Ledger {
    pub active: BTreeSet<TaskId>,
    pub draining: BTreeSet<TaskId>,
    pub last: TaskId,
    pub finished: bool,
}

impl Ledger {
    #[track_caller]
    pub fn verify<S: Feature>(
        &self,
        store: &Store<S>,
        step: &Step<S::Work, S::Fact>,
        property: Option<Check<S>>,
    ) {
        let at = Location::of(store);
        assert!(store.tasks.last == self.last, "{at} tasks.last: mismatch");
        assert!(
            store.pending() == &self.active,
            "{at} tasks.active: mismatch"
        );
        assert!(
            store.draining() == &self.draining,
            "{at} tasks.draining: mismatch"
        );
        if let Err(path) = check(store, step, property) {
            panic!("{at} {path}: invariant");
        }
    }

    #[track_caller]
    pub fn finish<S: Feature>(&mut self, store: &Store<S>, active: &[TaskId], draining: &[TaskId]) {
        self.finished = true;
        let at = Location::of(store);
        assert!(
            declared(store.draining(), draining),
            "{at} tasks.draining: unfinished cleanup"
        );
        assert!(
            declared(store.pending(), active),
            "{at} tasks.active: unfinished tasks ({})",
            store.pending().len()
        );
        if let Err(path) = store.check() {
            panic!("{at} {path}: invariant");
        }
    }
}

impl Drop for Ledger {
    fn drop(&mut self) {
        if !self.finished && !std::thread::panicking() {
            panic!("test script dropped without finish() or finish_prefix()");
        }
    }
}
