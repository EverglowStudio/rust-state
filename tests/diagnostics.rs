use rust_state::{Context, Expected, Feature, Input, Step, TaskId, TestStore};
use std::panic::catch_unwind;

// No Debug implementation on any business type, including the state and view.
#[derive(Clone, Copy, PartialEq)]
struct Private(&'static str);

const BEFORE: Private = Private("synthetic private value before");
const AFTER: Private = Private("synthetic private value after");

impl Feature for Private {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    fn accepts(&self, _: u64, _: &(), _: &Self::Reply) -> bool {
        true
    }
    type Intent = Self;
    type Reply = Self;
    type Work = Self;
    type Fact = Self;
    type View = Self;
    type Metric = Self;
    const SCHEMA: &'static str = "test.private/v1";

    fn view(&self) -> Self {
        *self
    }

    fn reduce(&mut self, input: &Input<Self, Self>, cx: &mut Context<Self, Self>) {
        if let Input::Send(next) = input {
            cx.run(*next);
            cx.fact(*self);
            cx.fact(*next);
            *self = *next;
        }
    }

    fn metrics(&self, _: &Input<Self, Self>, step: &Step<Self, Self>) -> Vec<Self> {
        step.facts.clone()
    }
}

fn expected_update(e: &mut Expected<'_, Private>) -> TaskId {
    let id = e.run(AFTER);
    e.fact(BEFORE);
    e.fact(AFTER);
    e.metric(BEFORE);
    e.metric(AFTER);
    *e.state = AFTER;
    *e.view = AFTER;
    id
}

#[test]
fn all_business_types_can_omit_debug() {
    let mut s = TestStore::new(BEFORE, BEFORE);
    let id = s.send(AFTER, expected_update);
    s.receive(id, BEFORE, |_| {});
    s.finish();
}

#[track_caller]
fn diagnostic(expected: &str, check: fn(&mut Expected<'_, Private>)) {
    let error = catch_unwind(|| {
        let mut s = TestStore::new(BEFORE, BEFORE);
        s.send(AFTER, check);
        s.finish();
    })
    .unwrap_err();
    let message = error
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| error.downcast_ref::<&str>().copied());
    let expected = format!("schema test.private/v1 phase active {expected}");
    assert!(
        message == Some(expected.as_str()),
        "expected only {expected}"
    );
}

#[test]
fn diagnostics_locate_the_output_without_printing_values_or_task_ids() {
    diagnostic("step 1 effects[0]: expected Cancel, got Run", |e| {
        e.cancel(TaskId::MAX);
    });
    diagnostic("step 1 effects[0].work: mismatch", |e| {
        e.run(BEFORE);
    });
    diagnostic("step 1 facts[1]: unexpected", |e| {
        e.run(AFTER);
        e.fact(BEFORE);
    });
    diagnostic("step 1 metrics[1]: mismatch", |e| {
        e.metric(BEFORE);
        e.metric(BEFORE);
    });
    diagnostic("step 1 facts[2]: missing", |e| {
        expected_update(e);
        e.fact(AFTER);
    });
    diagnostic("step 1 state: mismatch", |e| {
        expected_update(e);
        *e.state = BEFORE;
    });
    diagnostic("step 1 view: mismatch", |e| {
        expected_update(e);
        *e.view = BEFORE;
    });
    diagnostic("step 1 tasks.active: unfinished tasks (1)", |e| {
        expected_update(e);
    });
}
