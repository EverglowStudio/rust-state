//! A manual clock delivers the timer's reply without sleeping.
use autosave_consumer::{Draft, SaveRequested, WaitMs};
use rust_state::{Effect, Input, Store};

fn main() {
    let mut store = Store::new(Draft::default());
    let edit = store.send(8);
    let [Effect::Run { id, work }] = edit.step.effects.as_slice() else {
        panic!("expected one timer");
    };
    let WaitMs(delay) = *work;
    let now = edit.step.time_ms + u64::from(delay);
    let done = store.dispatch_at(now, Input::Receive { id: *id, reply: () });

    assert_eq!(done.view, 8);
    let [SaveRequested { revision, idle_ms }] = done.step.facts.as_slice() else {
        panic!("expected one save request");
    };
    assert_eq!((*revision, *idle_ms), (8, 300));
    assert!(store.pending().is_empty());
    println!("save requested for revision {revision} after {idle_ms} ms");
}
