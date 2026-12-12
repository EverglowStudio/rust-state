//! A host with a manual clock. A real timer would deliver the same task ID at expiry.
use autosave_consumer::{Draft, SaveRequested, WaitMs};
use rust_state_core::{Effect, Input, Store};

fn main() {
    let mut store = Store::new(Draft::default());
    let edited = store.dispatch_at(120, Input::Send(8));
    let [Effect::Run { id, work }] = edited.step.effects.as_slice() else {
        panic!("expected one timer");
    };
    let WaitMs(delay) = work;
    let now_ms = edited.step.time_ms + u64::from(*delay);
    let expired = store.dispatch_at(now_ms, Input::Receive { id: *id, reply: () });
    let [SaveRequested { revision, idle_ms }] = expired.step.facts.as_slice() else {
        panic!("expected one save request");
    };
    assert_eq!((*revision, *idle_ms), (8, 300));
    assert!(store.pending().is_empty());
    println!("save requested for revision {revision} after {idle_ms} ms");
}
