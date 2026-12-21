#![cfg(feature = "runtime")]

use futures_util::FutureExt;
use rust_state::{
    BoxFuture, Calls, Completion, Context, Feature, Input, SendOutsideWasm, Step, TaskId,
};
use std::{
    cell::Cell,
    collections::BTreeMap,
    convert::Infallible,
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;

type Response = Result<String, String>;
type Registry = Arc<Mutex<Calls<Saves, Response>>>;

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone)]
enum Intent {
    Save(u8),
    Withdraw(TaskId),
}

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Saves {
    pending: BTreeMap<u8, TaskId>,
    settled: Vec<(TaskId, Option<bool>)>,
}

thread_local! { static REDUCTIONS: Cell<u64> = const { Cell::new(0) }; }

impl rust_state::CallFeature for Saves {
    fn start(
        &mut self,
        intent: &Intent,
        next: TaskId,
        _: u64,
    ) -> rust_state::CallStart<Self::Work, Self::Fact> {
        use rust_state::CallStart::*;

        REDUCTIONS.set(REDUCTIONS.get() + 1);
        let Intent::Save(key) = *intent else {
            return Invalid;
        };
        if let Some(id) = self.pending.get(&key) {
            Decide(*id)
        } else {
            self.pending.insert(key, next);
            Run(key)
        }
    }
    fn withdrawal(&self, intent: &Intent) -> Option<TaskId> {
        if let Intent::Withdraw(id) = intent {
            Some(*id)
        } else {
            None
        }
    }
    fn end(&mut self, input: &Input<Intent, Self::Reply>, _: u64) -> Option<Self::Fact> {
        REDUCTIONS.set(REDUCTIONS.get() + 1);
        let (id, result) = match *input {
            Input::Send(Intent::Withdraw(id)) => (id, None),
            Input::Receive { id, reply } => (id, Some(reply)),
            _ => return None,
        };
        self.pending.retain(|_, current| *current != id);
        self.settled.push((id, result));
        None
    }
}
impl Feature for Saves {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    fn accepts(&self, _: u64, _: &(), _: &Self::Reply) -> bool {
        true
    }
    const SCHEMA: &'static str = "saves/v1";
    type Intent = Intent;
    type Reply = bool;
    type Work = u8;
    type Fact = TaskId;
    type View = ();
    type Metric = String;

    fn view(&self) {}

    fn reduce(&mut self, input: &Input<Intent, bool>, cx: &mut Context<u8, TaskId>) {
        rust_state::reduce_call(self, input, cx);
    }

    fn metrics(&self, input: &Input<Intent, bool>, step: &Step<u8, TaskId>) -> Vec<Self::Metric> {
        vec![
            match input {
                Input::Send(Intent::Save(_)) if step.facts.is_empty() => "started",
                Input::Send(Intent::Save(_)) => "joined",
                Input::Send(Intent::Withdraw(_)) => "cancelled",
                Input::Receive { .. } => "finished",
            }
            .to_owned(),
        ]
    }
}

fn settle(owner: &Registry, end: Completion<'_, Response>) {
    owner
        .try_lock()
        .expect("callback must run outside lock")
        .settle(end, &mut Response::is_ok, &Intent::Withdraw)
        .unwrap();
}

fn save(
    owner: &Registry,
    key: u8,
    work: impl Future<Output = Response> + SendOutsideWasm + 'static,
) -> BoxFuture<'static, Response> {
    let registry = owner.clone();
    // A prebuilt dependency may reenter this owner on drop. If we join
    // instead of running, leave it outside the lock for the caller to drop.
    let mut work = Some(work);
    let mut report = Some(move |end: Completion<'_, Response>| settle(&registry, end));
    let ticket = owner
        .lock()
        .unwrap()
        .call(
            Intent::Save(key),
            rust_state::CallChoice::<_, Infallible>::Join,
            &mut |_, _| work.take().unwrap(),
            &mut report,
        )
        .unwrap();
    ticket.map_failure(|_| Err("protocol".into()))
}

fn join(owner: &Registry, key: u8) -> BoxFuture<'static, Response> {
    save(owner, key, async { panic!("joined work must not run") })
}

#[test]
fn completion_and_original_error_reach_every_waiter_but_settle_once() {
    for result in [Ok("accepted".to_owned()), Err("server denial".to_owned())] {
        let registry = Registry::default();
        let (send, recv) = oneshot::channel();
        let mut first = save(&registry, 1, async { recv.await.unwrap() });
        assert!(first.as_mut().now_or_never().is_none());
        let second = join(&registry, 1);
        send.send(result.clone()).unwrap();
        assert_eq!(second.now_or_never(), Some(result.clone()));
        assert!(registry.lock().unwrap().is_idle());
        assert_eq!(first.now_or_never(), Some(result.clone()));
        assert_eq!(
            registry.lock().unwrap().store().state().settled,
            [(1, Some(result.is_ok()))]
        );
    }
}

#[test]
fn one_waiter_can_leave_before_poll_and_the_last_drop_releases_the_work() {
    let registry = Registry::default();
    let (send, recv) = oneshot::channel();
    let first = save(&registry, 1, async { recv.await.unwrap() });
    let second = join(&registry, 1);
    drop(first);
    assert!(!send.is_closed());
    assert!(registry.lock().unwrap().store().state().settled.is_empty());
    assert!(second.now_or_never().is_none());
    assert!(send.is_closed());
    let calls = registry.lock().unwrap();
    assert_eq!(calls.store().state().settled, [(1, None)]);
    assert!(calls.is_idle());
}

#[test]
fn dropping_unpolled_dependent_work_can_reenter_the_same_registry() {
    let registry = Registry::default();
    let (send, recv) = oneshot::channel();
    let first = save(&registry, 1, async { recv.await.unwrap() });
    let dependent = save(&registry, 2, first);
    let unused = save(&registry, 3, std::future::pending());
    let joined = save(&registry, 2, unused);
    assert_eq!(
        registry.lock().unwrap().store().state().settled,
        [(3, None)]
    );
    drop(joined);
    drop(dependent);
    assert!(send.is_closed());
    let calls = registry.lock().unwrap();
    assert_eq!(
        calls.store().state().settled,
        [(3, None), (2, None), (1, None)]
    );
    assert!(calls.is_idle());
    assert_eq!(Arc::strong_count(&registry), 1);
}

#[test]
fn a_caller_can_join_between_the_final_poll_and_settlement() {
    let registry = Registry::default();
    let mut late = None;
    let first = registry
        .lock()
        .unwrap()
        .call(
            Intent::Save(1),
            rust_state::CallChoice::<_, Infallible>::Join,
            &mut |_, _| async { Ok("saved".to_owned()) },
            &mut Some(|end: Completion<'_, Response>| {
                late = Some(join(&registry, 1));
                settle(&registry, end);
            }),
        )
        .unwrap();
    let first = first.map_failure(|_| Err("protocol".into()));
    assert_eq!(first.now_or_never(), Some(Ok("saved".to_owned())));
    assert_eq!(late.unwrap().now_or_never(), Some(Ok("saved".to_owned())));
    let calls = registry.lock().unwrap();
    assert!(calls.is_idle());
    assert_eq!(calls.store().state().settled, [(1, Some(true))]);
}

#[test]
fn an_old_caller_cannot_withdraw_a_replacement_with_the_same_id() {
    let registry = Registry::default();
    let old = save(&registry, 1, std::future::pending());
    *registry.lock().unwrap() = Calls::default();
    let new = save(&registry, 1, async { Ok("new".to_owned()) });
    drop(old);
    assert!(!registry.lock().unwrap().is_idle());
    assert_eq!(new.now_or_never(), Some(Ok("new".to_owned())));
    assert_eq!(
        registry.lock().unwrap().store().state().settled,
        [(1, Some(true))]
    );
}

#[cfg(feature = "qa")]
#[test]
fn recording_uses_the_live_checkpoint_and_reduces_each_input_once() {
    let registry = Registry::default();
    registry.lock().unwrap().metrics.set_enabled(true);
    REDUCTIONS.set(0);
    let first = save(&registry, 1, std::future::pending());
    registry
        .lock()
        .unwrap()
        .record(
            rust_state::QaMode::Full,
            rust_state::QaLimits::new(
                std::num::NonZeroUsize::new(3).unwrap(),
                std::num::NonZeroUsize::new(65536).unwrap(),
            ),
        )
        .unwrap();
    let second = join(&registry, 1);
    drop(first);
    drop(second);
    let tape = registry
        .lock()
        .unwrap()
        .finish_recording()
        .unwrap()
        .unwrap();
    assert_eq!(REDUCTIONS.get(), 3);
    assert_eq!(tape.checkpoint_seq(), 1);
    assert_eq!(
        tape.full_oracle()
            .unwrap()
            .metrics()
            .map(|(_, m)| m.as_str())
            .collect::<Vec<_>>(),
        ["joined", "cancelled"]
    );
    let mut calls = registry.lock().unwrap();
    assert_eq!(
        calls.metrics.drain().events,
        ["started", "joined", "cancelled"]
    );
    assert_eq!(&tape.replay().unwrap(), calls.store().state());
    assert!(calls.metrics.drain().events.is_empty());
    assert!(calls.is_idle());
}
