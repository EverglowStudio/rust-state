//! Calls registers one fetch. Each ticket owns one wait. Dropping the last
//! unfinished ticket withdraws the fetch and drops its one-shot receiver.
use rust_state::{CallChoice, CallKind, CallTicket, Calls, Context, Feature, Input, TaskId};
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;

enum Intent {
    Fetch,
    Withdraw(TaskId),
}

#[derive(Default)]
struct Lookup {
    pending: Option<TaskId>,
    value: Option<u32>,
}

impl Feature for Lookup {
    const SCHEMA: &'static str = "lookup/v1";
    type Intent = Intent;
    type Work = ();
    type ExpectedReply = ();
    type Reply = u32;
    type Fact = TaskId;
    type View = Option<u32>;
    type Metric = ();

    fn expected(_: &()) {}
    fn accepts(&self, id: TaskId, _: &(), _: &u32) -> bool {
        self.pending == Some(id)
    }
    fn view(&self) -> Option<u32> {
        self.value
    }
    fn reduce(&mut self, input: &Input<Intent, u32>, cx: &mut Context<(), TaskId>) {
        match input {
            Input::Send(Intent::Fetch) => match self.pending {
                Some(id) => cx.fact(id),
                None => self.pending = Some(cx.run(())),
            },
            Input::Send(Intent::Withdraw(id)) => {
                assert_eq!(self.pending.take(), Some(*id));
                cx.cancel(*id);
            }
            Input::Receive { reply, .. } => {
                self.pending = None;
                self.value = Some(*reply);
            }
        }
    }
}

type Owner = Arc<Mutex<Calls<Lookup, u32>>>;

fn fetch(owner: &Owner, source: Option<oneshot::Receiver<u32>>) -> CallTicket<'static, u32> {
    let registry = owner.clone();
    owner
        .lock()
        .unwrap()
        .call(
            Intent::Fetch,
            CallChoice::<_, Infallible>::Join,
            |_, _| async move {
                source
                    .expect("only a new request needs a source")
                    .await
                    .unwrap()
            },
            move |end| {
                registry
                    .lock()
                    .unwrap()
                    .settle(end, |value| *value, Intent::Withdraw)
                    .unwrap();
            },
        )
        .unwrap()
}

fn main() {
    let owner = Owner::default();
    let (tx, rx) = oneshot::channel();
    let first = fetch(&owner, Some(rx));
    let second = fetch(&owner, None);
    assert_eq!(second.kind, CallKind::Join(first.id().unwrap()));
    drop(first);
    assert!(!tx.is_closed());
    drop(second);
    assert!(tx.is_closed());
    assert!(owner.lock().unwrap().is_idle());

    // A new request can succeed after complete withdrawal.
    let (tx, rx) = oneshot::channel();
    let first = fetch(&owner, Some(rx));
    let second = fetch(&owner, None);
    tx.send(42).unwrap();
    assert_eq!(futures_executor::block_on(second.wait), Ok(42));
    assert_eq!(futures_executor::block_on(first.wait), Ok(42));
    let calls = owner.lock().unwrap();
    assert_eq!(calls.store().state().view(), Some(42));
    assert!(calls.is_idle());
}
