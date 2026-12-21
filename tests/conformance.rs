//! The oracle below is a handwritten contract, independent of any driver.
//! A work key identifies the request. A false result is a valid business denial.
#![cfg(all(feature = "runtime", not(target_arch = "wasm32")))]
#[path = "conformance/calls.rs"]
mod calls;
#[path = "conformance/drivers.rs"]
mod drivers;

use rust_state::{Context, Feature, Input, Step, TaskId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Intent {
    Start(u8),
    Withdraw(TaskId),
    Recheck,
    Cache,
    Deny,
    Malformed,
    Fanout,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fact {
    Join(TaskId),
    Recheck(TaskId),
    Cached,
    Denied,
    Completed(u64),
    Withdrawn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Reply {
    key: u8,
    accepted: bool,
}

const GOOD: Reply = Reply {
    key: 7,
    accepted: true,
};
const WRONG: Reply = Reply {
    key: 8,
    accepted: true,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Request {
    active: Option<(TaskId, u8, u64)>,
    result: Option<bool>,
    completions: u32,
    withdrawals: u32,
}

impl Feature for Request {
    const SCHEMA: &'static str = "conformance/request/v1";
    type Intent = Intent;
    type Reply = Reply;
    type ExpectedReply = u8;
    type Work = u8;
    type View = Option<bool>;
    type Fact = Fact;
    type Metric = bool;

    fn expected(key: &u8) -> u8 {
        *key
    }
    fn accepts(&self, id: TaskId, key: &u8, reply: &Reply) -> bool {
        self.active
            .is_some_and(|(task, k, _)| task == id && k == *key)
            && reply.key == *key
    }
    fn view(&self) -> Option<bool> {
        self.result
    }
    fn metrics(&self, input: &Input<Intent, Reply>, _: &Step<u8, Fact>) -> Vec<bool> {
        match input {
            Input::Receive { reply, .. } => vec![reply.accepted],
            _ => vec![],
        }
    }
    fn reduce(&mut self, input: &Input<Intent, Reply>, cx: &mut Context<u8, Fact>) {
        match *input {
            Input::Send(Intent::Start(key)) => match self.active {
                None => {
                    self.result = None;
                    self.active = Some((cx.run(key), key, cx.now_ms()));
                }
                Some((id, current, _)) if current == key => cx.fact(Fact::Join(id)),
                Some(_) => cx.fact(Fact::Denied),
            },
            Input::Send(Intent::Withdraw(id)) => {
                if self.active.is_some_and(|(task, _, _)| task == id) {
                    self.active = None;
                    cx.cancel(id);
                    self.withdrawals += 1;
                    cx.fact(Fact::Withdrawn);
                }
            }
            Input::Send(Intent::Cache) => cx.fact(Fact::Cached),
            Input::Send(Intent::Deny) => cx.fact(Fact::Denied),
            Input::Send(Intent::Recheck) => cx.fact(Fact::Recheck(self.active.unwrap().0)),
            Input::Send(Intent::Missing) => cx.fact(Fact::Join(999)),
            Input::Send(Intent::Fanout) => {
                cx.run(7);
                cx.run(8);
            }
            Input::Send(Intent::Malformed) => {
                cx.fact(Fact::Cached);
                cx.fact(Fact::Denied);
            }
            Input::Receive { reply, .. } => {
                let (_, _, start) = self.active.take().unwrap();
                self.result = Some(reply.accepted);
                self.completions += 1;
                cx.fact(Fact::Completed(cx.now_ms() - start));
            }
        }
    }
}
