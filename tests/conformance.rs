//! The oracle below is a handwritten contract, independent of any driver.
//! A work key identifies the request. A false result is a valid business denial.
#![cfg(all(feature = "runtime", not(target_arch = "wasm32")))]
#[path = "conformance/calls.rs"]
mod calls;
#[path = "conformance/drivers.rs"]
mod drivers;

use rust_state::{Context, Feature, Input, Step, TaskId};

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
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

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fact {
    Join(TaskId),
    Recheck(TaskId),
    Cached,
    Denied,
    Completed(u64),
    Withdrawn,
}

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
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

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Request {
    active: Option<(TaskId, u8, u64)>,
    result: Option<bool>,
    completions: u32,
    withdrawals: u32,
}

impl rust_state::CallFeature for Request {
    fn start(
        &mut self,
        intent: &Intent,
        next: TaskId,
        at_ms: u64,
    ) -> rust_state::CallStart<Self::Work, Self::Fact> {
        use rust_state::CallStart::*;

        match *intent {
            Intent::Start(key) => match self.active {
                None => {
                    self.result = None;
                    self.active = Some((next, key, at_ms));
                    Run(key)
                }
                Some((id, current, _)) if current == key => Decide(Fact::Join(id)),
                Some(_) => Decide(Fact::Denied),
            },
            Intent::Cache => Decide(Fact::Cached),
            Intent::Deny => Decide(Fact::Denied),
            Intent::Recheck => Decide(Fact::Recheck(self.active.unwrap().0)),
            Intent::Missing => Decide(Fact::Join(999)),
            Intent::Fanout | Intent::Malformed | Intent::Withdraw(_) => Invalid,
        }
    }
    fn withdrawal(&self, intent: &Intent) -> Option<TaskId> {
        if let Intent::Withdraw(id) = intent {
            Some(*id)
        } else {
            None
        }
    }
    fn end(&mut self, input: &Input<Intent, Self::Reply>, at_ms: u64) -> Option<Self::Fact> {
        let (_, _, start) = self.active.take()?;
        match *input {
            Input::Receive { reply, .. } => {
                self.result = Some(reply.accepted);
                self.completions += 1;
                Some(Fact::Completed(at_ms - start))
            }
            Input::Send(_) => {
                self.withdrawals += 1;
                Some(Fact::Withdrawn)
            }
        }
    }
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
            Input::Send(Intent::Missing | Intent::Fanout | Intent::Malformed) => vec![true],
            _ => vec![],
        }
    }
    fn reduce(&mut self, input: &Input<Intent, Reply>, cx: &mut Context<u8, Fact>) {
        // Deliberately broader than the shared-call protocol. Calls must
        // never enter these general-purpose branches.
        match input {
            Input::Send(Intent::Fanout) => {
                cx.run(7);
                cx.run(8);
            }
            Input::Send(Intent::Malformed) => {
                cx.fact(Fact::Cached);
                cx.fact(Fact::Denied);
            }
            _ => rust_state::reduce_call(self, input, cx),
        }
    }
}

#[cfg(feature = "qa")]
fn limits(frames: usize) -> rust_state::QaLimits {
    rust_state::QaLimits::new(frames.try_into().unwrap(), 65536usize.try_into().unwrap())
}
