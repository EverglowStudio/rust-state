use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
};

thread_local! {
    pub static REDUCTIONS: Cell<usize> = const { Cell::new(0) };
    pub static EMITTED: Cell<usize> = const { Cell::new(0) };
    pub static PEAK_STATES: Cell<usize> = const { Cell::new(0) };
    pub static STATES: Cell<usize> = const { Cell::new(0) };
    pub static CLONES: Cell<usize> = const { Cell::new(0) };
    pub static PROJECTIONS: Cell<usize> = const { Cell::new(0) };
    pub static METRICS: Cell<usize> = const { Cell::new(0) };
}

// Count actual owned Feature instances, including checkpoints and retained
// Full frames. Exclude this instrumentation from state equality and the wire.
#[derive(Debug, PartialEq, Eq)]
struct Lifetime;

impl Default for Lifetime {
    fn default() -> Self {
        STATES.set(STATES.get() + 1);
        PEAK_STATES.set(PEAK_STATES.get().max(STATES.get()));
        Self
    }
}

impl Clone for Lifetime {
    fn clone(&self) -> Self {
        CLONES.set(CLONES.get() + 1);
        Self::default()
    }
}

impl Drop for Lifetime {
    fn drop(&mut self) {
        STATES.set(STATES.get() - 1);
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Work {
    Search(u32),
    Shared,
    Acquire(u32),
    Release(u32),
    Read(u32),
    Save(u64),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Intent {
    Start(Work),
    Withdraw(TaskId),
    Open,
    Close,
    Drained(TaskId),
    Preview(u64, u64),
    Tick(u64),
    Resume,
    Confirm,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Fact {
    Joined(TaskId),
    Completed(Work),
    Closed,
    Expired,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Session {
    #[serde(skip)]
    lifetime: Lifetime,
    pub pending: BTreeMap<TaskId, Work>,
    pub draining: BTreeSet<TaskId>,
    pub leases: BTreeSet<u32>,
    pub rows: Vec<u32>,
    pub completed: usize,
    pub closed: bool,
    pub preview: Option<(u64, u64)>,
    pub valid: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct View {
    pub rows: Vec<u32>,
    pub leases: Vec<u32>,
    pub completed: usize,
    pub closed: bool,
    pub valid: bool,
}

pub type Event = Input<Intent, Work>;

fn emit(cx: &mut Context<Work, Fact>, fact: Fact) {
    EMITTED.set(EMITTED.get() + 1);
    cx.fact(fact);
}

impl Feature for Session {
    type Intent = Intent;
    type Reply = Work;
    type Work = Work;
    type Fact = Fact;
    type View = View;
    type Metric = ();
    const SCHEMA: &'static str = "synthetic.cost/v1";

    #[cfg(candidate)]
    type ExpectedReply = Work;
    #[cfg(candidate)]
    fn expected(work: &Work) -> Work {
        *work
    }
    #[cfg(candidate)]
    fn accepts(&self, id: TaskId, expected: &Work, reply: &Work) -> bool {
        expected == reply && self.pending.get(&id) == Some(reply)
    }
    #[cfg(not(candidate))]
    fn accepts(&self, id: TaskId, reply: &Work) -> bool {
        self.pending.get(&id) == Some(reply)
    }

    fn view(&self) -> View {
        PROJECTIONS.set(PROJECTIONS.get() + 1);
        View {
            rows: self.rows.clone(),
            leases: self.leases.iter().copied().collect(),
            completed: self.completed,
            closed: self.closed,
            valid: self.valid,
        }
    }

    fn metrics(&self, _: &Event, _: &rust_state::Step<Work, Fact>) -> Vec<()> {
        METRICS.set(METRICS.get() + 1);
        Vec::new()
    }

    fn reduce(&mut self, event: &Event, cx: &mut Context<Work, Fact>) {
        use Intent::*;
        REDUCTIONS.set(REDUCTIONS.get() + 1);
        match *event {
            Input::Send(Start(work)) => {
                if work == Work::Shared {
                    if let Some((&id, _)) = self.pending.first_key_value() {
                        return emit(cx, Fact::Joined(id));
                    }
                }
                self.pending.insert(cx.run(work), work);
            }
            Input::Send(Withdraw(id)) => {
                assert!(self.pending.remove(&id).is_some());
                cx.cancel(id);
            }
            Input::Send(Open) => self.closed = false,
            Input::Send(Close) => {
                for (id, _) in std::mem::take(&mut self.pending) {
                    #[cfg(candidate)]
                    cx.drain(id);
                    #[cfg(not(candidate))]
                    cx.cancel(id);
                    self.draining.insert(id);
                }
            }
            Input::Send(Drained(id)) => {
                let retired = self.draining.remove(&id);
                #[cfg(candidate)]
                assert_eq!(cx.drained(id), retired);
                if retired && self.draining.is_empty() {
                    self.closed = true;
                    emit(cx, Fact::Closed);
                }
            }
            Input::Send(Preview(id, deadline)) => {
                self.preview = Some((id, deadline));
                self.valid = cx.now_ms() < deadline;
            }
            Input::Send(Tick(id)) if self.preview.map(|p| p.0) != Some(id) => {}
            Input::Send(Tick(_) | Resume | Confirm) => {
                self.valid = self.preview.is_some_and(|(_, end)| cx.now_ms() < end);
                if matches!(event, Input::Send(Confirm)) && !self.valid {
                    emit(cx, Fact::Expired);
                }
            }
            Input::Receive { id, reply } => {
                assert_eq!(self.pending.remove(&id), Some(reply));
                self.completed += 1;
                match reply {
                    Work::Search(n) => self.rows = (0..n).collect(),
                    Work::Acquire(key) => assert!(self.leases.insert(key)),
                    Work::Release(key) => assert!(self.leases.remove(&key)),
                    _ => {}
                }
                emit(cx, Fact::Completed(reply));
            }
        }
    }
}

#[cfg(candidate)]
impl rust_state::CallFeature for Session {
    fn start(
        &mut self,
        intent: &Intent,
        next: TaskId,
        _: u64,
    ) -> rust_state::CallStart<Work, Fact> {
        use rust_state::CallStart::*;
        REDUCTIONS.set(REDUCTIONS.get() + 1);
        if !matches!(intent, Intent::Start(Work::Shared)) {
            return Invalid;
        }
        if let Some((&id, _)) = self.pending.first_key_value() {
            EMITTED.set(EMITTED.get() + 1);
            return Decide(Fact::Joined(id));
        }
        self.pending.insert(next, Work::Shared);
        Run(Work::Shared)
    }
    fn withdrawal(&self, intent: &Intent) -> Option<TaskId> {
        if let Intent::Withdraw(id) = intent {
            Some(*id)
        } else {
            None
        }
    }
    fn end(&mut self, input: &Event, _: u64) -> Option<Fact> {
        REDUCTIONS.set(REDUCTIONS.get() + 1);
        match *input {
            Input::Send(Intent::Withdraw(id)) => {
                assert!(self.pending.remove(&id).is_some());
                None
            }
            Input::Receive { id, reply } => {
                assert_eq!(self.pending.remove(&id), Some(reply));
                self.completed += 1;
                EMITTED.set(EMITTED.get() + 1);
                Some(Fact::Completed(reply))
            }
            _ => None,
        }
    }
}
