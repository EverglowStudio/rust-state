//! The actor is the only producer of requests. Only the designated session
//! may complete them. Retain acceptance until acknowledged by the client.
use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct TaskRef {
    pub session: u64,
    pub generation: u64,
    pub id: TaskId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Outstanding,
    Accepted,
    Duplicate,
    Conflict,
    WrongSource,
    Retired,
    Busy,
    Rejected(Admission),
}

#[derive(Clone, Debug)]
pub struct Pending<W> {
    pub revision: u64,
    pub work: BTreeMap<TaskId, W>,
    pub tasks: BTreeMap<TaskId, TaskRef>,
}
impl<W> Default for Pending<W> {
    fn default() -> Self {
        Self {
            revision: 0,
            work: BTreeMap::new(),
            tasks: BTreeMap::new(),
        }
    }
}

type Capture<W> = fn(&W) -> W;
type Matches<R> = fn(&R, &R) -> bool;
pub(super) struct Policy<W, R> {
    pub session: u64,
    pub generation: fn(&W) -> Option<u64>,
    pub copy: Capture<W>,
    pub copy_reply: Capture<R>,
    pub same: Matches<R>,
    pub capacity: usize,
}
pub(super) struct Book<W, R> {
    pub pending: Pending<W>,
    pub accepted: BTreeMap<TaskRef, R>,
}

impl<W, R> Default for Book<W, R> {
    fn default() -> Self {
        Self {
            pending: Pending::default(),
            accepted: BTreeMap::new(),
        }
    }
}

impl<W, R> Book<W, R> {
    pub fn disposition(&self, task: TaskRef) -> Disposition {
        if self.accepted.contains_key(&task) {
            return Disposition::Accepted;
        }
        match self.pending.tasks.get(&task.id) {
            Some(current) if *current == task => Disposition::Outstanding,
            Some(_) => Disposition::WrongSource,
            None => Disposition::Retired,
        }
    }

    pub fn inspect(&self, task: TaskRef, reply: &R, policy: &Policy<W, R>) -> Disposition {
        if task.session != policy.session {
            return Disposition::WrongSource;
        }
        if let Some(prior) = self.accepted.get(&task) {
            return if (policy.same)(prior, reply) {
                Disposition::Duplicate
            } else {
                Disposition::Conflict
            };
        }
        let result = self.disposition(task);
        if result == Disposition::Outstanding && self.accepted.len() >= policy.capacity {
            return Disposition::Busy;
        }
        result
    }

    pub fn publish<S: Feature<Work = W, Reply = R>>(
        &mut self,
        tx: &DispatchBatch<S>,
        policy: &Policy<W, R>,
        hub: &Hub<S>,
    ) -> bool {
        let mut changed = false;
        if let Input::Receive { id, .. } = tx.input {
            changed = self.pending.tasks.remove(&id).is_some();
            self.pending.work.remove(&id);
        }
        for effect in &tx.step.effects {
            match effect {
                Effect::Cancel { id } => {
                    changed |= self.pending.tasks.remove(id).is_some();
                    self.pending.work.remove(id);
                }
                Effect::Run { id, work } if hub.pending().contains(id) => {
                    if let Some(generation) = (policy.generation)(work) {
                        let task = TaskRef {
                            session: policy.session,
                            generation,
                            id: *id,
                        };
                        self.pending.tasks.insert(*id, task);
                        self.pending.work.insert(*id, (policy.copy)(work));
                        changed = true;
                    }
                }
                _ => {}
            }
        }
        if changed {
            self.pending.revision = self
                .pending
                .revision
                .checked_add(1)
                .expect("pending revision exhausted");
        }
        changed
    }
}
