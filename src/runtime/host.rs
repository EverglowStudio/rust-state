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

/// Erase the Sync bound at the external boundary. An engine with only
/// internal futures still accepts private, non-Clone and non-Sync payloads.
pub(super) trait Retained<T>: SendOutsideWasm + SyncOutsideWasm {
    fn value(&self) -> &T;
}
impl<T: SendOutsideWasm + SyncOutsideWasm> Retained<T> for T {
    fn value(&self) -> &T {
        self
    }
}

type Held<T> = Arc<dyn Retained<T>>;
type Capture<T> = fn(&T) -> Held<T>;
pub(super) struct Policy<W, R> {
    pub session: u64,
    pub generation: fn(&W) -> Option<u64>,
    pub keep_work: Capture<W>,
    pub copy: fn(&W) -> W,
    pub keep_reply: Capture<R>,
    pub same: fn(&R, &R) -> bool,
    pub capacity: usize,
}

pub(super) struct Book<W, R> {
    pub pending: Pending<Held<W>>,
    pub accepted: BTreeMap<TaskRef, Held<R>>,
    pub session: Option<u64>,
}

impl<W, R> Default for Book<W, R> {
    fn default() -> Self {
        Self {
            pending: Pending::default(),
            accepted: BTreeMap::new(),
            session: None,
        }
    }
}

impl<W: 'static> Pending<Held<W>> {
    pub fn materialize(self, copy: fn(&W) -> W) -> Pending<W> {
        Pending {
            revision: self.revision,
            tasks: self.tasks,
            work: self
                .work
                .into_iter()
                .map(|(id, value)| (id, copy(value.as_ref().value())))
                .collect(),
        }
    }
}

/// Acknowledgement and eviction never run a product comparison, clone or
/// destructor under the registry mutex, even for a reentrant host attachment.
impl<W: 'static, R: 'static> Book<W, R> {
    pub fn disposition(&self, task: TaskRef) -> Disposition {
        if self.session != Some(task.session) {
            return Disposition::WrongSource;
        }
        if self.accepted.contains_key(&task) {
            return Disposition::Accepted;
        }
        match self.pending.tasks.get(&task.id) {
            Some(current) if *current == task => Disposition::Outstanding,
            Some(_) => Disposition::WrongSource,
            None => Disposition::Retired,
        }
    }

    pub fn inspect(
        shared: &Mutex<Self>,
        task: TaskRef,
        reply: &R,
        policy: &Policy<W, R>,
    ) -> (Disposition, u64) {
        let (mut result, accepted, revision) = {
            let book = shared.lock().unwrap();
            let mut disposition = book.disposition(task);
            if disposition == Disposition::Outstanding && book.accepted.len() >= policy.capacity {
                disposition = Disposition::Busy;
            }
            (
                disposition,
                book.accepted.get(&task).cloned(),
                book.pending.revision,
            )
        };
        if let Some(prior) = accepted {
            result = if (policy.same)(prior.as_ref().value(), reply) {
                Disposition::Duplicate
            } else {
                Disposition::Conflict
            };
        }
        (result, revision)
    }

    /// Only the actor changes pending work. Readers and acknowledgements may
    /// run between preparing the next immutable set and committing it.
    pub fn publish<S: Feature<Work = W, Reply = R>>(
        shared: &Mutex<Self>,
        tx: &DispatchBatch<S>,
        policy: &Policy<W, R>,
        hub: &Hub<S>,
        host: Option<TaskRef>,
        reserved: usize,
    ) -> Result<(Pending<Held<W>>, bool), ActorError> {
        let mut next = shared.lock().unwrap().pending.clone();
        if tx.step.admission != Admission::Applied {
            return Ok((next, false));
        }
        let mut changed = false;
        let mut receipt = None;
        if let (Some(task), Input::Receive { reply, .. }) = (host, &tx.input) {
            changed = next.tasks.remove(&task.id).is_some();
            next.work.remove(&task.id);
            receipt = Some((task, (policy.keep_reply)(reply)));
        }
        for effect in &tx.step.effects {
            match effect {
                Effect::Cancel { id } => {
                    changed |= next.tasks.remove(id).is_some();
                    next.work.remove(id);
                }
                Effect::Run { id, work } if hub.pending().contains(id) => {
                    if let Some(generation) = (policy.generation)(work) {
                        let task = TaskRef {
                            session: policy.session,
                            generation,
                            id: *id,
                        };
                        next.tasks.insert(*id, task);
                        next.work.insert(*id, (policy.keep_work)(work));
                        changed = true;
                    }
                }
                _ => {}
            }
        }
        // All paths, including cleanup, driver replies and host replies, pass
        // through this final fence. Only the actor inserts receipts. Concurrent
        // acknowledgements can only decrease the count.
        let accepted = shared.lock().unwrap().accepted.len();
        let used = next.tasks.len() + accepted + usize::from(receipt.is_some());
        if used > policy.capacity || reserved > policy.capacity - used {
            return Err(ActorError::ExecutorStopped);
        }
        if changed {
            next.revision = next
                .revision
                .checked_add(1)
                .expect("pending revision exhausted");
            let previous = {
                let mut book = shared.lock().unwrap();
                let replaced = receipt.and_then(|(task, value)| book.accepted.insert(task, value));
                (std::mem::replace(&mut book.pending, next.clone()), replaced)
            };
            drop(previous);
        }
        Ok((next, changed))
    }
}
