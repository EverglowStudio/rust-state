//! The attachment callbacks intentionally re-enter the same receipt registry.
//! No callback may run while that registry holds its lock.
use super::*;
use rust_state::{Disposition, TaskRef};
use std::{num::NonZeroUsize, sync::Weak};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    CloneWork,
    CloneReply,
    Compare,
    DropWork,
    DropReply,
}

type Hook = Arc<dyn Fn(TaskId, Operation) + Send + Sync>;

struct Attachment {
    id: TaskId,
    value: Option<bool>,
    hook: Hook,
}

impl Clone for Attachment {
    fn clone(&self) -> Self {
        (self.hook)(
            self.id,
            if self.value.is_some() {
                Operation::CloneReply
            } else {
                Operation::CloneWork
            },
        );
        Self {
            id: self.id,
            value: self.value,
            hook: self.hook.clone(),
        }
    }
}

impl PartialEq for Attachment {
    fn eq(&self, other: &Self) -> bool {
        (self.hook)(self.id, Operation::Compare);
        (self.id, self.value) == (other.id, other.value)
    }
}

impl Drop for Attachment {
    fn drop(&mut self) {
        (self.hook)(
            self.id,
            if self.value.is_some() {
                Operation::DropReply
            } else {
                Operation::DropWork
            },
        );
    }
}

struct Host {
    issued: u64,
    hook: Hook,
}

#[derive(Debug)]
enum Intent {
    Batch(u8),
    Retire(TaskId),
    Drain(TaskId),
    Drained(TaskId),
}

impl Feature for Host {
    const SCHEMA: &'static str = "host-attachments/v1";
    type Intent = Intent;
    type Work = Attachment;
    type Reply = Attachment;
    type ExpectedReply = TaskId;
    type Fact = TaskId;
    type View = u64;
    type Metric = ();

    fn expected(work: &Attachment) -> TaskId {
        work.id
    }
    fn accepts(&self, _: TaskId, key: &TaskId, reply: &Attachment) -> bool {
        reply.value.is_some() && *key == reply.id
    }
    fn view(&self) -> u64 {
        self.issued
    }
    fn reduce(&mut self, input: &Input<Intent, Attachment>, cx: &mut Context<Attachment, TaskId>) {
        match input {
            Input::Send(Intent::Batch(count)) => {
                for _ in 0..*count {
                    self.issued += 1;
                    let id = cx.run(Attachment {
                        id: self.issued,
                        value: None,
                        hook: self.hook.clone(),
                    });
                    cx.fact(id);
                }
            }
            Input::Send(Intent::Retire(id)) => cx.cancel(*id),
            Input::Send(Intent::Drain(id)) => cx.drain(*id),
            Input::Send(Intent::Drained(id)) => {
                if cx.drained(*id) {
                    cx.fact(*id);
                }
            }
            Input::Receive { id, .. } => cx.fact(*id),
        }
    }
}

fn start(hook: Hook) -> Engine<Host> {
    Engine::builder(Host { issued: 0, hook })
        .external(90, |_| Some(5), NonZeroUsize::new(3).unwrap())
        .reserve_host(|_, action| match action {
            Intent::Batch(count) => usize::from(*count),
            _ => 0,
        })
        .observe(|publication| {
            assert_eq!(
                publication.outstanding.work.len(),
                publication.outstanding.tasks.len()
            );
            Ok(())
        })
        .on_driver_failure(|_, _| panic!("a host can correct its own reply"))
        .start(|_, _, _| async { unreachable!() })
        .unwrap()
}

fn task(id: u64) -> TaskRef {
    TaskRef {
        session: 90,
        generation: 5,
        id,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn host_clone_compare_and_drop_can_query_the_registry_and_see_committed_handoffs() {
    use Disposition::{Accepted, Outstanding, Retired};
    use Operation::*;
    let owner = Arc::new(OnceLock::<Weak<Engine<Host>>>::new());
    let events = Arc::new(Mutex::new(Vec::new()));
    let hook: Hook = {
        let weak = owner.clone();
        let log = events.clone();
        Arc::new(move |id, op| {
            let engine = weak.get().unwrap().upgrade().unwrap();
            let status = engine.disposition(task(id));
            let held = engine.unacknowledged().contains(&task(id));
            log.lock().unwrap().push((id, op, status, held));
        })
    };
    let engine = Arc::new(start(hook.clone()));
    owner.set(Arc::downgrade(&engine)).unwrap();
    let reply = |id, value| Attachment {
        id,
        value: Some(value),
        hook: hook.clone(),
    };
    engine.dispatch(Intent::Batch(2)).await.unwrap();
    events.lock().unwrap().clear();
    let pending = engine.pending();
    assert_eq!(pending.work[&1].id, 1);
    assert_eq!(pending.work[&2].id, 2);
    drop(pending);
    let denied = engine.complete(task(1), reply(2, true)).await.unwrap();
    assert_eq!(
        denied.disposition,
        Some(Disposition::Rejected(Admission::InvalidReply))
    );
    assert_eq!(engine.disposition(task(1)), Outstanding);
    assert_eq!(
        engine
            .complete(task(1), reply(1, true))
            .await
            .unwrap()
            .disposition,
        Some(Accepted)
    );
    for (value, status) in [
        (true, Disposition::Duplicate),
        (false, Disposition::Conflict),
    ] {
        let decision = engine.complete(task(1), reply(1, value)).await.unwrap();
        assert_eq!(decision.disposition, Some(status));
        assert!(decision.facts.is_empty());
    }
    assert!(engine.acknowledge(task(1)));
    assert!(!engine.acknowledge(task(1)));
    engine.dispatch(Intent::Retire(2)).await.unwrap();
    assert_eq!(engine.disposition(task(2)), Retired);
    assert!(engine.begin_close().wait().await.is_clean());
    let log = events.lock().unwrap();
    for event in [
        (1, CloneWork, Outstanding, false),
        (1, CloneReply, Outstanding, false),
        (1, DropWork, Accepted, true),
        (1, Compare, Accepted, true),
        (1, DropReply, Retired, false),
        (2, DropWork, Retired, false),
    ] {
        assert!(log.contains(&event), "missing {event:?} in {log:?}");
    }
    assert_eq!(log.iter().filter(|(_, op, _, _)| *op == Compare).count(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn outstanding_and_accepted_share_capacity_and_batches_are_reserved_atomically() {
    let engine = start(Arc::new(|_, _| {}));
    let reply = |id| Attachment {
        id,
        value: Some(false),
        hook: Arc::new(|_, _| {}),
    };
    let a = engine.dispatch(Intent::Batch(2)).await.unwrap();
    assert_eq!(a.facts, [1, 2]);
    assert_eq!((a.sequence, a.pending_revision, a.revision), (1, 1, 1));
    let b = engine.complete(task(1), reply(1)).await.unwrap();
    assert_eq!(b.disposition, Some(Disposition::Accepted));
    for count in [2, 3, 4] {
        let busy = engine.dispatch(Intent::Batch(count)).await.unwrap();
        assert_eq!(busy.admission, Admission::Busy);
        assert_eq!(busy.disposition, Some(Disposition::Busy));
        assert!(busy.facts.is_empty());
        assert_eq!(
            (busy.sequence, busy.pending_revision, busy.revision),
            (2, 2, 1)
        );
        assert_eq!(engine.unacknowledged(), [task(1)]);
        assert_eq!(
            engine.pending().tasks.into_values().collect::<Vec<_>>(),
            [task(2)]
        );
    }
    assert_eq!(engine.snapshot().unwrap().view, 2);
    assert!(engine.acknowledge(task(1)));
    let c = engine.dispatch(Intent::Batch(2)).await.unwrap();
    assert_eq!(c.facts, [3, 4]);
    assert_eq!((c.sequence, c.pending_revision, c.revision), (3, 3, 2));
    assert_eq!(
        engine.dispatch(Intent::Batch(1)).await.unwrap().admission,
        Admission::Busy
    );
    // Zero-reservation retirement still works at capacity.
    engine.dispatch(Intent::Retire(4)).await.unwrap();
    assert_eq!(engine.dispatch(Intent::Batch(1)).await.unwrap().facts, [5]);
    let close = engine.begin_close();
    assert_eq!(
        engine.dispatch(Intent::Batch(0)).await,
        Err(ActorError::Closed)
    );
    assert_eq!(engine.complete(task(2), reply(2)).await.unwrap().facts, [2]);
    engine.cleanup(Intent::Drain(3)).await.unwrap();
    assert_eq!(engine.cleanup(Intent::Drained(3)).await.unwrap().facts, [3]);
    assert!(
        engine
            .cleanup(Intent::Drained(3))
            .await
            .unwrap()
            .facts
            .is_empty()
    );
    let report = close.wait().await;
    assert_eq!(
        report,
        CloseReport {
            outstanding: 1,
            unacknowledged: 1,
            ..expected_report(None, Ok(()))
        }
    );
    assert!(!report.is_clean());
    assert_eq!(engine.disposition(task(5)), Disposition::Outstanding);
    assert_eq!(engine.disposition(task(3)), Disposition::Retired);
    assert_eq!(engine.unacknowledged(), [task(2)]);
    assert!(engine.acknowledge(task(2)));
    assert_eq!(
        close.wait().await,
        report,
        "the terminal report is immutable"
    );
}
