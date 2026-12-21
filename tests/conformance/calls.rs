use super::*;
use futures_util::FutureExt;
use rust_state::{
    CallChoice, CallError, CallFault, CallKind, CallTicket, Calls, ManualClock, Settlement,
};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use tokio::sync::oneshot;

type Registry = Calls<Request, Reply, Attachment>;
type Owner = Arc<Mutex<Registry>>;
type Ticket = CallTicket<'static, Reply>;
type AdmissionResult = Result<Ticket, CallError<&'static str>>;

// Every attachment reenters the owner on drop. This checks the real destructor
// boundary independently of whether a ticket settled or authorization ended.
pub(super) struct Attachment {
    owner: Weak<Mutex<Registry>>,
    drops: Arc<AtomicUsize>,
}

impl Drop for Attachment {
    fn drop(&mut self) {
        let owner = self.owner.upgrade().unwrap();
        let registry = owner
            .try_lock()
            .expect("private destructor under account lock");
        let _ = registry.store().sequence();
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn attach(owner: &Owner, id: TaskId, drops: &Arc<AtomicUsize>) -> Result<(), Attachment> {
    owner.lock().unwrap().attach(
        id,
        Attachment {
            owner: Arc::downgrade(owner),
            drops: drops.clone(),
        },
    )
}

pub(super) fn recording(clock: ManualClock) -> Owner {
    let calls = Registry::default().with_clock(clock);
    let owner = Arc::new(Mutex::new(calls));
    #[cfg(feature = "qa")]
    owner
        .lock()
        .unwrap()
        .record(rust_state::QaMode::Full, limits(32))
        .unwrap();
    owner
}

fn admit(
    owner: &Owner,
    intent: Intent,
    source: Option<oneshot::Receiver<Reply>>,
    pause: impl FnOnce() + Send + 'static,
) -> AdmissionResult {
    let registry = owner.clone();
    let mut report = Some(move |end: rust_state::Completion<'_, Reply>| {
        pause();
        let result = registry
            .lock()
            .unwrap()
            .settle(end, &mut |reply| *reply, &Intent::Withdraw);
        // The caller owns a retired attachment only after releasing its lock.
        if let Ok(Settlement::Retired(Some(private))) = result {
            drop(private);
        }
    });
    let mut source = source;
    owner.lock().unwrap().call(
        intent,
        |fact| match fact {
            Fact::Join(id) => CallChoice::Join(id),
            Fact::Recheck(id) => CallChoice::Recheck(id),
            Fact::Cached => CallChoice::Skip(GOOD),
            Fact::Denied => CallChoice::Reject("denied"),
            _ => CallChoice::Invalid,
        },
        &mut |_, key| {
            assert_eq!(key, 7);
            let source = source.take().expect("joined work started a second fetch");
            async move { source.await.unwrap() }
        },
        &mut report,
    )
}

pub(super) fn fetch(owner: &Owner, source: Option<oneshot::Receiver<Reply>>) -> Ticket {
    admit(owner, Intent::Start(7), source, || {}).unwrap()
}

fn inspect(owner: &Owner, active: Option<TaskId>, completions: u32, withdrawals: u32) {
    let registry = owner.lock().unwrap();
    let state = registry.store().state();
    assert_eq!(state.active.map(|entry| entry.0), active);
    assert_eq!(state.completions, completions);
    assert_eq!(state.withdrawals, withdrawals);
    assert_eq!(registry.is_idle(), active.is_none());
    assert_eq!(
        registry.store().pending().len(),
        usize::from(active.is_some())
    );
    assert_eq!(registry.fault(), None);
}

#[test]
fn all_two_waiter_exit_orders_across_two_generations() {
    // Each 4-bit schedule picks who exits first, how both waiters exit
    // and whether they polled before any result arrived. The reference model
    // knows only that the first observed result wins over later exits.
    let mut schedules = 0;
    for first in 0..16 {
        for second in 0..16 {
            let owner = recording(ManualClock::new(10));
            let drops = Arc::new(AtomicUsize::new(0));
            let mut done = 0;
            let mut withdrawn = 0;
            for (id, plan) in [(1, first), (2, second)] {
                let (tx, rx) = oneshot::channel();
                let run = fetch(&owner, Some(rx));
                assert_eq!(run.kind, CallKind::Run(id));
                assert!(attach(&owner, id, &drops).is_ok());
                let other = fetch(&owner, None);
                assert_eq!(other.kind, CallKind::Join(id));
                let mut tickets = [Some(run), Some(other)];
                if plan & 8 != 0 {
                    for ticket in tickets.iter_mut().flatten() {
                        assert!(ticket.wait.as_mut().now_or_never().is_none());
                    }
                }
                inspect(&owner, Some(id), done, withdrawn);
                let mut sender = Some(tx);
                let mut settled = false;
                for exit in 0..2 {
                    let index = (plan & 1) ^ exit;
                    let ticket: Ticket = tickets[index].take().unwrap();
                    if plan & (2 << index) != 0 {
                        if let Some(tx) = sender.take() {
                            tx.send(GOOD).unwrap();
                        }
                        assert_eq!(ticket.wait.now_or_never(), Some(Ok(GOOD)));
                        if !settled {
                            done += 1;
                            settled = true;
                        }
                    } else {
                        drop(ticket);
                        if !settled && exit == 1 {
                            withdrawn += 1;
                            settled = true;
                        }
                    }
                    if let Some(tx) = &sender {
                        assert_eq!(tx.is_closed(), settled);
                    }
                    inspect(&owner, (!settled).then_some(id), done, withdrawn);
                    assert_eq!(drops.load(Ordering::SeqCst), (done + withdrawn) as usize);
                }
            }
            assert_eq!(done + withdrawn, 2);
            #[cfg(feature = "qa")]
            {
                let tape = owner.lock().unwrap().finish_recording().unwrap().unwrap();
                assert_eq!(tape.steps(), 6);
                tape.replay().unwrap();
            }
            schedules += 1;
        }
    }
    assert_eq!(schedules, 256);
}

#[test]
fn join_while_a_ready_poll_or_last_drop_is_waiting_to_settle() {
    for ready in [false, true] {
        let owner = recording(ManualClock::new(0));
        let (tx, rx) = oneshot::channel();
        let (arrived, paused) = mpsc::sync_channel(0);
        let (resume, released) = mpsc::sync_channel(0);
        let mut first = admit(&owner, Intent::Start(7), Some(rx), move || {
            arrived.send(()).unwrap();
            released.recv().unwrap();
        })
        .unwrap();
        assert!(first.wait.as_mut().now_or_never().is_none());
        let mut sender = Some(tx);
        if ready {
            sender.take().unwrap().send(GOOD).unwrap();
        }
        let worker = std::thread::spawn(move || {
            if ready {
                assert_eq!(first.wait.now_or_never(), Some(Ok(GOOD)));
            } else {
                drop(first);
            }
        });
        paused.recv().unwrap();
        inspect(&owner, Some(1), 0, 0);
        let late = admit(&owner, Intent::Recheck, None, || {}).unwrap();
        assert_eq!(late.kind, CallKind::Recheck(1));
        resume.send(()).unwrap();
        worker.join().unwrap();
        if let Some(sender) = sender {
            inspect(&owner, Some(1), 0, 0);
            sender.send(GOOD).unwrap();
        }
        assert_eq!(late.wait.now_or_never(), Some(Ok(GOOD)));
        inspect(&owner, None, 1, 0);
    }
}

#[test]
fn retired_account_and_reentrant_attachments_cannot_affect_reused_id() {
    let owner = recording(ManualClock::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let mut first = fetch(&owner, Some(rx));
    let late = fetch(&owner, None);
    assert!(first.wait.as_mut().now_or_never().is_none());
    assert!(attach(&owner, 1, &drops).is_ok());
    let rejected = attach(&owner, 1, &drops);
    assert!(rejected.is_err());
    drop(rejected);
    let retired = {
        let mut registry = owner.lock().unwrap();
        let retired = registry.retire();
        assert!(registry.attachment(1).is_none());
        retired
    };
    assert!(matches!(
        admit(&owner, Intent::Cache, None, || {}),
        Err(CallError::Protocol(CallFault::Closed))
    ));
    drop(retired);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    *owner.lock().unwrap() = Registry::default();
    let (fresh, rx) = oneshot::channel();
    let new = fetch(&owner, Some(rx));
    assert_eq!(new.kind, CallKind::Run(1));
    assert_eq!(first.wait.now_or_never(), Some(Err(CallFault::Closed)));
    drop(late);
    assert!(tx.is_closed());
    inspect(&owner, Some(1), 0, 0);
    fresh.send(GOOD).unwrap();
    assert_eq!(new.wait.now_or_never(), Some(Ok(GOOD)));
    inspect(&owner, None, 1, 0);
}

#[test]
fn shortcuts_leave_the_registry_live_but_invalid_admission_quarantines_it() {
    for (bad, fault) in [
        (Intent::Malformed, CallFault::Admission),
        (Intent::Fanout, CallFault::Admission),
        (Intent::Missing, CallFault::MissingJob),
    ] {
        let owner = recording(ManualClock::new(0));
        owner.lock().unwrap().metrics.set_enabled(true);
        let cache = admit(&owner, Intent::Cache, None, || {}).unwrap();
        assert_eq!(cache.kind, CallKind::Skip);
        assert_eq!(cache.wait.now_or_never(), Some(Ok(GOOD)));
        assert!(matches!(
            admit(&owner, Intent::Deny, None, || {}),
            Err(CallError::Rejected("denied"))
        ));
        let (tx, rx) = oneshot::channel();
        let first = fetch(&owner, Some(rx));
        let drops = Arc::new(AtomicUsize::new(0));
        assert!(attach(&owner, 1, &drops).is_ok());
        assert!(
            matches!(admit(&owner,bad,None,||{}),Err(CallError::Protocol(reason)) if reason==fault)
        );
        assert_eq!(first.wait.now_or_never(), Some(Err(fault)));
        assert!(tx.is_closed());
        assert!(
            matches!(admit(&owner,Intent::Cache,None,||{}),Err(CallError::Protocol(reason)) if reason==fault)
        );
        assert_eq!(owner.lock().unwrap().store().sequence(), 4);
        assert!(owner.lock().unwrap().metrics.drain().events.is_empty());
        assert!(owner.lock().unwrap().store().pending().is_empty());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        let retired = owner.lock().unwrap().retire();
        assert!(owner.lock().unwrap().is_idle());
        assert!(owner.lock().unwrap().store().pending().is_empty());
        drop(retired);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn uncorrectable_future_mismatch_stops_all_waiters() {
    let owner = recording(ManualClock::new(0));
    let (tx, rx) = oneshot::channel();
    let first = fetch(&owner, Some(rx));
    let second = fetch(&owner, None);
    tx.send(WRONG).unwrap();
    for ticket in [first, second] {
        assert_eq!(ticket.wait.now_or_never(), Some(Err(CallFault::Terminal)));
    }
    let registry = owner.lock().unwrap();
    assert_eq!(registry.fault(), Some(CallFault::Terminal));
    assert!(registry.store().pending().is_empty());
    assert_eq!(registry.store().state().completions, 0);
    assert_eq!(registry.store().state().withdrawals, 0);
}

#[test]
fn a_completed_old_generation_cannot_settle_a_new_registration() {
    let owner = recording(ManualClock::new(0));
    let (sender, source) = oneshot::channel();
    let (arrived, paused) = mpsc::sync_channel(0);
    let (resume, released) = mpsc::sync_channel(0);
    let old = admit(&owner, Intent::Start(7), Some(source), move || {
        arrived.send(()).unwrap();
        released.recv().unwrap();
    })
    .unwrap();
    sender.send(WRONG).unwrap();
    let worker = std::thread::spawn(move || old.wait.now_or_never());
    paused.recv().unwrap();
    // The private future has already completed. Reuse both the logical
    // key and the local ID while its result is still outside the lock.
    let retired = {
        let mut registry = owner.lock().unwrap();
        let retired = registry.retire();
        *registry = Registry::default();
        retired
    };
    drop(retired);
    let (sender, source) = oneshot::channel();
    let fresh = fetch(&owner, Some(source));
    assert_eq!(fresh.id(), Some(1));
    resume.send(()).unwrap();
    assert_eq!(worker.join().unwrap(), Some(Err(CallFault::Closed)));
    inspect(&owner, Some(1), 0, 0);
    sender.send(GOOD).unwrap();
    assert_eq!(fresh.wait.now_or_never(), Some(Ok(GOOD)));
    inspect(&owner, None, 1, 0);
}

#[test]
fn unused_run_and_report_may_both_reenter_after_rejection_or_join() {
    let owner = recording(ManualClock::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let attachment = || Attachment {
        owner: Arc::downgrade(&owner),
        drops: drops.clone(),
    };
    let (_tx, rx) = oneshot::channel();
    let first = fetch(&owner, Some(rx));
    for intent in [Intent::Cache, Intent::Deny, Intent::Start(7)] {
        let mut private = Some(attachment());
        let extra = attachment();
        let registry = owner.clone();
        let mut report = Some(move |end: rust_state::Completion<'_, Reply>| {
            drop(extra);
            registry
                .lock()
                .unwrap()
                .settle(end, &mut |r| *r, &Intent::Withdraw)
                .unwrap();
        });
        let mut run = move |_: &Request, _| {
            let request = private.take();
            async move {
                drop(request);
                GOOD
            }
        };
        let ticket = owner.lock().unwrap().call(
            intent,
            |fact| match fact {
                Fact::Cached => CallChoice::Skip(GOOD),
                Fact::Denied => CallChoice::Reject(()),
                Fact::Join(id) => CallChoice::Join(id),
                _ => CallChoice::Invalid,
            },
            &mut run,
            &mut report,
        );
        drop(run);
        drop(report);
        drop(ticket);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 6);
    drop(first);
    assert!(owner.lock().unwrap().is_idle());
}

#[test]
fn incorrect_withdrawal_cannot_start_replacement_work() {
    let owner = recording(ManualClock::new(0));
    let registry = owner.clone();
    let mut report = Some(move |end: rust_state::Completion<'_, Reply>| {
        let mut calls = registry.lock().unwrap();
        assert!(matches!(
            calls.settle(end, &mut |r| *r, &|_| Intent::Start(8)),
            Err(CallFault::Terminal)
        ));
        assert!(calls.is_idle());
        assert_eq!(calls.store().sequence(), 1);
    });
    let first = owner
        .lock()
        .unwrap()
        .call(
            Intent::Start(7),
            |_| CallChoice::<Reply, ()>::Invalid,
            &mut |_, _| std::future::pending(),
            &mut report,
        )
        .unwrap();
    drop(first);
    assert_eq!(owner.lock().unwrap().fault(), Some(CallFault::Terminal));
}
