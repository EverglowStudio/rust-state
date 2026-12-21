use crate::{Fact, Intent, Outcome, Session, Work};
use rust_state::{Calls, Completion, TaskId};
use std::{
    convert::Infallible,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

type Owner = Arc<Mutex<Calls<Session, Work>>>;

fn report(owner: &Owner, completion: Completion<'_, Work>) {
    let mut calls = owner.lock().unwrap();
    #[cfg(candidate)]
    calls
        .settle(completion, &mut |work| *work, &Intent::Withdraw)
        .unwrap();
    #[cfg(not(candidate))]
    calls.settle(completion, |work| *work, Intent::Withdraw);
}

fn request(
    owner: &Owner,
    source: &Arc<()>,
    runs: &mut usize,
) -> (TaskId, impl Future<Output = Work> + use<>) {
    let run = |_: &Session, work: Work| {
        *runs += 1;
        let lease = source.clone();
        async move {
            drop(lease);
            work
        }
    };
    let registry = owner.clone();
    let done = move |end: Completion<'_, Work>| report(&registry, end);
    let intent = Intent::Start(Work::Shared);
    #[cfg(candidate)]
    {
        let mut run = run;
        let mut done = Some(done);
        let mut calls = owner.lock().unwrap();
        let ticket = calls
            .call(
                intent,
                |fact| match fact {
                    Fact::Joined(id) => rust_state::CallChoice::<Work, Infallible>::Join(id),
                    _ => panic!("unexpected shared admission"),
                },
                &mut run,
                &mut done,
            )
            .unwrap();
        (
            ticket.id().unwrap(),
            async move { ticket.wait.await.unwrap() },
        )
    }
    #[cfg(not(candidate))]
    {
        let mut calls = owner.lock().unwrap();
        calls
            .call(
                intent,
                |fact| match fact {
                    Fact::Joined(id) => Ok::<_, Infallible>(id),
                    _ => panic!("unexpected shared admission"),
                },
                run,
                done,
            )
            .unwrap()
    }
}

pub fn run(
    cycles: usize,
    limit: Option<NonZeroUsize>,
) -> (Outcome, Option<rust_state::Recording<Session>>) {
    let calls = Calls::new(Session::default());
    #[cfg(candidate)]
    let calls = calls.with_clock(rust_state::ManualClock::default());
    let owner: Owner = Arc::new(Mutex::new(calls));
    if let Some(frames) = limit {
        owner.lock().unwrap().record(frames);
    }
    let source = Arc::new(());
    let mut outcome = Outcome::default();
    for cycle in 0..cycles {
        for withdraw in [false, true] {
            let (id, first) = request(&owner, &source, &mut outcome.runs);
            let (joined, second) = request(&owner, &source, &mut outcome.runs);
            assert_eq!(id, joined);
            assert_eq!(Arc::strong_count(&source), 2);
            assert_eq!(owner.lock().unwrap().store().pending().len(), 1);
            outcome.peak_active = 1;
            outcome.peak_waiters = 2;
            if withdraw {
                drop(first);
                assert_eq!(Arc::strong_count(&source), 2);
                drop(second);
                outcome.cancels += 1;
                outcome.facts += 1;
            } else {
                assert_eq!(futures_executor::block_on(second), Work::Shared);
                assert_eq!(futures_executor::block_on(first), Work::Shared);
                outcome.completed += 1;
                outcome.facts += 2;
            }
            outcome.steps += 3;
            assert!(owner.lock().unwrap().is_idle());
            assert_eq!(Arc::strong_count(&source), 1);
            assert_eq!(Arc::strong_count(&owner), 1);
        }
        assert_eq!(owner.lock().unwrap().store().state().completed, cycle + 1);
    }
    assert_eq!(outcome.runs, cycles * 2);
    let tape = owner.lock().unwrap().finish_recording();
    assert_eq!(tape.is_some(), limit.is_some());
    (outcome, tape)
}
