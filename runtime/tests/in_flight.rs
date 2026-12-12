use futures_util::FutureExt;
use rust_state_core::TaskId;
use rust_state_uniffi::{InFlight, Ticket};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

type Response = Result<String, String>;

#[derive(Default)]
struct Registry {
    jobs: InFlight<Response>,
    settled: Vec<(TaskId, Option<Response>)>,
}

fn wait(
    registry: &Arc<Mutex<Registry>>,
    ticket: Ticket<Response>,
) -> impl Future<Output = Response> + 'static + use<> {
    let registry = registry.clone();
    ticket.wait(move |id, result| {
        let mut registry = registry.try_lock().expect("callback must run outside lock");
        if registry.jobs.settle(id, result) {
            registry.settled.push((id, result.cloned()));
        }
    })
}

#[test]
fn completion_and_original_error_reach_every_waiter_but_settle_once() {
    for result in [Ok("accepted".to_owned()), Err("server denial".to_owned())] {
        let registry = Arc::new(Mutex::new(Registry::default()));
        let (send, recv) = oneshot::channel();
        let (first, second) = {
            let mut state = registry.lock().unwrap();
            let first = state.jobs.start(1, async { recv.await.unwrap() });
            (first, state.jobs.join(1))
        };
        let mut first = Box::pin(wait(&registry, first));
        assert!(first.as_mut().now_or_never().is_none());
        let second = wait(&registry, second);
        send.send(result.clone()).unwrap();
        assert_eq!(second.now_or_never(), Some(result.clone()));
        assert!(registry.lock().unwrap().jobs.is_empty());
        assert_eq!(first.now_or_never(), Some(result.clone()));
        assert_eq!(registry.lock().unwrap().settled, [(1, Some(result))]);
    }
}

#[test]
fn one_waiter_can_leave_before_poll_and_the_last_drop_releases_the_work() {
    let registry = Arc::new(Mutex::new(Registry::default()));
    let (send, recv) = oneshot::channel();
    let (first, second) = {
        let mut state = registry.lock().unwrap();
        let first = state.jobs.start(1, async { recv.await.unwrap() });
        (first, state.jobs.join(1))
    };
    let first = wait(&registry, first);
    let second = wait(&registry, second);
    drop(first);
    assert!(!send.is_closed());
    assert!(registry.lock().unwrap().settled.is_empty());
    assert!(second.now_or_never().is_none());
    assert!(send.is_closed());
    assert_eq!(registry.lock().unwrap().settled, [(1, None)]);
    assert!(registry.lock().unwrap().jobs.is_empty());
}

#[test]
fn dropping_unpolled_dependent_work_can_reenter_the_same_registry() {
    let registry = Arc::new(Mutex::new(Registry::default()));
    let (send, recv) = oneshot::channel();
    let first = registry
        .lock()
        .unwrap()
        .jobs
        .start(1, async { recv.await.unwrap() });
    let dependent = registry
        .lock()
        .unwrap()
        .jobs
        .start(2, wait(&registry, first));
    let dependent = wait(&registry, dependent);
    drop(dependent);
    assert!(send.is_closed());
    assert_eq!(registry.lock().unwrap().settled, [(2, None), (1, None)]);
    assert!(registry.lock().unwrap().jobs.is_empty());
    assert_eq!(Arc::strong_count(&registry), 1);
}

#[test]
fn a_caller_can_join_between_the_final_poll_and_settlement() {
    let mut jobs = InFlight::default();
    let ticket = jobs.start(1, async { 42 });
    let mut late = None;
    let first = ticket.wait(|id, result| {
        late = Some(jobs.join(id));
        assert!(jobs.settle(id, result));
    });
    assert_eq!(first.now_or_never(), Some(42));
    let late = late
        .unwrap()
        .wait(|id, result| assert!(!jobs.settle(id, result)));
    assert_eq!(late.now_or_never(), Some(42));
    assert!(jobs.is_empty());
}
