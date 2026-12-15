use rust_state::{Context, Feature, Input, TaskId, TestStore};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Lookup {
    pending: Option<TaskId>,
}

impl Feature for Lookup {
    const SCHEMA: &'static str = "lookup/v1";
    type Intent = &'static str;
    type Work = &'static str;
    type Reply = bool;
    type View = bool;
    type Fact = ();
    type Metric = ();

    fn view(&self) -> bool {
        self.pending.is_some()
    }

    fn accepts(&self, _: TaskId, valid: &bool) -> bool {
        *valid
    }

    fn reduce(&mut self, input: &Input<&'static str, bool>, cx: &mut Context<&'static str, ()>) {
        match input {
            Input::Send("") => cx.cancel_slot(&mut self.pending),
            Input::Send(query) => {
                cx.run_latest(&mut self.pending, query);
            }
            Input::Receive { .. } => self.pending = None,
        }
    }
}

#[test]
fn clearing_the_query_cancels_once_and_ignores_a_late_reply() {
    let mut store = TestStore::new(Lookup::default(), false);
    let id = store.send("rust", |e| {
        let id = e.run("rust");
        e.state.pending = Some(id);
        *e.view = true;
        id
    });
    store.send("", |e| {
        e.cancel(id);
        e.state.pending = None;
        *e.view = false;
    });
    store.send("", |_| {});
    store.late(id, true);
    store.finish();
}

#[cfg(all(feature = "runtime", not(target_arch = "wasm32")))]
mod engine {
    use super::*;
    use futures_util::{FutureExt, StreamExt};
    use rust_state::{ActorError, BoxStream, Engine, Mismatch, Published};
    use std::{num::NonZeroUsize, time::Duration};
    use tokio::{sync::oneshot, time::timeout};

    const LIMIT: NonZeroUsize = NonZeroUsize::new(4).unwrap();

    #[test]
    fn native_caller_can_drive_a_recording_without_entering_tokio() {
        assert!(tokio::runtime::Handle::try_current().is_err());
        futures_executor::block_on(async {
            let engine = Engine::record(Lookup::default(), |_| async { true }, LIMIT).unwrap();
            let mut stream = engine.updates();
            engine.dispatch("rust").await.unwrap();
            while stream.next().await.unwrap().unwrap().view {}
            let recording = engine.finish_recording().await.unwrap().unwrap();
            assert_eq!(recording.steps(), 2);
            assert_eq!(recording.replay().unwrap(), Lookup::default());
            assert!(stream.next().await.is_none());
        });
    }

    #[tokio::test]
    async fn a_live_engine_stays_open_when_asked_for_a_recording() {
        let engine = Engine::start(Lookup::default(), |_| async { true }).unwrap();
        assert!(engine.finish_recording().await.unwrap().is_none());
        engine.dispatch("rust").await.unwrap();
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cancelling_a_wait_allows_a_retry_and_only_one_reader_takes_the_recording() {
        timeout(Duration::from_secs(2), async {
            let (signal, dropped) = oneshot::channel::<()>();
            let mut signal = Some(signal);
            let engine = Engine::record(
                Lookup::default(),
                move |_| {
                    let guard = signal.take();
                    async move {
                        let _guard = guard;
                        std::future::pending().await
                    }
                },
                LIMIT,
            )
            .unwrap();
            let mut stream: BoxStream<'_, Result<Published<bool>, ActorError>> = engine.updates();
            engine.dispatch("rust").await.unwrap();
            assert!(stream.next().await.unwrap().unwrap().view);

            // On this single-threaded runtime the actor cannot stop in the first poll.
            assert!(engine.finish_recording().now_or_never().is_none());
            let (a, b) = tokio::join!(engine.finish_recording(), engine.finish_recording());
            let recording = match (a.unwrap(), b.unwrap()) {
                (Some(tape), None) | (None, Some(tape)) => tape,
                _ => panic!("expected one recording"),
            };
            assert!(engine.finish_recording().await.unwrap().is_none());
            assert!(dropped.await.is_err());
            assert!(stream.next().await.is_none());
            assert_eq!(
                recording.verify().unwrap_err().mismatch,
                Mismatch::Unfinished(1)
            );
            assert!(recording.replay_prefix().unwrap().pending.is_some());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_failed_writer_never_returns_a_successful_recording() {
        timeout(Duration::from_secs(2), async {
            let engine = Engine::record(Lookup::default(), |_| async { false }, LIMIT).unwrap();
            let mut stream = engine.updates();
            engine.dispatch("rust").await.unwrap();
            while let Some(Ok(_)) = stream.next().await {}
            assert!(engine.finish_recording().await.is_err());
            assert!(engine.finish_recording().await.is_err());
        })
        .await
        .unwrap();
    }
}
