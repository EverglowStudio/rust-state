use rust_state::{Context, Feature, Input, TaskId, TestStore};

#[cfg_attr(feature = "qa", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Lookup {
    pending: Option<TaskId>,
}

impl Feature for Lookup {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    const SCHEMA: &'static str = "lookup/v1";
    type Intent = String;
    type Work = String;
    type Reply = bool;
    type View = bool;
    type Fact = ();
    type Metric = ();

    fn view(&self) -> bool {
        self.pending.is_some()
    }

    fn accepts(&self, _: TaskId, _: &Self::ExpectedReply, valid: &bool) -> bool {
        *valid
    }

    fn reduce(&mut self, input: &Input<String, bool>, cx: &mut Context<String, ()>) {
        match input {
            Input::Send(value) if value.is_empty() => cx.cancel_slot(&mut self.pending),
            Input::Send(query) => {
                cx.run_latest(&mut self.pending, query.clone());
            }
            Input::Receive { .. } => self.pending = None,
        }
    }
}

#[test]
fn clearing_the_query_cancels_once_and_ignores_a_late_reply() {
    let mut store = TestStore::new(Lookup::default(), false);
    let id = store.send("rust".into(), |e| {
        *e.view = true;
        e.run_latest(|s| &mut s.pending, "rust".into())
    });
    store.send("".into(), |e| {
        e.cancel_slot(|s| &mut s.pending);
        *e.view = false;
    });
    store.send("".into(), |_| {});
    store.late(id, true);
    store.finish();
}

#[cfg(all(feature = "runtime", feature = "qa", not(target_arch = "wasm32")))]
mod engine {
    use super::*;
    use futures_util::{FutureExt, StreamExt, TryStreamExt, poll};
    use rust_state::{ActorError, BoxStream, Engine, Mismatch, Published};
    use std::{num::NonZeroUsize, time::Duration};
    use tokio::{sync::oneshot, time::timeout};

    const LIMIT: rust_state::QaLimits = rust_state::QaLimits::new(
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(65536).unwrap(),
    );

    #[test]
    fn native_caller_can_drive_a_recording_without_entering_tokio() {
        assert!(tokio::runtime::Handle::try_current().is_err());
        futures_executor::block_on(async {
            let engine = Engine::record(
                Lookup::default(),
                |_| async { true },
                rust_state::QaMode::Full,
                LIMIT,
            )
            .unwrap();
            let mut stream = engine.updates();
            engine.dispatch("rust".into()).await.unwrap();
            while stream.next().await.unwrap().unwrap().view {}
            let recording = engine.finish_recording().await.unwrap().unwrap();
            assert_eq!(recording.steps(), 2);
            assert_eq!(recording.replay().unwrap(), Lookup::default());
            assert!(stream.next().await.is_none());
        });
    }

    #[tokio::test]
    async fn finishing_while_the_driver_is_built_preserves_the_published_prefix() {
        let (entered, started) = oneshot::channel();
        let mut entered = Some(entered);
        let (release, gate) = std::sync::mpsc::channel();
        let driver = move |_, _, token| {
            entered.take().unwrap().send(token).unwrap();
            gate.recv_timeout(Duration::from_secs(2)).unwrap();
            async { panic!("work rejected by close must not run") }
        };
        // Start the writer outside this single-threaded runtime so the reader
        // can close it while the driver is still constructing its future.
        let engine = std::thread::spawn(move || {
            Engine::builder(Lookup::default())
                .record(rust_state::QaMode::Full, LIMIT)
                .unwrap()
                .start(driver)
        })
        .join()
        .unwrap()
        .unwrap();
        timeout(Duration::from_secs(2), async {
            let mut stream = engine.updates();
            let mut dispatch = std::pin::pin!(engine.dispatch("rust".into()));
            assert!(poll!(&mut dispatch).is_pending());
            let token = started.await.unwrap();
            assert!(stream.next().await.unwrap().unwrap().view);

            let mut finish = std::pin::pin!(engine.finish_recording());
            assert!(poll!(&mut finish).is_pending());
            release.send(()).unwrap();
            let recording = finish.await.unwrap().unwrap();
            assert_eq!(dispatch.await, Err(ActorError::Cancelled));
            assert!(token.is_cancelled());
            let report = engine.begin_close().wait().await;
            assert!(report.is_clean());
            assert_eq!(report.first_failure, None);
            assert_eq!(report.cancelled, 1);
            assert_eq!(recording.steps(), 1);
            assert_eq!(
                recording.replay().unwrap_err().mismatch,
                Mismatch::Unfinished(1)
            );
            assert!(
                recording
                    .replay_prefix(&[1], &[])
                    .unwrap()
                    .pending
                    .is_some()
            );
            assert!(engine.finish_recording().await.unwrap().is_none());
            assert!(stream.next().await.is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_live_engine_stays_open_when_asked_for_a_recording() {
        let engine = Engine::start(Lookup::default(), |_| async { true }).unwrap();
        assert!(engine.finish_recording().await.unwrap().is_none());
        engine.dispatch("rust".into()).await.unwrap();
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
                rust_state::QaMode::Full,
                LIMIT,
            )
            .unwrap();
            let mut stream: BoxStream<'_, Result<Published<bool>, ActorError>> = engine.updates();
            engine.dispatch("rust".into()).await.unwrap();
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
                recording.replay().unwrap_err().mismatch,
                Mismatch::Unfinished(1)
            );
            assert!(
                recording
                    .replay_prefix(&[1], &[])
                    .unwrap()
                    .pending
                    .is_some()
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_failed_writer_never_returns_a_successful_recording() {
        timeout(Duration::from_secs(2), async {
            let engine = Engine::record(
                Lookup::default(),
                |_| async { false },
                rust_state::QaMode::Full,
                LIMIT,
            )
            .unwrap();
            let mut stream = engine.updates();
            engine.dispatch("rust".into()).await.unwrap();
            let error = stream.by_ref().try_collect::<Vec<_>>().await.unwrap_err();
            assert_eq!(error, ActorError::ExecutorStopped);
            assert!(stream.next().await.is_none());
            assert_eq!(
                engine.finish_recording().await.unwrap_err(),
                rust_state::RecordingError::Runtime(error)
            );
            assert_eq!(
                engine.finish_recording().await.unwrap_err(),
                rust_state::RecordingError::Runtime(error)
            );
        })
        .await
        .unwrap();
    }
}
