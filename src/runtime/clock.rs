//! Relative time only. Unix time, entropy and command IDs belong in domain inputs.
use crate::DebounceDeadline;
use rust_runtime::{BoxFuture, CancellationToken, SendOutsideWasm, SyncOutsideWasm};
use std::time::Duration;
use tokio::sync::watch;
use web_time::Instant;

/// Sampling and scheduling share a domain. A clock is sampled at the writer.
pub trait Clock: SendOutsideWasm + SyncOutsideWasm + 'static {
    fn now_ms(&self) -> u64;
    fn sleep_until(&self, deadline_ms: u64) -> BoxFuture<'static, ()>;
}

#[derive(Clone)]
pub struct MonotonicClock(Instant);
impl Default for MonotonicClock {
    fn default() -> Self {
        Self(Instant::now())
    }
}
impl Clock for MonotonicClock {
    fn now_ms(&self) -> u64 {
        self.0.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
    }
    fn sleep_until(&self, deadline_ms: u64) -> BoxFuture<'static, ()> {
        let start = self.clone();
        Box::pin(async move {
            rust_runtime::sleep(Duration::from_millis(
                deadline_ms.saturating_sub(start.now_ms()),
            ))
            .await;
        })
    }
}

/// A monotonic clock with race-free timers. Advancing before the first poll
/// still wakes the timer. No executor, wall-clock read or real sleep required.
#[derive(Clone)]
pub struct ManualClock(watch::Sender<u64>);
impl Default for ManualClock {
    fn default() -> Self {
        Self::new(0)
    }
}
impl ManualClock {
    pub fn new(ms: u64) -> Self {
        Self(watch::channel(ms).0)
    }
    pub fn advance_to(&self, ms: u64) -> bool {
        self.0.send_if_modified(|current| {
            if ms <= *current {
                return false;
            }
            *current = ms;
            true
        })
    }
}
impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        *self.0.borrow()
    }
    fn sleep_until(&self, deadline_ms: u64) -> BoxFuture<'static, ()> {
        let mut tick = self.0.subscribe();
        // A timer is a clock owner until it fires or is dropped.
        let source = self.clone();
        Box::pin(async move {
            let _source = source;
            let _ = tick.wait_for(|ms| *ms >= deadline_ms).await;
        })
    }
}

/// Wait on `clock` until `deadline.deadline_ms` is reached, or return `false`
/// immediately if `cancel` is triggered.
///
/// Works identically with [`MonotonicClock`] in production and [`ManualClock`]
/// for deterministic zero-wait tests and replay.
pub async fn drive_debounce<C: Clock>(
    clock: &C,
    deadline: DebounceDeadline,
    cancel: CancellationToken,
) -> bool {
    drive_debounce_with_epoch(clock, 0, deadline, cancel).await
}

/// Variant of [`drive_debounce`] for an [`Engine::from_store`] session resumed
/// with a non-zero initial logical time `epoch_ms`.
pub async fn drive_debounce_with_epoch<C: Clock>(
    clock: &C,
    epoch_ms: u64,
    deadline: DebounceDeadline,
    cancel: CancellationToken,
) -> bool {
    let target = deadline.deadline_ms.saturating_sub(epoch_ms);
    let mut timer = clock.sleep_until(target);
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        _ = &mut timer => true,
    }
}
