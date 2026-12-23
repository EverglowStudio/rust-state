//! Logical-clock trailing-edge debounce slot built on [`Context::run_latest`].
use crate::{Context, TaskId};

/// Logical deadline emitted by [`DebounceSlot::schedule`].
///
/// Real hosts wait with a monotonic [`Clock`]; deterministic tests and replays
/// advance their logical clock to `deadline_ms` with zero wall-clock waiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct DebounceDeadline {
    pub scheduled_at_ms: u64,
    pub delay_ms: u64,
    pub deadline_ms: u64,
}

/// Pure, replayable trailing-edge debounce slot backed by [`Context::run_latest`].
///
/// Rapid calls to [`Self::schedule`] cancel the previous timer task and coalesce
/// to the newest value and deadline. Calling [`Self::cancel`] or [`Self::flush`]
/// retires the active timer via [`Context::cancel_slot`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct DebounceSlot<T> {
    delay_ms: u64,
    task: Option<TaskId>,
    deadline_ms: Option<u64>,
    pending: Option<T>,
}

impl<T> DebounceSlot<T> {
    pub fn new(delay_ms: u64) -> Self {
        Self {
            delay_ms,
            task: None,
            deadline_ms: None,
            pending: None,
        }
    }

    /// Construct an expected scheduled state for deterministic [`crate::TestStore`] assertions.
    pub fn with_pending(delay_ms: u64, task: TaskId, deadline_ms: u64, value: T) -> Self {
        Self {
            delay_ms,
            task: Some(task),
            deadline_ms: Some(deadline_ms),
            pending: Some(value),
        }
    }

    pub fn delay_ms(&self) -> u64 {
        self.delay_ms
    }

    pub fn set_delay_ms(&mut self, delay_ms: u64) {
        self.delay_ms = delay_ms;
    }

    pub fn task(&self) -> Option<TaskId> {
        self.task
    }

    pub fn deadline_ms(&self) -> Option<u64> {
        self.deadline_ms
    }

    pub fn pending(&self) -> Option<&T> {
        self.pending.as_ref()
    }

    pub fn is_pending(&self) -> bool {
        self.task.is_some()
    }

    /// True when `id` matches the currently scheduled debounce timer.
    pub fn is_active(&self, id: TaskId) -> bool {
        self.task == Some(id)
    }

    /// True when `id` is the active timer and logical time `now_ms` has reached its deadline.
    pub fn is_due(&self, id: TaskId, now_ms: u64) -> bool {
        self.task == Some(id) && self.deadline_ms.is_some_and(|deadline| now_ms >= deadline)
    }

    /// Schedule (or replace) the debounced value, cancelling any superseded timer via
    /// [`Context::run_latest`] and returning the newly allocated [`TaskId`].
    pub fn schedule<W, F>(
        &mut self,
        value: T,
        cx: &mut Context<W, F>,
        make_work: impl FnOnce(DebounceDeadline) -> W,
    ) -> TaskId {
        let scheduled_at_ms = cx.now_ms();
        let deadline_ms = scheduled_at_ms.saturating_add(self.delay_ms);
        self.pending = Some(value);
        self.deadline_ms = Some(deadline_ms);
        let work = make_work(DebounceDeadline {
            scheduled_at_ms,
            delay_ms: self.delay_ms,
            deadline_ms,
        });
        cx.run_latest(&mut self.task, work)
    }

    /// Handle completion of debounce timer `id` at `cx.now_ms()`.
    ///
    /// - If `id` is not the active timer, returns `None`.
    /// - If `cx.now_ms() >= deadline_ms`, clears the slot and returns `Some(value)` once.
    /// - If the timer fired prematurely (`cx.now_ms() < deadline_ms`), the prior task was
    ///   already retired by [`crate::Store`]; rearms a fresh timer task for the remaining
    ///   logical delay (`deadline_ms - cx.now_ms()`) targeting the exact original
    ///   `deadline_ms`, so advancing to `deadline_ms` fires the pending value without
    ///   requiring another edit.
    pub fn fire<W, F>(
        &mut self,
        id: TaskId,
        cx: &mut Context<W, F>,
        make_work: impl FnOnce(DebounceDeadline) -> W,
    ) -> Option<T> {
        if self.task != Some(id) {
            return None;
        }
        let deadline_ms = self.deadline_ms?;
        let now_ms = cx.now_ms();
        if now_ms >= deadline_ms {
            self.task = None;
            self.deadline_ms = None;
            return self.pending.take();
        }
        // The Store has already retired `id`; schedule a replacement for the remaining delay
        // without emitting a redundant Cancel for `id`.
        let remaining_ms = deadline_ms - now_ms;
        let rearmed = cx.run(make_work(DebounceDeadline {
            scheduled_at_ms: now_ms,
            delay_ms: remaining_ms,
            deadline_ms,
        }));
        self.task = Some(rearmed);
        None
    }

    /// Cancel any pending timer via [`Context::cancel_slot`] and discard the pending value
    /// (returning it if the caller needs to inspect it). Repeated calls are a no-op.
    pub fn cancel<W, F>(&mut self, cx: &mut Context<W, F>) -> Option<T> {
        cx.cancel_slot(&mut self.task);
        self.deadline_ms = None;
        self.pending.take()
    }

    /// Cancel any pending timer via [`Context::cancel_slot`] and immediately take the
    /// coalesced value for synchronous submission (for example on explicit submit or close).
    pub fn flush<W, F>(&mut self, cx: &mut Context<W, F>) -> Option<T> {
        self.cancel(cx)
    }
}
