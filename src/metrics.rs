use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard};

/// Session-local counters share the consent generation of product metrics.
/// They contain no message, task identifiers, keys or wall-clock samples.
#[cfg(feature = "runtime-core")]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeCounters {
    pub rejected: u64,
    pub withdrawn: u64,
    pub peak_draining: usize,
    pub queue_full: u64,
    pub gaps: u64,
    pub resets: u64,
}

/// A bounded, opt-in buffer for a product's allowlisted metric enum.
pub struct Metrics<M> {
    enabled: bool,
    epoch: Arc<()>,
    limit: NonZeroUsize,
    dropped: u64,
    queue: VecDeque<M>,
    #[cfg(feature = "runtime-core")]
    counters: RuntimeCounters,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Batch<M> {
    pub events: Vec<M>,
    pub dropped: u64,
}

/// A new buffer starts disabled. By default it keeps the latest 64 events.
impl<M> Default for Metrics<M> {
    fn default() -> Self {
        Self::new(NonZeroUsize::new(64).unwrap())
    }
}

impl<M> Metrics<M> {
    pub fn new(limit: NonZeroUsize) -> Self {
        Self {
            enabled: false,
            epoch: Arc::new(()),
            limit,
            dropped: 0,
            queue: VecDeque::new(),
            #[cfg(feature = "runtime-core")]
            counters: RuntimeCounters::default(),
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Withdrawing consent discards any unsent data and loss counters.
    pub fn set_enabled(&mut self, enabled: bool) {
        if self.enabled && !enabled {
            self.epoch = Arc::new(());
        }
        self.enabled = enabled;
        if !enabled {
            self.queue.clear();
            self.dropped = 0;
            #[cfg(feature = "runtime-core")]
            {
                self.counters = RuntimeCounters::default();
            }
        }
    }

    /// Call once in the live executor, before fan-out to views.
    pub fn record(&mut self, metric: M) {
        self.push(metric);
    }

    fn push(&mut self, metric: M) -> Option<M> {
        if !self.enabled {
            return Some(metric);
        }
        let removed = if self.queue.len() == self.limit.get() {
            self.dropped = self.dropped.saturating_add(1);
            self.queue.pop_front()
        } else {
            None
        };
        self.queue.push_back(metric);
        removed
    }

    /// Destructive read for a single designated exporter.
    pub fn drain(&mut self) -> Batch<M> {
        Batch {
            events: self.queue.drain(..).collect(),
            dropped: std::mem::take(&mut self.dropped),
        }
    }
}

/// Collect one transition at a time through the same consent and eviction checks
/// as individual events. The sink never needs the raw input or state.
impl<M> Extend<M> for Metrics<M> {
    fn extend<T: IntoIterator<Item = M>>(&mut self, events: T) {
        if !self.enabled {
            return;
        }
        for event in events {
            self.record(event);
        }
    }
}

/// Scoped evidence that projection was authorized. Revoking consent
/// invalidates outstanding permits even after re-enabling this buffer.
#[derive(Debug)]
pub struct MetricPermit(Arc<()>);

/// Share one opt-in buffer between a serial writer and a designated exporter.
/// Each clone refers to the same consent setting, events and drop count.
/// When the owner already provides exclusive access, use [`Metrics`] directly.
///
/// ```
/// use rust_state::SharedMetrics;
/// let exporter = SharedMetrics::default();
/// let writer = exporter.clone();
/// exporter.set_enabled(true);
/// writer.record_all(vec!["saved"]);
/// assert_eq!(exporter.drain().events, ["saved"]);
/// assert!(exporter.drain().events.is_empty());
/// ```
pub struct SharedMetrics<M>(Arc<Mutex<Metrics<M>>>);

impl<M> Clone for SharedMetrics<M> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<M> Default for SharedMetrics<M> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

impl<M> SharedMetrics<M> {
    pub fn new(limit: NonZeroUsize) -> Self {
        Self(Arc::new(Mutex::new(Metrics::new(limit))))
    }

    fn lock(&self) -> MutexGuard<'_, Metrics<M>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Revocation clears unsent events and their loss count in the same operation.
    pub fn set_enabled(&self, enabled: bool) {
        let mut buffer = self.lock();
        if buffer.enabled && !enabled {
            buffer.epoch = Arc::new(());
        }
        buffer.enabled = enabled;
        if !enabled {
            buffer.dropped = 0;
            #[cfg(feature = "runtime-core")]
            {
                buffer.counters = RuntimeCounters::default();
            }
            let discarded = std::mem::take(&mut buffer.queue);
            drop(buffer);
            drop(discarded);
        }
    }

    pub fn permit(&self) -> Option<MetricPermit> {
        let buffer = self.lock();
        buffer.enabled.then(|| MetricPermit(buffer.epoch.clone()))
    }

    #[cfg(feature = "runtime-core")]
    pub(crate) fn count(&self, permit: &MetricPermit, update: impl FnOnce(&mut RuntimeCounters)) {
        let mut buffer = self.lock();
        if buffer.enabled && Arc::ptr_eq(&buffer.epoch, &permit.0) {
            update(&mut buffer.counters);
        }
    }

    #[cfg(feature = "runtime-core")]
    pub(crate) fn take_counters(&self) -> RuntimeCounters {
        std::mem::take(&mut self.lock().counters)
    }

    #[cfg(feature = "runtime-core")]
    pub(crate) fn take_all(&self) -> (Batch<M>, RuntimeCounters) {
        let mut buffer = self.lock();
        (buffer.drain(), std::mem::take(&mut buffer.counters))
    }

    /// Event destructors must be able to reenter the buffer.
    pub fn commit(&self, permit: MetricPermit, events: Vec<M>) {
        if events.is_empty() {
            return;
        }
        let mut discarded = Vec::new();
        let mut buffer = self.lock();
        if buffer.enabled && Arc::ptr_eq(&buffer.epoch, &permit.0) {
            for event in events {
                if let Some(old) = buffer.push(event) {
                    discarded.push(old);
                }
            }
        }
    }

    /// Move one transition's allowlisted metrics into the live buffer. No lock
    /// for empty steps. Event destructors run only after the lock is released.
    pub fn record_all(&self, events: Vec<M>) {
        if events.is_empty() {
            return;
        }
        if let Some(permit) = self.permit() {
            self.commit(permit, events);
        }
    }

    /// Consume the current batch once. Call on one designated exporter only.
    pub fn drain(&self) -> Batch<M> {
        self.lock().drain()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_buffers_skip_lazy_inputs() {
        let mut buffer = Metrics::<u8>::default();
        buffer.extend(std::iter::from_fn(|| panic!("disabled metrics evaluated")));
        assert!(buffer.drain().events.is_empty());
    }

    #[test]
    fn clones_share_consent_capacity_and_destructive_drain() {
        let exporter = SharedMetrics::default();
        let writer = exporter.clone();
        writer.record_all(vec![77]);
        exporter.set_enabled(true);
        writer.record_all((0..67).collect());
        let batch = exporter.drain();
        assert_eq!(batch.events, (3..67).collect::<Vec<_>>());
        assert_eq!(batch.dropped, 3);
        assert!(writer.drain().events.is_empty());
        writer.record_all((0..67).collect());
        exporter.set_enabled(false);
        writer.record_all(vec![99]);
        exporter.set_enabled(true);
        assert_eq!(
            exporter.drain(),
            Batch {
                events: vec![],
                dropped: 0
            }
        );
    }

    #[test]
    fn a_non_clone_event_is_always_released_outside_the_shared_lock() {
        struct Event(std::sync::Weak<Mutex<Metrics<Event>>>);
        impl Drop for Event {
            fn drop(&mut self) {
                assert!(self.0.upgrade().unwrap().try_lock().is_ok());
            }
        }
        let sink = SharedMetrics::new(NonZeroUsize::MIN);
        let event = || Event(Arc::downgrade(&sink.0));
        sink.clone().record_all(vec![event()]);
        sink.set_enabled(true);
        sink.record_all(vec![event(), event()]);
        sink.set_enabled(false);
    }

    #[test]
    fn per_transition_collection_preserves_order_consent_and_eviction_count() {
        let mut sink = Metrics::new(NonZeroUsize::new(2).unwrap());
        sink.extend([0, 1]);
        sink.set_enabled(true);
        sink.extend([2, 3]);
        sink.extend([4, 5, 6]);
        assert_eq!(
            sink.drain(),
            Batch {
                events: vec![5, 6],
                dropped: 3
            }
        );
        sink.extend([7, 8, 9]);
        sink.set_enabled(false);
        sink.set_enabled(true);
        sink.extend([10]);
        assert_eq!(
            sink.drain(),
            Batch {
                events: vec![10],
                dropped: 0
            }
        );
    }
}
