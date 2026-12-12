use std::collections::VecDeque;
use std::num::NonZeroUsize;

/// A bounded, opt-in buffer for a product's allowlisted metric enum.
pub struct Metrics<M> {
    enabled: bool,
    limit: NonZeroUsize,
    dropped: u64,
    queue: VecDeque<M>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Batch<M> {
    pub events: Vec<M>,
    pub dropped: u64,
}

impl<M> Metrics<M> {
    pub fn new(limit: NonZeroUsize) -> Self {
        Self {
            enabled: false,
            limit,
            dropped: 0,
            queue: VecDeque::new(),
        }
    }

    /// Withdrawing consent discards any unsent data and loss counters.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.queue.clear();
            self.dropped = 0;
        }
    }

    /// Call once in the live executor, before fan-out to views.
    pub fn record(&mut self, metric: M) {
        if !self.enabled {
            return;
        }
        if self.queue.len() == self.limit.get() {
            self.queue.pop_front();
            self.dropped = self.dropped.saturating_add(1);
        }
        self.queue.push_back(metric);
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
        for event in events {
            self.record(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
