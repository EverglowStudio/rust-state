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
