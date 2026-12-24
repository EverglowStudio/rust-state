//! Ordered, bounded diagnostics and notifications. A gap is a first class item,
//! never a silent skip. Durable decisions belong in the outstanding work table.
use futures_util::stream;
use rust_runtime::{BoxStream, SendOutsideWasm};
use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event<T> {
    Item { cursor: u64, value: T },
    Gap { after: u64, through: u64 },
}

struct Log<T> {
    values: VecDeque<T>,
    last: u64,
    closed: bool,
}

/// One log can have many independent readers and writer adapters. The owner
/// closes the log; queued events remain observable before end-of-stream.
pub struct EventLog<T> {
    log: Arc<Mutex<Log<T>>>,
    limit: usize,
    wake: watch::Sender<()>,
}
impl<T> Clone for EventLog<T> {
    fn clone(&self) -> Self {
        Self {
            log: self.log.clone(),
            limit: self.limit,
            wake: self.wake.clone(),
        }
    }
}
impl<T> EventLog<T> {
    pub fn new(limit: NonZeroUsize) -> Self {
        let log = Log {
            values: VecDeque::new(),
            last: 0,
            closed: false,
        };
        Self {
            log: Arc::new(Mutex::new(log)),
            limit: limit.get(),
            wake: watch::channel(()).0,
        }
    }
    pub fn cursor(&self) -> u64 {
        self.log.lock().unwrap().last
    }
    /// Returns None after close. Drop displaced values outside the lock.
    pub fn push(&self, value: T) -> Option<u64> {
        let (cursor, evicted) = self.push_deferred(value);
        if cursor.is_some() {
            self.notify();
        }
        drop(evicted);
        cursor
    }

    /// Append in strict caller-locked order, returning any evicted item for
    /// out-of-lock destruction. Caller must call [`Self::notify`] after unlocking.
    pub(crate) fn push_deferred(&self, value: T) -> (Option<u64>, Option<T>) {
        let mut log = self.log.lock().unwrap();
        if log.closed {
            return (None, Some(value));
        }
        let last = log.last.checked_add(1).expect("event cursor exhausted");
        let evicted = if log.values.len() == self.limit {
            log.values.pop_front()
        } else {
            None
        };
        log.values.push_back(value);
        log.last = last;
        (Some(last), evicted)
    }

    pub(crate) fn notify(&self) {
        self.wake.send_replace(());
    }
    pub fn close(&self) {
        self.log.lock().unwrap().closed = true;
        self.wake.send_replace(());
    }
}
impl<T: Clone + SendOutsideWasm + 'static> EventLog<T> {
    pub fn after(&self, cursor: u64) -> BoxStream<'static, Event<T>> {
        let state = (self.log.clone(), self.wake.subscribe(), cursor);
        Box::pin(stream::unfold(
            state,
            |(log, mut wake, mut cursor)| async move {
                loop {
                    wake.borrow_and_update();
                    let event = {
                        let log = log.lock().unwrap();
                        let base = log.last - log.values.len() as u64;
                        if cursor < base || cursor > log.last {
                            let after = cursor;
                            cursor = base;
                            Some(Event::Gap {
                                after,
                                through: base,
                            })
                        } else if cursor < log.last {
                            let value = log.values[(cursor - base) as usize].clone();
                            cursor += 1;
                            Some(Event::Item { cursor, value })
                        } else if log.closed {
                            return None;
                        } else {
                            None
                        }
                    };
                    if let Some(event) = event {
                        return Some((event, (log, wake, cursor)));
                    }
                    wake.changed().await.ok()?;
                }
            },
        ))
    }
}
