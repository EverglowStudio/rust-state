//! Keyed lifetime decisions. Executors retain all handles and cancellation tokens.
use crate::{Context, TaskId};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Subscription<K> {
    pub key: K,
    pub generation: u64,
}

#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct SubscriptionChanges<K> {
    pub stop: Vec<Subscription<K>>,
    pub start: Vec<Subscription<K>>,
}

/// Stable keys retain their source. Reopening the same key never reuses a generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subscriptions<K> {
    last: u64,
    active: BTreeMap<K, u64>,
}

impl<K> Default for Subscriptions<K> {
    fn default() -> Self {
        Self {
            last: 0,
            active: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone> Subscriptions<K> {
    pub fn current(&self, key: &K) -> Option<Subscription<K>> {
        self.active.get(key).map(|&generation| Subscription {
            key: key.clone(),
            generation,
        })
    }

    pub fn is_current(&self, source: &Subscription<K>) -> bool {
        self.active.get(&source.key) == Some(&source.generation)
    }

    pub fn reconcile(&mut self, keys: impl IntoIterator<Item = K>) -> SubscriptionChanges<K> {
        let wanted: BTreeSet<_> = keys.into_iter().collect();
        let mut stop = Vec::new();
        self.active.retain(|key, generation| {
            if wanted.contains(key) {
                return true;
            }
            stop.push(Subscription {
                key: key.clone(),
                generation: *generation,
            });
            false
        });
        let mut start = Vec::new();
        for key in wanted {
            if self.active.contains_key(&key) {
                continue;
            }
            self.last = self
                .last
                .checked_add(1)
                .expect("subscription generation exhausted");
            self.active.insert(key.clone(), self.last);
            start.push(Subscription {
                key,
                generation: self.last,
            });
        }
        SubscriptionChanges { stop, start }
    }
}

/// Child identity and the exact task IDs issued in that lifetime. The root
/// retains the allocator. On replacement retire children before publication.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Scope<K> {
    key: Option<K>,
    generation: u64,
    tasks: BTreeSet<TaskId>,
}

impl<K> Default for Scope<K> {
    fn default() -> Self {
        Self {
            key: None,
            generation: 0,
            tasks: BTreeSet::new(),
        }
    }
}

impl<K: PartialEq> Scope<K> {
    pub fn transition<W, F>(&mut self, next: Option<K>, cx: &mut Context<W, F>) -> bool {
        if next == self.key {
            return false;
        }
        self.restart(next, cx);
        true
    }
    /// An explicit reload retires the old scope even when its key is unchanged.
    pub fn restart<W, F>(&mut self, next: Option<K>, cx: &mut Context<W, F>) {
        for id in std::mem::take(&mut self.tasks) {
            cx.cancel(id);
        }
        self.key = next;
        self.generation = self
            .generation
            .checked_add(1)
            .expect("scope generation exhausted");
    }
    pub fn tasks(&self) -> &BTreeSet<TaskId> {
        &self.tasks
    }
    pub fn track(&mut self, id: TaskId) {
        self.tasks.insert(id);
    }
    pub fn retire(&mut self, id: TaskId) -> bool {
        self.tasks.remove(&id)
    }
    pub fn key(&self) -> Option<&K> {
        self.key.as_ref()
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
}
