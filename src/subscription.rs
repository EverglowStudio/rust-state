//! Keyed lifetime decisions. Executors retain all handles and cancellation tokens.
use crate::{Context, TaskId};
#[cfg(feature = "subscriptions")]
use std::collections::BTreeMap;
use std::collections::BTreeSet;

#[cfg(feature = "subscriptions")]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Subscription<K> {
    pub key: K,
    pub generation: u64,
}

#[cfg(feature = "subscriptions")]
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct SubscriptionChanges<K> {
    pub stop: Vec<Subscription<K>>,
    pub start: Vec<Subscription<K>>,
}

/// Stable keys retain their source. Reopening the same key never reuses a generation.
#[cfg(feature = "subscriptions")]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(
        deny_unknown_fields,
        bound(
            serialize = "K: serde::Serialize + Ord",
            deserialize = "K: serde::Deserialize<'de> + Ord"
        )
    )
)]
pub struct Subscriptions<K> {
    last: u64,
    active: BTreeMap<K, u64>,
}

#[cfg(feature = "subscriptions")]
impl<K> Default for Subscriptions<K> {
    fn default() -> Self {
        Self {
            last: 0,
            active: BTreeMap::new(),
        }
    }
}

#[cfg(feature = "subscriptions")]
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

/// Completion for a different slot, an earlier generation or an already drained source.
#[cfg(feature = "subscriptions")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StaleDrain;

/// One live source per resource key. The second component holds an immutable
/// parameter revision or another small identity. Replacing it first requests a
/// stop. Until the owner confirms actual release, only the last demand survives.
/// Different resources drain independently.
#[cfg(feature = "subscriptions")]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(
        deny_unknown_fields,
        bound(
            serialize = "K: serde::Serialize + Ord, P: serde::Serialize",
            deserialize = "K: serde::Deserialize<'de> + Ord, P: serde::Deserialize<'de>"
        )
    )
)]
pub struct ExclusiveSubscriptions<K, P> {
    last: u64,
    active: BTreeMap<K, (P, u64)>,
    draining: BTreeMap<K, (P, u64)>,
    waiting: BTreeMap<K, P>,
}

#[cfg(feature = "subscriptions")]
impl<K, P> Default for ExclusiveSubscriptions<K, P> {
    fn default() -> Self {
        Self {
            last: 0,
            active: BTreeMap::new(),
            draining: BTreeMap::new(),
            waiting: BTreeMap::new(),
        }
    }
}

#[cfg(feature = "subscriptions")]
impl<K: Ord + Clone, P: Eq + Clone> ExclusiveSubscriptions<K, P> {
    pub fn is_current(&self, source: &Subscription<(K, P)>) -> bool {
        let (key, params) = &source.key;
        self.active
            .get(key)
            .is_some_and(|(live, generation)| live == params && *generation == source.generation)
    }

    pub fn draining_len(&self) -> usize {
        self.draining.len()
    }

    fn start(&mut self, key: K, params: P) -> Subscription<(K, P)> {
        self.last = self
            .last
            .checked_add(1)
            .expect("subscription generation exhausted");
        self.active.insert(key.clone(), (params.clone(), self.last));
        Subscription {
            key: (key, params),
            generation: self.last,
        }
    }

    pub fn reconcile(&mut self, mut wanted: BTreeMap<K, P>) -> SubscriptionChanges<(K, P)> {
        let mut stop = Vec::new();
        self.active.retain(|key, (params, generation)| {
            if wanted.get(key) == Some(params) {
                wanted.remove(key);
                return true;
            }
            stop.push(Subscription {
                key: (key.clone(), params.clone()),
                generation: *generation,
            });
            self.draining
                .insert(key.clone(), (params.clone(), *generation));
            false
        });
        let mut start = Vec::new();
        self.waiting.clear();
        for (key, params) in wanted {
            if self.draining.contains_key(&key) {
                self.waiting.insert(key, params);
            } else {
                start.push(self.start(key, params));
            }
        }
        SubscriptionChanges { stop, start }
    }

    /// Only the executor that has joined/released this source may acknowledge it.
    /// On cleanup failure keep the stop pending until release is established.
    pub fn drained(
        &mut self,
        source: &Subscription<(K, P)>,
    ) -> Result<Option<Subscription<(K, P)>>, StaleDrain> {
        let (key, params) = &source.key;
        match self.draining.get(key) {
            Some((previous, generation))
                if previous == params && *generation == source.generation => {}
            _ => return Err(StaleDrain),
        }
        self.draining.remove(key);
        Ok(self
            .waiting
            .remove(key)
            .map(|next| self.start(key.clone(), next)))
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
