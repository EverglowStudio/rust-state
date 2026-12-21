//! Reversible delivery of keyed rows across a lossy watch channel.
//!
//! Positions in one batch refer to the final ordering. Applying a malformed
//! batch never changes the input. Keys must be unique within a list.
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum Change<K, T> {
    Remove(K),
    Insert { at: usize, value: T },
    Replace { at: usize, value: T },
    Move { key: K, at: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Delta<K, T> {
    pub generation: u64,
    pub base: u64,
    pub next: u64,
    pub changes: Vec<Change<K, T>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum ListUpdate<K, T> {
    Reset {
        generation: u64,
        revision: u64,
        rows: Vec<T>,
    },
    Patch(Delta<K, T>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevisionError {
    Gap,
    WrongGeneration,
    InvalidChange,
    DuplicateKey,
}

fn index<K: Ord, T>(
    rows: &[T],
    key: &impl Fn(&T) -> K,
) -> Result<BTreeMap<K, usize>, RevisionError> {
    let mut indices = BTreeMap::new();
    for (i, row) in rows.iter().enumerate() {
        if indices.insert(key(row), i).is_some() {
            return Err(RevisionError::DuplicateKey);
        }
    }
    Ok(indices)
}

impl<K: Ord + Clone, T: PartialEq + Clone> Delta<K, T> {
    /// Emit no row body for a move. Rows can be Arc-backed to share unchanged values.
    pub fn between(
        generation: u64,
        base: u64,
        old: &[T],
        next: u64,
        new: &[T],
        key: impl Fn(&T) -> K,
    ) -> Result<Self, RevisionError> {
        if next <= base {
            return Err(RevisionError::Gap);
        }
        let before = index(old, &key)?;
        let after = index(new, &key)?;
        let mut changes = Vec::new();
        for k in before.keys().filter(|k| !after.contains_key(*k)) {
            changes.push(Change::Remove(k.clone()));
        }
        // Existing rows that keep their relative order need no instruction,
        // even when a page was prepended or removed.
        let mut previous = None;
        for (at, row) in new.iter().enumerate() {
            let k = key(row);
            match before.get(&k) {
                None => changes.push(Change::Insert {
                    at,
                    value: row.clone(),
                }),
                Some(&i) if old[i] != *row => changes.push(Change::Replace {
                    at,
                    value: row.clone(),
                }),
                Some(&i) if previous.is_some_and(|prior| i < prior) => {
                    changes.push(Change::Move { key: k, at })
                }
                Some(&i) => previous = Some(i),
            }
        }
        Ok(Self {
            generation,
            base,
            next,
            changes,
        })
    }

    /// Repeated deliveries are idempotent. On a gap the caller must fetch a
    /// reset from the source associated with this subscription.
    pub fn apply(
        &self,
        generation: u64,
        revision: &mut u64,
        rows: &mut Vec<T>,
        key: impl Fn(&T) -> K,
    ) -> Result<bool, RevisionError> {
        if self.generation != generation {
            return Err(RevisionError::WrongGeneration);
        }
        if self.next <= *revision {
            return Ok(false);
        }
        if self.base != *revision || self.next <= self.base {
            return Err(RevisionError::Gap);
        }
        let before = index(rows, &key)?;
        let mut used = BTreeSet::new();
        let mut placed = BTreeMap::new();
        for change in &self.changes {
            let (k, position, value, exists) = match change {
                Change::Remove(k) => (k.clone(), None, None, true),
                Change::Insert { at, value } => (key(value), Some(*at), Some(value), false),
                Change::Replace { at, value } => (key(value), Some(*at), Some(value), true),
                Change::Move { key: k, at } => {
                    (k.clone(), Some(*at), before.get(k).map(|i| &rows[*i]), true)
                }
            };
            if before.contains_key(&k) != exists || !used.insert(k) {
                return Err(RevisionError::InvalidChange);
            }
            if let (Some(at), Some(row)) = (position, value) {
                if placed.insert(at, row).is_some() {
                    return Err(RevisionError::InvalidChange);
                }
            }
        }
        let mut kept = rows.iter().filter(|row| !used.contains(&key(row)));
        let mut result = Vec::with_capacity(rows.len());
        loop {
            if let Some(value) = placed.remove(&result.len()) {
                result.push(value.clone());
            } else if let Some(value) = kept.next() {
                result.push(value.clone());
            } else {
                break;
            }
        }
        if !placed.is_empty() {
            return Err(RevisionError::InvalidChange);
        }
        *rows = result;
        *revision = self.next;
        Ok(true)
    }
}

impl<K: Ord + Clone, T: PartialEq + Clone> ListUpdate<K, T> {
    pub fn apply(
        &self,
        generation: u64,
        revision: &mut u64,
        rows: &mut Vec<T>,
        key: impl Fn(&T) -> K,
    ) -> Result<bool, RevisionError> {
        match self {
            Self::Patch(delta) => delta.apply(generation, revision, rows, key),
            Self::Reset {
                generation: source,
                revision: next,
                rows: values,
            } => {
                if *source != generation {
                    return Err(RevisionError::WrongGeneration);
                }
                if *next < *revision || (*next == *revision && rows == values) {
                    return Ok(false);
                }
                index(values, &key)?;
                rows.clone_from(values);
                *revision = *next;
                Ok(true)
            }
        }
    }
}
