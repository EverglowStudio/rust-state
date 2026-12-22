//! Reversible delivery of keyed rows across a lossy watch channel.
//!
//! Positions in one batch refer to the final ordering. Applying a malformed
//! batch never changes the input. Keys must be unique within a list.
use std::collections::{BTreeMap, BTreeSet, HashMap};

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

/// Ordered, validated display edits. Copy ranges address the previous immutable
/// snapshot. Inserted values borrow the delta and can be encoded in a single batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListSegment<'a, T> {
    Copy { start: usize, len: usize },
    Values(Vec<&'a T>),
}

/// A producer's immutable row index. Construct once per snapshot. Consumers of
/// untrusted edits must instead use [Delta::apply] or [Delta::segments].
/// Positions refer to the ordered input, never to the table's iteration order.
pub struct IndexedRows<K, T> {
    rows: Vec<(K, T)>,
    positions: HashMap<K, usize>,
}

impl<K: std::hash::Hash + Eq + Clone, T> IndexedRows<K, T> {
    /// Reject duplicate identities even on a reset. Prefer cheap, shared keys.
    pub fn new(rows: impl IntoIterator<Item = (K, T)>) -> Result<Self, RevisionError> {
        let rows: Vec<_> = rows.into_iter().collect();
        let mut positions = HashMap::with_capacity(rows.len());
        for (i, (key, _)) in rows.iter().enumerate() {
            if positions.insert(key.clone(), i).is_some() {
                return Err(RevisionError::DuplicateKey);
            }
        }
        Ok(Self { rows, positions })
    }

    pub fn rows(&self) -> &[(K, T)] {
        &self.rows
    }

    /// Compare two already validated snapshots of the same scope. The caller
    /// checks the generation and cursor first. Equality can refer to distinct
    /// backing buffers, e.g. slices of encoded rows in each snapshot.
    pub fn segments<'a>(
        &self,
        next: &'a Self,
        same: impl Fn(&T, &T) -> bool,
    ) -> Vec<ListSegment<'a, T>> {
        let mut result = Vec::new();
        for (at, (key, value)) in next.rows.iter().enumerate() {
            let position = match self.rows.get(at) {
                Some((prior, _)) if key == prior => Some(at),
                _ => self.positions.get(key).copied(),
            };
            match position {
                Some(i) if same(&self.rows[i].1, value) => ListSegment::copy(&mut result, i),
                _ => ListSegment::value(&mut result, value),
            }
        }
        result
    }
}

impl<'a, T> ListSegment<'a, T> {
    fn copy(plan: &mut Vec<Self>, old: usize) {
        match plan.last_mut() {
            Some(Self::Copy { start, len }) if *start + *len == old => *len += 1,
            _ => plan.push(Self::Copy { start: old, len: 1 }),
        }
    }

    fn value(plan: &mut Vec<Self>, value: &'a T) {
        if let Some(Self::Values(values)) = plan.last_mut() {
            values.push(value);
        } else {
            plan.push(Self::Values(vec![value]));
        }
    }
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
        let Some(segments) = self.segments(generation, *revision, rows, key)? else {
            return Ok(false);
        };
        let mut result = Vec::with_capacity(rows.len());
        for segment in segments {
            match segment {
                ListSegment::Copy { start, len } => {
                    result.extend_from_slice(&rows[start..start + len])
                }
                ListSegment::Values(values) => result.extend(values.into_iter().cloned()),
            }
        }
        *rows = result;
        *revision = self.next;
        Ok(true)
    }

    /// Use the same merge plan for native application and cross-language consumers.
    /// No row is cloned and invalid changes cannot partially mutate a caller's list.
    pub fn segments<'a>(
        &'a self,
        generation: u64,
        revision: u64,
        rows: &[T],
        key: impl Fn(&T) -> K,
    ) -> Result<Option<Vec<ListSegment<'a, T>>>, RevisionError> {
        if self.generation != generation {
            return Err(RevisionError::WrongGeneration);
        }
        if self.next <= revision {
            return Ok(None);
        }
        if self.base != revision || self.next <= self.base {
            return Err(RevisionError::Gap);
        }
        let before = index(rows, &key)?;
        let mut used = BTreeSet::new();
        let mut placed = BTreeMap::new();
        for change in &self.changes {
            let (k, at, value, exists) = match change {
                Change::Remove(k) => (k.clone(), None, None, true),
                Change::Insert { at, value } => (key(value), Some(*at), Some(value), false),
                Change::Replace { at, value } => (key(value), Some(*at), Some(value), true),
                Change::Move { key: k, at } => (k.clone(), Some(*at), None, true),
            };
            let old = before.get(&k).copied();
            if old.is_some() != exists || !used.insert(k) {
                return Err(RevisionError::InvalidChange);
            }
            if let Some(at) = at {
                if placed.insert(at, (old, value)).is_some() {
                    return Err(RevisionError::InvalidChange);
                }
            }
        }
        let mut kept = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| !used.contains(&key(row)));
        let mut result = Vec::new();
        for at in 0.. {
            let old = match placed.remove(&at) {
                Some((_, Some(row))) => {
                    ListSegment::value(&mut result, row);
                    continue;
                }
                Some((Some(start), None)) => start,
                Some((None, None)) => return Err(RevisionError::InvalidChange),
                None => match kept.next() {
                    Some((start, _)) => start,
                    None => break,
                },
            };
            ListSegment::copy(&mut result, old);
        }
        if !placed.is_empty() {
            return Err(RevisionError::InvalidChange);
        }
        Ok(Some(result))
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
