//! Reversible delivery of keyed rows across a lossy watch channel.
//!
//! Positions in one batch refer to the final ordering. Applying a malformed
//! batch never changes the input. Keys must be unique within a list.
use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{BuildHasher, Hash};
use std::ops::Range;
use std::sync::Arc;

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

/// Range-based display edits referencing slices directly without borrowing
/// either snapshot or allocating per-run pointer vectors.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum SliceSegment {
    /// Reuse `range` from the previous snapshot.
    Copy(Range<usize>),
    /// Emit `range` from the next snapshot.
    Insert(Range<usize>),
}

impl SliceSegment {
    fn push_copy(plan: &mut Vec<Self>, old: usize) {
        match plan.last_mut() {
            Some(Self::Copy(range)) if range.end == old => range.end += 1,
            _ => plan.push(Self::Copy(old..old + 1)),
        }
    }

    fn push_insert(plan: &mut Vec<Self>, new: usize) {
        match plan.last_mut() {
            Some(Self::Insert(range)) if range.end == new => range.end += 1,
            _ => plan.push(Self::Insert(new..new + 1)),
        }
    }

    /// Materialize range edits into borrowed [`ListSegment`] runs against `next`.
    pub fn into_list_segments<'a, T>(segments: &[Self], next: &'a [T]) -> Vec<ListSegment<'a, T>> {
        segments
            .iter()
            .map(|segment| match segment {
                Self::Copy(range) => ListSegment::Copy {
                    start: range.start,
                    len: range.len(),
                },
                Self::Insert(range) => ListSegment::Values(next[range.clone()].iter().collect()),
            })
            .collect()
    }

    /// Reconstruct the updated slice from `old` and `next` according to `segments`.
    pub fn apply<T: Clone>(segments: &[Self], old: &[T], next: &[T]) -> Vec<T> {
        let len = segments
            .iter()
            .map(|segment| match segment {
                Self::Copy(range) | Self::Insert(range) => range.len(),
            })
            .sum();
        let mut out = Vec::with_capacity(len);
        for segment in segments {
            match segment {
                Self::Copy(range) => out.extend_from_slice(&old[range.clone()]),
                Self::Insert(range) => out.extend_from_slice(&next[range.clone()]),
            }
        }
        out
    }
}

/// Extracts a hashable, comparable key from a row, optionally borrowing from it
/// so indexing and diffing never allocate key copies.
pub trait KeyExtractor<V> {
    type Key<'a>: Eq + Hash
    where
        V: 'a;

    fn key<'a>(&self, row: &'a V) -> Self::Key<'a>;

    /// Compare two extracted keys that may borrow from distinct slices.
    fn keys_eq<'a, 'b>(&self, left: &Self::Key<'a>, right: &Self::Key<'b>) -> bool;
}

/// Key extractor wrapping a closure or function pointer returning a borrowed reference
/// (for example `ByRef::new(|row: &Row| row.id.as_str())`).
#[derive(Clone, Copy, Debug)]
pub struct ByRef<F>(pub F);

impl<F> ByRef<F> {
    /// Construct a borrowed-reference key extractor with higher-ranked lifetime inference.
    pub fn new<V, K: Eq + Hash + ?Sized + 'static>(f: F) -> Self
    where
        F: for<'a> Fn(&'a V) -> &'a K,
    {
        Self(f)
    }
}

impl<V, K, F> KeyExtractor<V> for ByRef<F>
where
    K: Eq + Hash + ?Sized + 'static,
    F: for<'a> Fn(&'a V) -> &'a K,
{
    type Key<'a>
        = &'a K
    where
        V: 'a;

    fn key<'a>(&self, row: &'a V) -> &'a K {
        (self.0)(row)
    }

    fn keys_eq(&self, left: &&K, right: &&K) -> bool {
        *left == *right
    }
}

/// Key extractor wrapping a closure or function pointer returning an owned key value
/// (for example `ByKey(|row: &Row| row.id)`).
#[derive(Clone, Copy, Debug)]
pub struct ByKey<F>(pub F);

impl<V, K, F> KeyExtractor<V> for ByKey<F>
where
    K: Eq + Hash + 'static,
    F: Fn(&V) -> K,
{
    type Key<'a>
        = K
    where
        V: 'a;

    fn key(&self, row: &V) -> K {
        (self.0)(row)
    }

    fn keys_eq(&self, left: &K, right: &K) -> bool {
        left == right
    }
}

/// Single-allocation open-addressed lookup table indexing positions in a row slice
/// without cloning or storing keys.
struct KeyIndex {
    hasher: RandomState,
    slots: Vec<(u64, usize)>,
}

impl KeyIndex {
    fn empty() -> Self {
        Self {
            hasher: RandomState::new(),
            slots: Vec::new(),
        }
    }

    fn with_capacity(len: usize) -> Self {
        if len == 0 {
            return Self::empty();
        }
        let cap = len
            .checked_mul(2)
            .and_then(usize::checked_next_power_of_two)
            .expect("list index capacity overflow")
            .max(4);
        Self {
            hasher: RandomState::new(),
            slots: vec![(0, usize::MAX); cap],
        }
    }

    fn byte_size(&self) -> usize {
        self.slots.capacity() * std::mem::size_of::<(u64, usize)>()
    }

    fn insert<V, K: KeyExtractor<V>>(
        &mut self,
        rows: &[V],
        extractor: &K,
        index: usize,
        key: &K::Key<'_>,
    ) -> Result<(), RevisionError> {
        let hash = self.hasher.hash_one(key);
        let mask = self.slots.len() - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let (slot_hash, slot_idx) = self.slots[pos];
            if slot_idx == usize::MAX {
                self.slots[pos] = (hash, index);
                return Ok(());
            }
            if slot_hash == hash && extractor.keys_eq(&extractor.key(&rows[slot_idx]), key) {
                return Err(RevisionError::DuplicateKey);
            }
            pos = (pos + 1) & mask;
        }
    }

    fn build<V, K: KeyExtractor<V>>(rows: &[V], extractor: &K) -> Result<Self, RevisionError> {
        let mut index = Self::with_capacity(rows.len());
        for (i, row) in rows.iter().enumerate() {
            let k = extractor.key(row);
            index.insert(rows, extractor, i, &k)?;
        }
        Ok(index)
    }

    fn get<V, K: KeyExtractor<V>>(
        &self,
        rows: &[V],
        extractor: &K,
        key: &K::Key<'_>,
    ) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let hash = self.hasher.hash_one(key);
        let mask = self.slots.len() - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let (slot_hash, slot_idx) = self.slots[pos];
            if slot_idx == usize::MAX {
                return None;
            }
            if slot_hash == hash && extractor.keys_eq(&extractor.key(&rows[slot_idx]), key) {
                return Some(slot_idx);
            }
            pos = (pos + 1) & mask;
        }
    }
}

/// Typed, zero-key-clone incremental list projection over an immutable row slice.
///
/// Shares its internal key index across revisions when key ordering is unchanged,
/// and supports O(1) fast-skip when comparing identical `Arc<[V]>` snapshots or
/// unchanged `Arc<T>` elements.
pub struct IndexedProjection<K, V> {
    rows: Arc<[V]>,
    index: Arc<KeyIndex>,
    key: K,
}

impl<K: Clone, V> Clone for IndexedProjection<K, V> {
    fn clone(&self) -> Self {
        Self {
            rows: Arc::clone(&self.rows),
            index: Arc::clone(&self.index),
            key: self.key.clone(),
        }
    }
}

impl<K, V> IndexedProjection<K, V> {
    pub fn rows(&self) -> &[V] {
        &self.rows
    }

    pub fn arc_rows(&self) -> &Arc<[V]> {
        &self.rows
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// True when two projections share the exact same underlying key index allocation.
    pub fn shares_index(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.index, &other.index)
    }

    /// Heap bytes allocated for the open-addressed key lookup table.
    pub fn index_bytes(&self) -> usize {
        self.index.byte_size()
    }
}

impl<V> IndexedProjection<(), V> {
    /// Construct a projection using a borrowed key reference extractor (`|row| row.id.as_str()`).
    pub fn by_ref<Q, F>(
        rows: impl Into<Arc<[V]>>,
        key: F,
    ) -> Result<IndexedProjection<ByRef<F>, V>, RevisionError>
    where
        Q: Eq + Hash + ?Sized + 'static,
        F: for<'a> Fn(&'a V) -> &'a Q,
    {
        IndexedProjection::new(rows, ByRef(key))
    }

    /// Construct a projection using an owned key extractor (`|row| row.id`).
    pub fn by_key<Q, F>(
        rows: impl Into<Arc<[V]>>,
        key: F,
    ) -> Result<IndexedProjection<ByKey<F>, V>, RevisionError>
    where
        Q: Eq + Hash + 'static,
        F: Fn(&V) -> Q,
    {
        IndexedProjection::new(rows, ByKey(key))
    }
}

impl<K: KeyExtractor<V>, V> IndexedProjection<K, V> {
    /// Validate uniqueness of all keys and index the immutable row slice once.
    pub fn new(rows: impl Into<Arc<[V]>>, key: K) -> Result<Self, RevisionError> {
        let rows: Arc<[V]> = rows.into();
        let index = Arc::new(KeyIndex::build(&rows, &key)?);
        Ok(Self { rows, index, key })
    }

    /// Look up the position of a borrowed key in O(1) expected time.
    pub fn position(&self, key: K::Key<'_>) -> Option<usize> {
        self.index.get(&self.rows, &self.key, &key)
    }

    /// Diff this projection against an arbitrary slice in place without retaining
    /// a new index. Rejects duplicate keys in `next`.
    pub fn diff_slice(
        &self,
        next: &[V],
        same: impl Fn(&V, &V) -> bool,
    ) -> Result<Vec<SliceSegment>, RevisionError> {
        if std::ptr::eq(self.rows.as_ptr(), next.as_ptr()) && self.rows.len() == next.len() {
            return Ok(if next.is_empty() {
                Vec::new()
            } else {
                vec![SliceSegment::Copy(0..next.len())]
            });
        }
        let (_, segments) = self.diff_inner(next, false, same, |_, _| false)?;
        Ok(segments)
    }

    /// Diff against `next` and materialize borrowed [`ListSegment`] runs.
    pub fn diff_list_segments<'a>(
        &self,
        next: &'a [V],
        same: impl Fn(&V, &V) -> bool,
    ) -> Result<Vec<ListSegment<'a, V>>, RevisionError> {
        let ranges = self.diff_slice(next, same)?;
        Ok(SliceSegment::into_list_segments(&ranges, next))
    }

    /// Advance to `next`, validating uniqueness, reusing the previous key index
    /// when key ordering is preserved (zero index allocation), and returning
    /// both the new projection and its [`SliceSegment`] edit plan.
    ///
    /// Performs an O(1) pointer fast-skip when `Arc::ptr_eq` matches the backing slice.
    pub fn advance(
        &self,
        next: impl Into<Arc<[V]>>,
        same: impl Fn(&V, &V) -> bool,
    ) -> Result<(Self, Vec<SliceSegment>), RevisionError>
    where
        K: Clone,
    {
        let next: Arc<[V]> = next.into();
        if Arc::ptr_eq(&self.rows, &next) {
            let segments = if next.is_empty() {
                Vec::new()
            } else {
                vec![SliceSegment::Copy(0..next.len())]
            };
            return Ok((self.clone(), segments));
        }
        let (rebuilt, segments) = self.diff_inner(&next, true, same, |_, _| false)?;
        let index = match rebuilt {
            Some(index) => Arc::new(index),
            None => Arc::clone(&self.index),
        };
        Ok((
            Self {
                rows: next,
                index,
                key: self.key.clone(),
            },
            segments,
        ))
    }

    fn diff_inner(
        &self,
        next: &[V],
        need_empty_index: bool,
        same: impl Fn(&V, &V) -> bool,
        fast_identical: impl Fn(&V, &V) -> bool,
    ) -> Result<(Option<KeyIndex>, Vec<SliceSegment>), RevisionError> {
        if next.is_empty() {
            return Ok((need_empty_index.then(KeyIndex::empty), Vec::new()));
        }
        let mut same_order = self.rows.len() == next.len();
        let mut next_index = if same_order {
            None
        } else {
            Some(KeyIndex::with_capacity(next.len()))
        };
        let mut segments = Vec::new();
        for (at, new_row) in next.iter().enumerate() {
            if let Some(old_row) = self.rows.get(at) {
                if fast_identical(old_row, new_row) {
                    if let Some(index) = &mut next_index {
                        let new_key = self.key.key(new_row);
                        index.insert(next, &self.key, at, &new_key)?;
                    }
                    SliceSegment::push_copy(&mut segments, at);
                    continue;
                }
            }
            let new_key = self.key.key(new_row);
            let same_slot = match self.rows.get(at) {
                Some(old_row) => self.key.keys_eq(&self.key.key(old_row), &new_key),
                None => false,
            };
            if same_slot {
                if let Some(index) = &mut next_index {
                    index.insert(next, &self.key, at, &new_key)?;
                }
                if same(&self.rows[at], new_row) {
                    SliceSegment::push_copy(&mut segments, at);
                } else {
                    SliceSegment::push_insert(&mut segments, at);
                }
                continue;
            }
            if same_order {
                same_order = false;
                let mut index = KeyIndex::with_capacity(next.len());
                for (prefix_i, prefix_row) in next[..at].iter().enumerate() {
                    let prefix_key = self.key.key(prefix_row);
                    index.insert(next, &self.key, prefix_i, &prefix_key)?;
                }
                next_index = Some(index);
            }
            if let Some(index) = &mut next_index {
                index.insert(next, &self.key, at, &new_key)?;
            }
            match self.index.get(&self.rows, &self.key, &new_key) {
                Some(old_idx)
                    if fast_identical(&self.rows[old_idx], new_row)
                        || same(&self.rows[old_idx], new_row) =>
                {
                    SliceSegment::push_copy(&mut segments, old_idx);
                }
                _ => SliceSegment::push_insert(&mut segments, at),
            }
        }
        Ok((next_index, segments))
    }
}

impl<K: KeyExtractor<Arc<T>>, T> IndexedProjection<K, Arc<T>> {
    /// Diff an `Arc<T>` element slice with O(1) `Arc::ptr_eq` skip on unchanged rows
    /// (bypassing both key extraction and `same` on pointer-identical elements).
    pub fn diff_arc_slice(
        &self,
        next: &[Arc<T>],
        same: impl Fn(&T, &T) -> bool,
    ) -> Result<Vec<SliceSegment>, RevisionError> {
        if std::ptr::eq(self.rows.as_ptr(), next.as_ptr()) && self.rows.len() == next.len() {
            return Ok(if next.is_empty() {
                Vec::new()
            } else {
                vec![SliceSegment::Copy(0..next.len())]
            });
        }
        let (_, segments) = self.diff_inner(next, false, |a, b| same(a, b), Arc::ptr_eq)?;
        Ok(segments)
    }

    /// Advance an `Arc<T>` projection with O(1) whole-slice and per-element `Arc::ptr_eq`
    /// fast-skip, sharing the key index whenever key ordering is unchanged.
    pub fn advance_arc(
        &self,
        next: impl Into<Arc<[Arc<T>]>>,
        same: impl Fn(&T, &T) -> bool,
    ) -> Result<(Self, Vec<SliceSegment>), RevisionError>
    where
        K: Clone,
    {
        let next: Arc<[Arc<T>]> = next.into();
        if Arc::ptr_eq(&self.rows, &next) {
            let segments = if next.is_empty() {
                Vec::new()
            } else {
                vec![SliceSegment::Copy(0..next.len())]
            };
            return Ok((self.clone(), segments));
        }
        let (rebuilt, segments) = self.diff_inner(&next, true, |a, b| same(a, b), Arc::ptr_eq)?;
        let index = match rebuilt {
            Some(index) => Arc::new(index),
            None => Arc::clone(&self.index),
        };
        Ok((
            Self {
                rows: next,
                index,
                key: self.key.clone(),
            },
            segments,
        ))
    }
}

/// Incremental patch or full reset chosen for a reader based on its last observed
/// `(generation, revision)` cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub enum ProjectionDelta {
    /// First frame, generation change, or lagging reader gap: replace the full list.
    Reset {
        generation: u64,
        revision: u64,
        len: usize,
    },
    /// Contiguous edit from `base` to `revision` within `generation`.
    Patch {
        generation: u64,
        base: u64,
        revision: u64,
        before_len: usize,
        after_len: usize,
        segments: Vec<SliceSegment>,
    },
}

/// One published typed list frame pairing an [`IndexedProjection`] with at most
/// one contiguous edit plan from its immediate predecessor. Slow readers or
/// readers from another generation automatically receive [`ProjectionDelta::Reset`].
pub struct ProjectedFrame<K, V> {
    generation: u64,
    revision: u64,
    projection: IndexedProjection<K, V>,
    patch: Option<ProjectionDelta>,
}

impl<K: Clone, V> Clone for ProjectedFrame<K, V> {
    fn clone(&self) -> Self {
        Self {
            generation: self.generation,
            revision: self.revision,
            projection: self.projection.clone(),
            patch: self.patch.clone(),
        }
    }
}

impl<K, V> ProjectedFrame<K, V> {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn rows(&self) -> &[V] {
        self.projection.rows()
    }

    pub fn projection(&self) -> &IndexedProjection<K, V> {
        &self.projection
    }

    /// Return an incremental patch if the reader is positioned at the exact prior
    /// `(generation, base)` cursor; otherwise return a full [`ProjectionDelta::Reset`].
    pub fn delta_for(&self, reader_cursor: Option<(u64, u64)>) -> ProjectionDelta {
        if let Some(ProjectionDelta::Patch {
            generation, base, ..
        }) = &self.patch
        {
            if reader_cursor == Some((*generation, *base)) {
                return self.patch.clone().expect("matched patch");
            }
        }
        ProjectionDelta::Reset {
            generation: self.generation,
            revision: self.revision,
            len: self.projection.len(),
        }
    }
}

impl<K: KeyExtractor<V> + Clone, V> ProjectedFrame<K, V> {
    /// Build an initial (reset-only) frame for `generation` and `revision`.
    pub fn initial(
        generation: u64,
        revision: u64,
        rows: impl Into<Arc<[V]>>,
        key: K,
    ) -> Result<Self, RevisionError> {
        let projection = IndexedProjection::new(rows, key)?;
        Ok(Self {
            generation,
            revision,
            projection,
            patch: None,
        })
    }

    /// Advance from a previous frame. Produces a contiguous [`ProjectionDelta::Patch`]
    /// only when `generation` matches and `revision == self.revision + 1`; otherwise
    /// publishes a fresh reset frame.
    pub fn next_frame(
        &self,
        generation: u64,
        revision: u64,
        rows: impl Into<Arc<[V]>>,
        same: impl Fn(&V, &V) -> bool,
    ) -> Result<Self, RevisionError> {
        if generation == self.generation && self.revision.checked_add(1) == Some(revision) {
            let before_len = self.projection.len();
            let (projection, segments) = self.projection.advance(rows, same)?;
            let after_len = projection.len();
            let patch = ProjectionDelta::Patch {
                generation,
                base: self.revision,
                revision,
                before_len,
                after_len,
                segments,
            };
            Ok(Self {
                generation,
                revision,
                projection,
                patch: Some(patch),
            })
        } else {
            Self::initial(generation, revision, rows, self.projection.key.clone())
        }
    }
}

impl<K: KeyExtractor<Arc<T>> + Clone, T> ProjectedFrame<K, Arc<T>> {
    /// Advance an `Arc<T>` frame using O(1) `Arc::ptr_eq` fast-skip.
    pub fn next_arc_frame(
        &self,
        generation: u64,
        revision: u64,
        rows: impl Into<Arc<[Arc<T>]>>,
        same: impl Fn(&T, &T) -> bool,
    ) -> Result<Self, RevisionError> {
        if generation == self.generation && self.revision.checked_add(1) == Some(revision) {
            let before_len = self.projection.len();
            let (projection, segments) = self.projection.advance_arc(rows, same)?;
            let after_len = projection.len();
            let patch = ProjectionDelta::Patch {
                generation,
                base: self.revision,
                revision,
                before_len,
                after_len,
                segments,
            };
            Ok(Self {
                generation,
                revision,
                projection,
                patch: Some(patch),
            })
        } else {
            Self::initial(generation, revision, rows, self.projection.key.clone())
        }
    }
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

    /// Diff this index directly against a typed slice using a borrowed key
    /// extractor (`key: impl Fn(&V) -> &Q`), avoiding key allocations and
    /// intermediate `IndexedRows` construction. Rejects duplicate keys in `next`.
    pub fn diff_slice_ranges<Q, V>(
        &self,
        next: &[V],
        key: impl Fn(&V) -> &Q,
        same: impl Fn(&T, &V) -> bool,
    ) -> Result<Vec<SliceSegment>, RevisionError>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if next.is_empty() {
            return Ok(Vec::new());
        }
        let mut same_order = self.rows.len() == next.len();
        let mut seen: Option<HashSet<&Q>> = if same_order {
            None
        } else {
            Some(HashSet::with_capacity(next.len()))
        };
        let mut plan = Vec::new();
        for (at, value) in next.iter().enumerate() {
            let k = key(value);
            let same_slot = match self.rows.get(at) {
                Some((prior, _)) => prior.borrow() == k,
                None => false,
            };
            if same_slot {
                if let Some(set) = &mut seen {
                    if !set.insert(k) {
                        return Err(RevisionError::DuplicateKey);
                    }
                }
                if same(&self.rows[at].1, value) {
                    SliceSegment::push_copy(&mut plan, at);
                } else {
                    SliceSegment::push_insert(&mut plan, at);
                }
                continue;
            }
            if same_order {
                same_order = false;
                let mut set = HashSet::with_capacity(next.len());
                for prior_row in &next[..at] {
                    if !set.insert(key(prior_row)) {
                        return Err(RevisionError::DuplicateKey);
                    }
                }
                seen = Some(set);
            }
            if let Some(set) = &mut seen {
                if !set.insert(k) {
                    return Err(RevisionError::DuplicateKey);
                }
            }
            match self.positions.get(k).copied() {
                Some(i) if same(&self.rows[i].1, value) => SliceSegment::push_copy(&mut plan, i),
                _ => SliceSegment::push_insert(&mut plan, at),
            }
        }
        Ok(plan)
    }

    /// Diff this index directly against a typed slice and materialize borrowed
    /// [`ListSegment`] runs. Rejects duplicate keys in `next`.
    pub fn diff_slice<'a, Q, V>(
        &self,
        next: &'a [V],
        key: impl Fn(&V) -> &Q,
        same: impl Fn(&T, &V) -> bool,
    ) -> Result<Vec<ListSegment<'a, V>>, RevisionError>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let ranges = self.diff_slice_ranges(next, key, same)?;
        Ok(SliceSegment::into_list_segments(&ranges, next))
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
