#![cfg(feature = "list")]
use rust_state::{
    Change, Delta, IndexedProjection, IndexedRows, KeyExtractor, ListSegment, ListUpdate,
    ProjectedFrame, ProjectionDelta, RevisionError, SliceSegment,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

type Row = (u8, u8);

fn all_orders(rows: &mut Vec<Row>, orders: &mut Vec<Vec<Row>>) {
    orders.push(rows.clone());
    for k in 0..3 {
        if rows.iter().any(|row| row.0 == k) {
            continue;
        }
        for value in 0..2 {
            rows.push((k, value));
            all_orders(rows, orders);
            rows.pop();
        }
    }
}

fn merge(old: &[Row], segments: &[ListSegment<'_, Row>]) -> Vec<Row> {
    let mut displayed = Vec::new();
    for edit in segments {
        match edit {
            ListSegment::Copy { start, len } => {
                assert_ne!(*len, 0);
                displayed.extend_from_slice(&old[*start..*start + *len]);
            }
            ListSegment::Values(rows) => {
                assert!(!rows.is_empty());
                displayed.extend(rows.iter().copied().copied());
            }
        }
    }
    displayed
}

fn indexed(rows: &[Row]) -> Result<IndexedRows<u8, Row>, RevisionError> {
    IndexedRows::new(rows.iter().map(|&row| (row.0, row)))
}

#[test]
fn every_order_and_value_change_matches_the_authoritative_list() {
    let mut orders = Vec::new();
    all_orders(&mut Vec::new(), &mut orders);
    assert_eq!(orders.len(), 79);
    for old in &orders {
        let index = indexed(old).unwrap();
        let proj = IndexedProjection::by_ref(old.clone(), |r: &Row| &r.0).unwrap();
        let old_arcs: Arc<[Arc<Row>]> = old.iter().copied().map(Arc::new).collect();
        let arc_proj =
            IndexedProjection::by_ref(Arc::clone(&old_arcs), |r: &Arc<Row>| &r.0).unwrap();
        for new in &orders {
            let current = indexed(new).unwrap();
            let plan = index.segments(&current, PartialEq::eq);
            assert_eq!(&merge(old, &plan), new);

            let slice_plan = index.diff_slice(new, |r| &r.0, PartialEq::eq).unwrap();
            assert_eq!(slice_plan, plan);

            let proj_ranges = proj.diff_slice(new, PartialEq::eq).unwrap();
            assert_eq!(SliceSegment::into_list_segments(&proj_ranges, new), plan);
            assert_eq!(&SliceSegment::apply(&proj_ranges, old, new), new);

            let (advanced, adv_ranges) = proj.advance(new.clone(), PartialEq::eq).unwrap();
            assert_eq!(adv_ranges, proj_ranges);
            assert_eq!(advanced.rows(), new.as_slice());

            let new_arcs: Arc<[Arc<Row>]> = new
                .iter()
                .map(|row| {
                    old_arcs
                        .iter()
                        .find(|prior| ***prior == *row)
                        .cloned()
                        .unwrap_or_else(|| Arc::new(*row))
                })
                .collect();
            let (arc_advanced, arc_ranges) = arc_proj
                .advance_arc(Arc::clone(&new_arcs), PartialEq::eq)
                .unwrap();
            assert_eq!(arc_ranges, proj_ranges);
            assert_eq!(
                arc_advanced.rows().iter().map(|r| **r).collect::<Vec<_>>(),
                *new
            );

            let patch = Delta::between(3, 7, old, 8, new, |r| r.0).unwrap();
            let segments = patch.segments(3, 7, old, |r| r.0).unwrap().unwrap();
            assert_eq!(segments, plan);
            let mut revision = 7;
            let mut display = old.clone();
            assert!(
                patch
                    .apply(3, &mut revision, &mut display, |r| r.0)
                    .unwrap()
            );
            assert_eq!(&display, new);
            assert_eq!(revision, 8);
            assert!(
                !patch
                    .apply(3, &mut revision, &mut display, |r| r.0)
                    .unwrap()
            );
            assert_eq!(&display, new);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CompositeRow {
    scope: String,
    id: String,
    version: u64,
    label: String,
}

#[derive(Clone, Copy)]
struct CompositeKey;

impl KeyExtractor<CompositeRow> for CompositeKey {
    type Key<'a> = (&'a str, &'a str);
    fn key<'a>(&self, row: &'a CompositeRow) -> Self::Key<'a> {
        (row.scope.as_str(), row.id.as_str())
    }
    fn keys_eq<'a, 'b>(&self, left: &Self::Key<'a>, right: &Self::Key<'b>) -> bool {
        left == right
    }
}

#[test]
fn borrowed_composite_keys_duplicates_empty_slices_and_slow_reader_resets() {
    let r = |scope: &str, id: &str, version: u64, label: &str| CompositeRow {
        scope: scope.into(),
        id: id.into(),
        version,
        label: label.into(),
    };
    let initial_rows = vec![r("a", "1", 1, "one"), r("a", "2", 1, "two")];
    let frame0 = ProjectedFrame::initial(7, 1, initial_rows.clone(), CompositeKey).unwrap();
    assert_eq!(frame0.projection().position(("a", "2")), Some(1));
    assert_eq!(frame0.projection().position(("a", "missing")), None);
    assert_eq!(
        frame0.delta_for(None),
        ProjectionDelta::Reset {
            generation: 7,
            revision: 1,
            len: 2,
        }
    );

    // Same order, single version bump: reuses key index and emits a contiguous patch.
    let rev2_rows = vec![r("a", "1", 1, "one"), r("a", "2", 2, "two-v2")];
    let frame1 = frame0
        .next_frame(7, 2, rev2_rows.clone(), |a, b| a.version == b.version)
        .unwrap();
    assert!(frame1.projection().shares_index(frame0.projection()));
    let fast_delta = frame1.delta_for(Some((7, 1)));
    assert_eq!(
        fast_delta,
        ProjectionDelta::Patch {
            generation: 7,
            base: 1,
            revision: 2,
            before_len: 2,
            after_len: 2,
            segments: vec![SliceSegment::Copy(0..1), SliceSegment::Insert(1..2)],
        }
    );
    // Slow reader at revision 0 or wrong generation receives a full Reset.
    assert_eq!(
        frame1.delta_for(Some((7, 0))),
        ProjectionDelta::Reset {
            generation: 7,
            revision: 2,
            len: 2,
        }
    );
    assert_eq!(
        frame1.delta_for(Some((6, 1))),
        ProjectionDelta::Reset {
            generation: 7,
            revision: 2,
            len: 2,
        }
    );
    // Non-contiguous revision jump publishes a Reset frame directly.
    let frame_gap = frame1
        .next_frame(7, 5, vec![], |a, b| a.version == b.version)
        .unwrap();
    assert!(frame_gap.rows().is_empty());
    assert_eq!(
        frame_gap.delta_for(Some((7, 2))),
        ProjectionDelta::Reset {
            generation: 7,
            revision: 5,
            len: 0,
        }
    );
    // Empty -> non-empty -> empty roundtrip.
    let frame_refill = frame_gap
        .next_frame(7, 6, initial_rows.clone(), PartialEq::eq)
        .unwrap();
    assert_eq!(
        frame_refill.delta_for(Some((7, 5))),
        ProjectionDelta::Patch {
            generation: 7,
            base: 5,
            revision: 6,
            before_len: 0,
            after_len: 2,
            segments: vec![SliceSegment::Insert(0..2)],
        }
    );

    // Duplicate detection on initial, same-length, and expanded slices.
    let dup_same_len = vec![r("a", "1", 1, "x"), r("a", "1", 2, "y")];
    let dup_longer = vec![
        r("a", "1", 1, "x"),
        r("a", "2", 1, "y"),
        r("a", "1", 3, "z"),
    ];
    assert!(matches!(
        IndexedProjection::new(dup_same_len.clone(), CompositeKey),
        Err(RevisionError::DuplicateKey)
    ));
    assert!(matches!(
        frame0.projection().diff_slice(&dup_same_len, PartialEq::eq),
        Err(RevisionError::DuplicateKey)
    ));
    assert!(matches!(
        frame0.projection().diff_slice(&dup_longer, PartialEq::eq),
        Err(RevisionError::DuplicateKey)
    ));
    let rows_idx = IndexedRows::new(initial_rows.iter().map(|row| (row.id.clone(), row))).unwrap();
    assert!(matches!(
        rows_idx.diff_slice(&dup_same_len, |row| row.id.as_str(), |a, b| *a == b),
        Err(RevisionError::DuplicateKey)
    ));
    assert!(matches!(
        rows_idx.diff_slice(&dup_longer, |row| row.id.as_str(), |a, b| *a == b),
        Err(RevisionError::DuplicateKey)
    ));
}

#[test]
fn arc_ptr_eq_fast_skip_avoids_key_extractions_and_deep_comparisons() {
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Item {
        id: String,
        payload: String,
    }

    let key_calls = Arc::new(AtomicUsize::new(0));
    let eq_calls = Arc::new(AtomicUsize::new(0));
    let key_counter = key_calls.clone();
    let slice0: Arc<[Arc<Item>]> = (0..64)
        .map(|i| {
            Arc::new(Item {
                id: format!("row-{i}"),
                payload: format!("body-{i}"),
            })
        })
        .collect();
    let proj0 = IndexedProjection::by_ref(Arc::clone(&slice0), move |row: &Arc<Item>| {
        key_counter.fetch_add(1, Ordering::Relaxed);
        row.id.as_str()
    })
    .unwrap();
    key_calls.store(0, Ordering::Relaxed);

    // 1) Whole-slice Arc::ptr_eq fast-skip: 0 key calls, 0 equality checks, shared index.
    let (proj_same, segs_same) = proj0
        .advance_arc(Arc::clone(&slice0), |a, b| {
            eq_calls.fetch_add(1, Ordering::Relaxed);
            a == b
        })
        .unwrap();
    assert_eq!(segs_same, vec![SliceSegment::Copy(0..64)]);
    assert!(proj_same.shares_index(&proj0));
    assert_eq!(key_calls.load(Ordering::Relaxed), 0);
    assert_eq!(eq_calls.load(Ordering::Relaxed), 0);

    // 2) Single changed row in a fresh Arc slice: 63 unchanged rows skip key + eq via Arc::ptr_eq!
    let mut vec1 = slice0.to_vec();
    vec1[31] = Arc::new(Item {
        id: "row-31".into(),
        payload: "updated".into(),
    });
    let (proj1, segs1) = proj0
        .advance_arc(vec1, |a, b| {
            eq_calls.fetch_add(1, Ordering::Relaxed);
            a == b
        })
        .unwrap();
    assert_eq!(
        segs1,
        vec![
            SliceSegment::Copy(0..31),
            SliceSegment::Insert(31..32),
            SliceSegment::Copy(32..64),
        ]
    );
    assert!(proj1.shares_index(&proj0));
    assert_eq!(key_calls.load(Ordering::Relaxed), 2);
    assert_eq!(eq_calls.load(Ordering::Relaxed), 1);

    // 3) Duplicate identical Arc element inside next slice is still caught!
    let mut dup_arc = slice0.to_vec();
    dup_arc[10] = Arc::clone(&dup_arc[0]);
    assert!(matches!(
        proj0.advance_arc(dup_arc, PartialEq::eq),
        Err(RevisionError::DuplicateKey)
    ));
}

#[cfg(not(target_arch = "wasm32"))]
mod property_tests {
    use super::*;
    use proptest::prelude::*;

    fn unique_rows_strategy() -> impl Strategy<Value = Vec<(u16, u8)>> {
        prop::collection::vec((0u16..24, 0u8..4), 0..24).prop_map(|pairs| {
            let mut seen = std::collections::BTreeSet::new();
            pairs
                .into_iter()
                .filter(|(k, _)| seen.insert(*k))
                .collect::<Vec<_>>()
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            failure_persistence: None,
            ..ProptestConfig::default()
        })]
        #[test]
        fn projection_and_diff_slice_match_indexed_rows_for_arbitrary_edits(
            old in unique_rows_strategy(),
            new in unique_rows_strategy(),
        ) {
            let old_indexed = IndexedRows::new(old.iter().map(|&(k, v)| (k, (k, v)))).unwrap();
            let new_indexed = IndexedRows::new(new.iter().map(|&(k, v)| (k, (k, v)))).unwrap();
            let baseline = old_indexed.segments(&new_indexed, PartialEq::eq);

            let diff_slice = old_indexed.diff_slice(&new, |r| &r.0, PartialEq::eq).unwrap();
            prop_assert_eq!(&diff_slice, &baseline);

            let proj = IndexedProjection::by_ref(old.clone(), |r: &(u16, u8)| &r.0).unwrap();
            let (next_proj, ranges) = proj.advance(new.clone(), PartialEq::eq).unwrap();
            prop_assert_eq!(SliceSegment::into_list_segments(&ranges, &new), baseline.clone());
            prop_assert_eq!(SliceSegment::apply(&ranges, &old, &new), new.clone());
            prop_assert_eq!(next_proj.rows(), new.as_slice());

            let old_arcs: Arc<[Arc<(u16, u8)>]> = old.iter().copied().map(Arc::new).collect();
            let new_arcs: Arc<[Arc<(u16, u8)>]> = new
                .iter()
                .map(|row| {
                    old_arcs
                        .iter()
                        .find(|prior| ***prior == *row)
                        .cloned()
                        .unwrap_or_else(|| Arc::new(*row))
                })
                .collect();
            let arc_proj = IndexedProjection::by_ref(Arc::clone(&old_arcs), |r: &Arc<(u16, u8)>| &r.0).unwrap();
            let (_, arc_ranges) = arc_proj.advance_arc(new_arcs, PartialEq::eq).unwrap();
            prop_assert_eq!(arc_ranges, ranges);
        }
    }
}

#[test]
fn malformed_or_unrelated_changes_never_mutate_the_display() {
    use Change::*;
    use RevisionError::*;
    let rows = vec![(1, 0), (2, 1)];
    let duplicate = vec![(1, 0), (1, 1)];
    assert!(matches!(indexed(&duplicate), Err(DuplicateKey)));
    for (old, new) in [(&rows, &duplicate), (&duplicate, &rows)] {
        assert_eq!(
            Delta::between(3, 5, old, 6, new, |r| r.0),
            Err(DuplicateKey)
        );
    }
    let mut display = rows.clone();
    let mut revision = 5;
    let reset = ListUpdate::<u8, _>::Reset {
        generation: 3,
        revision: 6,
        rows: duplicate,
    };
    assert_eq!(
        reset.apply(3, &mut revision, &mut display, |r| r.0),
        Err(DuplicateKey)
    );
    let invalid = [
        vec![Remove(9)],
        vec![Remove(2), Remove(2)],
        vec![Replace {
            at: 0,
            value: (3, 1),
        }],
        vec![Insert {
            at: 0,
            value: (2, 0),
        }],
        vec![Move { key: 2, at: 2 }],
        vec![Move { key: 1, at: 1 }, Move { key: 2, at: 1 }],
        vec![
            Remove(2),
            Replace {
                at: 0,
                value: (2, 0),
            },
        ],
    ];
    for changes in invalid {
        let delta = Delta {
            generation: 3,
            base: 5,
            next: 6,
            changes,
        };
        for (generation, base, reason) in
            [(4, 5, WrongGeneration), (3, 4, Gap), (3, 5, InvalidChange)]
        {
            let mut cursor = base;
            assert_eq!(
                delta.apply(generation, &mut cursor, &mut display, |r| r.0),
                Err(reason)
            );
            assert_eq!(cursor, base);
            assert_eq!(display, rows);
        }
    }
    assert_eq!(revision, 5);
}
