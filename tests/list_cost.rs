//! Deterministic 10,000-row first-frame and single-row update cost & allocation
//! verification for [`IndexedProjection`].
#![cfg(feature = "list")]
use rust_state::{IndexedProjection, IndexedRows, SliceSegment};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    id: String,
    version: u64,
    title: String,
}

#[test]
fn ten_thousand_row_first_frame_and_single_row_update_cost() {
    const N: usize = 10_000;
    let key_extractions = Arc::new(AtomicUsize::new(0));
    let comparisons = Arc::new(AtomicUsize::new(0));

    let rows0: Arc<[Arc<Row>]> = (0..N)
        .map(|i| {
            Arc::new(Row {
                id: format!("item-{i:06}"),
                version: 1,
                title: format!("Title #{i}"),
            })
        })
        .collect();

    let key_counter = key_extractions.clone();

    // 1. First frame: single open-addressed index allocation, zero key String clones.
    let first_start = std::time::Instant::now();
    let proj0 = IndexedProjection::by_ref(Arc::clone(&rows0), move |row: &Arc<Row>| {
        key_counter.fetch_add(1, Ordering::Relaxed);
        row.id.as_str()
    })
    .unwrap();
    let first_elapsed = first_start.elapsed();
    let first_keys = key_extractions.swap(0, Ordering::Relaxed);
    assert_eq!(proj0.len(), N);
    assert!(first_keys >= N);
    // For 10,000 rows, power-of-two capacity >= 20,000 is 32,768 slots * 16 bytes = 524,288 bytes.
    assert_eq!(
        proj0.index_bytes(),
        32_768 * std::mem::size_of::<(u64, usize)>()
    );

    // 2. Whole-slice Arc::ptr_eq unchanged frame: O(1) zero extractions, zero comparisons, shared index.
    let skip_start = std::time::Instant::now();
    let (proj_same, segs_same) = proj0
        .advance_arc(Arc::clone(&rows0), |a, b| {
            comparisons.fetch_add(1, Ordering::Relaxed);
            a.version == b.version && a == b
        })
        .unwrap();
    let skip_elapsed = skip_start.elapsed();
    assert_eq!(segs_same, vec![SliceSegment::Copy(0..N)]);
    assert!(proj_same.shares_index(&proj0));
    assert_eq!(key_extractions.load(Ordering::Relaxed), 0);
    assert_eq!(comparisons.load(Ordering::Relaxed), 0);

    // 3. Single-row update at middle index: shares key index (0 index allocs),
    //    only 2 key extractions and 1 equality check across all 10,000 rows.
    let mut rows1_vec = rows0.to_vec();
    rows1_vec[5_000] = Arc::new(Row {
        id: "item-005000".into(),
        version: 2,
        title: "Title #5000 updated".into(),
    });
    let rows1: Arc<[Arc<Row>]> = rows1_vec.into();
    let update_start = std::time::Instant::now();
    let (proj1, segs1) = proj0
        .advance_arc(Arc::clone(&rows1), |a, b| {
            comparisons.fetch_add(1, Ordering::Relaxed);
            a.version == b.version && a == b
        })
        .unwrap();
    let update_elapsed = update_start.elapsed();
    let update_keys = key_extractions.swap(0, Ordering::Relaxed);
    let update_eqs = comparisons.swap(0, Ordering::Relaxed);
    assert_eq!(
        segs1,
        vec![
            SliceSegment::Copy(0..5_000),
            SliceSegment::Insert(5_000..5_001),
            SliceSegment::Copy(5_001..N),
        ]
    );
    assert!(proj1.shares_index(&proj0));
    assert_eq!(update_keys, 2);
    assert_eq!(update_eqs, 1);

    // 4. Verify exact equivalence against IndexedRows::diff_slice on the same 10,000 rows.
    let indexed0 = IndexedRows::new(rows0.iter().map(|r| (r.id.clone(), Arc::clone(r)))).unwrap();
    let ranges_via_rows = indexed0
        .diff_slice_ranges(
            &rows1,
            |r| r.id.as_str(),
            |a, b| Arc::ptr_eq(a, b) || a == b,
        )
        .unwrap();
    assert_eq!(ranges_via_rows, segs1);

    // 5. Non-Arc owned slice update using version stamp: shares key index, 0 index rebuild.
    let owned0: Arc<[Row]> = rows0.iter().map(|r| (**r).clone()).collect();
    let mut owned1_vec = owned0.to_vec();
    owned1_vec[5_000].version = 2;
    owned1_vec[5_000].title = "Title #5000 updated".into();
    let owned_proj0 = IndexedProjection::by_ref(owned0, |r: &Row| r.id.as_str()).unwrap();
    let (owned_proj1, owned_segs1) = owned_proj0
        .advance(owned1_vec, |a, b| a.version == b.version)
        .unwrap();
    assert!(owned_proj1.shares_index(&owned_proj0));
    assert_eq!(owned_segs1, segs1);

    eprintln!(
        "R1 10,000-row cost: first_frame={:?} (index={} KiB, keys={}), whole_slice_skip={:?} (keys=0), single_row_update={:?} (keys={}, eqs={}, index_reused={})",
        first_elapsed,
        proj0.index_bytes() / 1024,
        first_keys,
        skip_elapsed,
        update_elapsed,
        update_keys,
        update_eqs,
        proj1.shares_index(&proj0),
    );
}
