use rust_state::{Change, Delta, IndexedRows, ListSegment, ListUpdate, RevisionError};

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
        for new in &orders {
            let current = indexed(new).unwrap();
            let plan = index.segments(&current, PartialEq::eq);
            assert_eq!(&merge(old, &plan), new);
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
