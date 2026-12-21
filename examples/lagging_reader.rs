//! One writer owns authoritative rows and a bounded change log. Each observer
//! owns its own cursor and can reset independently after missed events.
use futures_util::StreamExt;
use rust_state::{Delta, Event, EventLog, ListUpdate};
use std::num::NonZeroUsize;

const GENERATION: u64 = 7;

fn main() {
    futures_executor::block_on(observe());
}

async fn observe() {
    let log = EventLog::new(NonZeroUsize::new(2).unwrap());
    let mut fast = log.after(0);
    let mut slow = log.after(0);
    let mut rows = Vec::<u32>::new();
    let mut revision = 0;
    let mut displayed = Vec::new();
    for next in [vec![1], vec![1, 2], vec![2, 1, 3]] {
        let base = log.cursor();
        let delta = Delta::between(GENERATION, base, &rows, base + 1, &next, |id| *id).unwrap();
        rows = next;
        assert_eq!(log.push(delta), Some(base + 1));
        let Some(Event::Item { cursor, value }) = fast.next().await else {
            panic!("fast reader missed a row")
        };
        assert!(
            value
                .apply(GENERATION, &mut revision, &mut displayed, |id| *id)
                .unwrap()
        );
        assert_eq!(revision, cursor);
        assert_eq!(displayed, rows);
    }

    // The slow reader missed the first patch. In this single-writer scope
    // nothing can commit between copying the rows and reading the cursor.
    assert_eq!(
        slow.next().await,
        Some(Event::Gap {
            after: 0,
            through: 1
        })
    );
    let reset = ListUpdate::Reset {
        generation: GENERATION,
        revision: log.cursor(),
        rows: rows.clone(),
    };
    let mut recovered = Vec::new();
    let mut resumed = 0;
    assert!(
        reset
            .apply(GENERATION, &mut resumed, &mut recovered, |id| *id)
            .unwrap()
    );
    assert_eq!(recovered, [2, 1, 3]);
    let mut slow = log.after(resumed);
    drop(fast);
    let last = Delta::between(GENERATION, resumed, &rows, resumed + 1, &[3], |id| *id).unwrap();
    assert_eq!(log.push(last.clone()), Some(4));
    log.close();
    assert_eq!(log.push(last), None);
    let Some(Event::Item { value, .. }) = slow.next().await else {
        panic!("close lost the final change")
    };
    assert!(
        value
            .apply(GENERATION, &mut resumed, &mut recovered, |id| *id)
            .unwrap()
    );
    assert_eq!((resumed, recovered), (4, vec![3]));
    assert!(slow.next().await.is_none());
}
