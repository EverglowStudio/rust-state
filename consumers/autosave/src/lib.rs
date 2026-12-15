//! An independent consumer. No knowledge of search, UniFFI, Wasm or the host runtime.
use rust_state::{Context, Feature, Input, TaskId};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Draft {
    pub revision: u32,
    pub edited_at_ms: u64,
    pub pending: Option<TaskId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitMs(pub u32);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SaveRequested {
    pub revision: u32,
    pub idle_ms: u64,
}

impl Feature for Draft {
    type Intent = u32;
    type Reply = ();
    type Work = WaitMs;
    type Fact = SaveRequested;
    type View = u32;
    type Metric = ();
    fn view(&self) -> u32 {
        self.revision
    }
    const SCHEMA: &'static str = "autosave.debounce/v1";

    fn reduce(&mut self, input: &Input<u32, ()>, cx: &mut Context<WaitMs, SaveRequested>) {
        match input {
            Input::Send(revision) => {
                self.revision = *revision;
                self.edited_at_ms = cx.now_ms();
                cx.run_latest(&mut self.pending, WaitMs(300));
            }
            Input::Receive { .. } => {
                self.pending = None;
                cx.fact(SaveRequested {
                    revision: self.revision,
                    idle_ms: cx.now_ms() - self.edited_at_ms,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::TestStore;

    fn editing() -> (TestStore<Draft>, TaskId) {
        let mut store = TestStore::new(Draft::default(), 0);
        let first = store.send(8, |e| {
            let id = e.run(WaitMs(300));
            e.state.revision = 8;
            e.state.pending = Some(id);
            *e.view = 8;
            id
        });
        (store, first)
    }

    #[test]
    fn save_after_idle() {
        let (mut store, id) = editing();
        store.advance_ms(300);
        store.receive(id, (), |e| {
            e.state.pending = None;
            e.fact(SaveRequested {
                revision: 8,
                idle_ms: 300,
            });
        });
        store.finish();
    }

    #[test]
    fn only_the_latest_edit_reaches_the_save_boundary() {
        let (mut store, first) = editing();
        let edited_at_ms = store.advance_ms(120);
        let latest = store.send(9, |e| {
            e.cancel(first);
            let id = e.run(WaitMs(300));
            e.state.revision = 9;
            e.state.edited_at_ms = edited_at_ms;
            e.state.pending = Some(id);
            *e.view = 9;
            id
        });
        store.advance_ms(180);
        store.late(first, ());
        store.advance_ms(120);
        store.receive(latest, (), |e| {
            e.state.pending = None;
            e.fact(SaveRequested {
                revision: 9,
                idle_ms: 300,
            });
        });
        store.finish();
    }

    #[test]
    fn a_replacement_in_one_draft_does_not_cancel_another_draft() {
        let (mut left, first) = editing();
        let (mut right, other) = editing();
        let latest = left.send(10, |e| {
            e.cancel(first);
            let id = e.run(WaitMs(300));
            e.state.revision = 10;
            e.state.pending = Some(id);
            *e.view = 10;
            id
        });
        for (store, id, revision) in [(&mut left, latest, 10), (&mut right, other, 8)] {
            store.advance_ms(300);
            store.receive(id, (), |e| {
                e.state.pending = None;
                e.fact(SaveRequested {
                    revision,
                    idle_ms: 300,
                });
            });
        }
        left.late(first, ());
        left.finish();
        right.finish();
    }

    #[test]
    #[should_panic(expected = "step 2 effects[0].id: mismatch")]
    fn cancellation_must_target_the_expected_task() {
        let (mut store, _) = editing();
        store.send(9, |e| e.cancel(TaskId::MAX));
    }

    #[test]
    #[should_panic(expected = "step 2 effects[0]: expected Run, got Cancel")]
    fn a_replacement_must_account_for_cancellation_before_the_new_run() {
        let (mut store, _) = editing();
        store.send(9, |e| e.run(WaitMs(300)));
    }
}
