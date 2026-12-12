//! An independent consumer. No knowledge of search, UniFFI, Wasm or the host runtime.
use rust_state_core::{Context, Feature, Input, TaskId};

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
                if let Some(id) = self.pending.take() {
                    cx.cancel(id);
                }
                self.revision = *revision;
                self.edited_at_ms = cx.now_ms();
                self.pending = Some(cx.run(WaitMs(300)));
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
    use rust_state_core::{
        Effect::{Cancel, Run},
        Expected, TestStore,
    };

    #[test]
    fn only_the_latest_edit_reaches_the_save_boundary() {
        let mut s = TestStore::new(Draft::default());
        s.send(
            8,
            |s| {
                s.revision = 8;
                s.pending = Some(1);
            },
            Expected {
                view: 8,
                effects: vec![Run {
                    id: 1,
                    work: WaitMs(300),
                }],
                ..Expected::default()
            },
        );
        s.advance_ms(120);
        s.send(
            9,
            |s| {
                s.revision = 9;
                s.edited_at_ms = 120;
                s.pending = Some(2);
            },
            Expected {
                view: 9,
                effects: vec![
                    Cancel { id: 1 },
                    Run {
                        id: 2,
                        work: WaitMs(300),
                    },
                ],
                ..Expected::default()
            },
        );
        s.advance_ms(180);
        s.late(1, ());
        s.advance_ms(120);
        s.receive(
            2,
            (),
            |s| s.pending = None,
            Expected {
                view: 9,
                facts: vec![SaveRequested {
                    revision: 9,
                    idle_ms: 300,
                }],
                ..Expected::default()
            },
        );
        s.finish();
    }
}
