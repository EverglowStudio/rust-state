use rust_state_core::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};

const PAGE: usize = 20;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Intent {
    Start(String),
    More,
    Reset,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Work {
    Fetch(String),
    Resolve(Vec<u32>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Candidates(Vec<u32>),
    Rows(Vec<Row>),
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fact {
    EmptySearch,
    PageApplied { kept: u32 },
    FetchFailed,
    ResolveFailed,
}

/// Closed vocabulary at the export boundary. No user-controlled strings.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[cfg_attr(not(target_arch = "wasm32"), derive(uniffi::Enum))]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    NoCandidates,
    PageEmpty,
    PageNonempty,
    FetchFailed,
    ResolveFailed,
}

impl From<Fact> for Metric {
    fn from(fact: Fact) -> Self {
        match fact {
            Fact::EmptySearch => Self::NoCandidates,
            Fact::PageApplied { kept: 0 } => Self::PageEmpty,
            Fact::PageApplied { .. } => Self::PageNonempty,
            Fact::FetchFailed => Self::FetchFailed,
            Fact::ResolveFailed => Self::ResolveFailed,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(not(target_arch = "wasm32"), derive(uniffi::Record))]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub id: u32,
    pub title: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[cfg_attr(not(target_arch = "wasm32"), derive(uniffi::Record))]
pub struct Snapshot {
    pub revision: u64,
    pub rows: Vec<Row>,
    pub pending: bool,
    pub more: bool,
    pub failed: bool,
    pub closed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Stage {
    Fetch,
    Resolve { count: usize },
}

/// Everything needed for the next transition, including the cursor invisible to UI.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Search {
    pub pending: Option<(TaskId, Stage)>,
    pub candidates: Vec<u32>,
    pub offset: usize,
    pub rows: Vec<Row>,
    pub failed: bool,
}

impl Search {
    pub fn view(&self, revision: u64) -> Snapshot {
        Snapshot {
            revision,
            rows: self.rows.clone(),
            pending: self.pending.is_some(),
            more: self.offset < self.candidates.len() && (self.offset > 0 || self.failed),
            failed: self.failed,
            closed: false,
        }
    }

    fn page(&mut self, cx: &mut Context<Work, Fact>) {
        let count = (self.candidates.len() - self.offset).min(PAGE);
        let ids = self.candidates[self.offset..self.offset + count].to_vec();
        self.failed = false;
        self.pending = Some((cx.run(Work::Resolve(ids)), Stage::Resolve { count }));
    }

    fn complete(&mut self, reply: Reply, cx: &mut Context<Work, Fact>) {
        let Some((_, stage)) = self.pending.take() else {
            return;
        };
        match (stage, reply) {
            (Stage::Fetch, Reply::Candidates(ids)) => {
                if ids.is_empty() {
                    cx.fact(Fact::EmptySearch);
                } else {
                    self.candidates = ids;
                    self.page(cx);
                }
            }
            (Stage::Resolve { count }, Reply::Rows(rows)) => {
                cx.fact(Fact::PageApplied {
                    kept: rows.len() as u32,
                });
                self.rows.extend(rows);
                // A missing row still consumes its candidate slot.
                self.offset += count;
            }
            (stage, _) => {
                self.failed = true;
                cx.fact(match stage {
                    Stage::Fetch => Fact::FetchFailed,
                    Stage::Resolve { .. } => Fact::ResolveFailed,
                });
            }
        }
    }
}

// Returned rows must be an ordered subsequence of this page, with holes allowed.
fn valid_page(ids: &[u32], rows: &[Row]) -> bool {
    let mut remaining = ids.iter();
    rows.iter().all(|row| remaining.any(|id| *id == row.id))
}

impl Feature for Search {
    type Intent = Intent;
    type Reply = Reply;
    type Work = Work;
    type Fact = Fact;
    const SCHEMA: &'static str = "demo.search/v1";

    fn accepts(&self, id: TaskId, reply: &Reply) -> bool {
        let Some((expected, stage)) = &self.pending else {
            return false;
        };
        if *expected != id {
            return false;
        }
        match (stage, reply) {
            (_, Reply::Failed) => true,
            (Stage::Fetch, Reply::Candidates(ids)) => {
                let mut seen = std::collections::BTreeSet::new();
                ids.iter().all(|id| seen.insert(*id))
            }
            (Stage::Resolve { count }, Reply::Rows(rows)) => {
                valid_page(&self.candidates[self.offset..self.offset + count], rows)
            }
            _ => false,
        }
    }

    fn reduce(&mut self, input: Input<Intent, Reply>, cx: &mut Context<Work, Fact>) {
        match input {
            Input::Send(action @ (Intent::Start(_) | Intent::Reset)) => {
                if let Some((id, _)) = self.pending.take() {
                    cx.cancel(id);
                }
                *self = Self::default();
                if let Intent::Start(query) = action {
                    let query = query.trim();
                    if !query.is_empty() {
                        self.pending = Some((cx.run(Work::Fetch(query.to_owned())), Stage::Fetch));
                    }
                }
            }
            Input::Send(Intent::More) => {
                if self.pending.is_none() && self.offset < self.candidates.len() {
                    self.page(cx);
                }
            }
            Input::Receive { reply, .. } => self.complete(reply, cx),
        }
    }
}
