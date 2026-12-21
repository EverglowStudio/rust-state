use rust_state::{Context, Feature, Input, Step, TaskId};
use serde::{Deserialize, Serialize};

const PAGE: usize = 20;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Enum)]
pub enum Intent {
    Start { query: String },
    Retry,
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Enum)]
#[serde(rename_all = "snake_case")]
pub enum MetricKind {
    SearchStarted,
    MoreStarted,
    RetryStarted,
    NoCandidates,
    PageEmpty,
    PageNonempty,
    FetchFailed,
    ResolveFailed,
}

impl From<&Fact> for MetricKind {
    fn from(fact: &Fact) -> Self {
        match fact {
            Fact::EmptySearch => Self::NoCandidates,
            Fact::PageApplied { kept: 0 } => Self::PageEmpty,
            Fact::PageApplied { .. } => Self::PageNonempty,
            Fact::FetchFailed => Self::FetchFailed,
            Fact::ResolveFailed => Self::ResolveFailed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Enum)]
#[serde(rename_all = "snake_case")]
pub enum Latency {
    Under50Ms,
    Under200Ms,
    Under1S,
    Under5S,
    AtLeast5S,
}

impl From<u64> for Latency {
    fn from(ms: u64) -> Self {
        match ms {
            0..50 => Self::Under50Ms,
            50..200 => Self::Under200Ms,
            200..1000 => Self::Under1S,
            1000..5000 => Self::Under5S,
            _ => Self::AtLeast5S,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Record)]
#[serde(deny_unknown_fields)]
pub struct Metric {
    pub kind: MetricKind,
    pub latency: Option<Latency>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, uniffi::Record)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub id: u32,
    pub title: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, uniffi::Record)]
pub struct SearchView {
    pub query: String,
    pub rows: Vec<Row>,
    pub pending: bool,
    pub more: bool,
    pub failed: bool,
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
    pub query: String,
    pub started_ms: u64,
    pub pending: Option<(TaskId, Stage)>,
    pub candidates: Vec<u32>,
    pub offset: usize,
    pub rows: Vec<Row>,
    pub failed: bool,
}

impl Search {
    fn fetch(&mut self, cx: &mut Context<Work, Fact>) {
        self.failed = false;
        self.started_ms = cx.now_ms();
        self.pending = Some((cx.run(Work::Fetch(self.query.clone())), Stage::Fetch));
    }

    fn page(&mut self, cx: &mut Context<Work, Fact>) {
        let count = (self.candidates.len() - self.offset).min(PAGE);
        let ids = self.candidates[self.offset..self.offset + count].to_vec();
        self.failed = false;
        self.pending = Some((cx.run(Work::Resolve(ids)), Stage::Resolve { count }));
    }

    fn complete(&mut self, reply: &Reply, cx: &mut Context<Work, Fact>) {
        let Some((_, stage)) = self.pending.take() else {
            return;
        };
        match (stage, reply) {
            (Stage::Fetch, Reply::Candidates(ids)) => {
                if ids.is_empty() {
                    cx.fact(Fact::EmptySearch);
                } else {
                    self.candidates.clone_from(ids);
                    self.page(cx);
                }
            }
            (Stage::Resolve { count }, Reply::Rows(rows)) => {
                cx.fact(Fact::PageApplied {
                    kept: rows.len() as u32,
                });
                self.rows.extend_from_slice(rows);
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
    type ExpectedReply = Option<usize>;
    fn expected(work: &Work) -> Option<usize> {
        match work {
            Work::Fetch(_) => None,
            Work::Resolve(ids) => Some(ids.len()),
        }
    }
    type Intent = Intent;
    type Reply = Reply;
    type Work = Work;
    type Fact = Fact;
    type View = SearchView;
    type Metric = Metric;
    const SCHEMA: &'static str = "demo.search/v2";

    fn view(&self) -> SearchView {
        SearchView {
            query: self.query.clone(),
            rows: self.rows.clone(),
            pending: self.pending.is_some(),
            more: self.offset < self.candidates.len() && self.offset > 0,
            failed: self.failed,
        }
    }

    fn metrics(&self, input: &Input<Intent, Reply>, step: &Step<Work, Fact>) -> Vec<Metric> {
        // Suppress blank queries, repeated taps while pending and exhausted cursors.
        if let Input::Send(intent) = input {
            if !step
                .effects
                .iter()
                .any(|e| matches!(e, rust_state::Effect::Run { .. }))
            {
                return vec![];
            }
            let kind = match intent {
                Intent::Start { .. } => MetricKind::SearchStarted,
                Intent::More => MetricKind::MoreStarted,
                Intent::Retry => MetricKind::RetryStarted,
                Intent::Reset => return vec![],
            };
            return vec![Metric {
                kind,
                latency: None,
            }];
        }
        step.facts
            .iter()
            .map(|fact| Metric {
                kind: fact.into(),
                latency: Some((step.time_ms - self.started_ms).into()),
            })
            .collect()
    }

    fn accepts(&self, id: TaskId, evidence: &Self::ExpectedReply, reply: &Reply) -> bool {
        let Some((expected, stage)) = &self.pending else {
            return false;
        };
        if *expected != id
            || *evidence
                != match stage {
                    Stage::Fetch => None,
                    Stage::Resolve { count } => Some(*count),
                }
        {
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

    fn reduce(&mut self, input: &Input<Intent, Reply>, cx: &mut Context<Work, Fact>) {
        match input {
            Input::Send(action @ (Intent::Start { .. } | Intent::Reset)) => {
                if let Some((id, _)) = self.pending.take() {
                    cx.cancel(id);
                }
                *self = Self::default();
                if let Intent::Start { query } = action {
                    self.query = query.trim().to_owned();
                    if !self.query.is_empty() {
                        self.fetch(cx);
                    }
                }
            }
            Input::Send(Intent::More) => {
                if !self.failed && self.pending.is_none() && self.offset < self.candidates.len() {
                    self.started_ms = cx.now_ms();
                    self.page(cx);
                }
            }
            Input::Send(Intent::Retry) => {
                if self.failed && self.pending.is_none() {
                    if self.candidates.is_empty() {
                        self.fetch(cx);
                    } else {
                        self.started_ms = cx.now_ms();
                        self.page(cx);
                    }
                }
            }
            Input::Receive { reply, .. } => self.complete(reply, cx),
        }
    }
}
