//! Multi-session bundle container (`RSB1`), M1 parallel timeline prefix index,
//! M2 causal-closure verifier, A1 user behavior timeline projection, A2 action
//! script DTOs, and L2 `ReplayEnvironment` research prototype primitives.

use super::{
    Completion, Continuity, EventRef, FlightError, Origin, ReplayLimits, TapeMeta, WireTape,
    compress_raw_deflate, crc32, decode_cbor, decompress_raw_deflate, encode_cbor,
};
use crate::{Admission, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const BUNDLE_MAGIC: &[u8; 4] = b"RSB1";
pub const BUNDLE_VERSION: u8 = 1;
const PREFIX_LEN: usize = 12;

/// Multi-session consistency guarantee recorded in the bundle manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum ConsistencyMode {
    /// Each session is internally linearized; cross-session snapshot is parallel (not globally atomic).
    M1Parallel = 1,
    /// Verified causal closure across all recorded `BridgeEdge` deliveries.
    M2CausalClosed = 2,
}

/// Metadata summary for one session participating in an [`RsBundle`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSpan {
    pub instance_id: u64,
    pub kind: String,
    pub schema: String,
    pub window_start_event_index: u64,
    pub first_event_index: u64,
    pub last_event_index: u64,
    pub event_count: u64,
    pub evicted_prefix_events: u64,
    pub created_global_seq: u64,
    pub ended_global_seq: Option<u64>,
    pub continuity: Continuity,
    pub completion: Completion,
    pub integrity_verified: bool,
}

/// Strictly ordered global event table entry across all sessions in the bundle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobalEventEntry {
    pub global_event_seq: u64,
    pub observed_ms: u64,
    pub session_instance_id: u64,
    pub event_index: u64,
    pub origin: Origin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
}

/// Pre-Hub attempt record (e.g. `open_result` precheck rejection or `Closed` / `Busy` before Store).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptRecord {
    pub attempt_id: u64,
    pub global_event_seq: u64,
    pub observed_ms: u64,
    pub session_instance_id: u64,
    pub origin: Origin,
    pub action_name: String,
    pub reason_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_event: Option<EventRef>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub details: BTreeMap<String, String>,
}

/// Minimal L1b publication revision witness tying a published view revision to an event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRef {
    pub global_event_seq: u64,
    pub session_instance_id: u64,
    pub event_index: u64,
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Delivery outcome observed in-situ by a runtime `Bridge`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CausalDeliveryOutcome {
    Applied,
    Rejected(Admission),
    TargetClosed,
    TargetFailed,
    TargetMissing,
}

/// Cross-session causal edge captured either in-situ from a `Bridge` or an explicit call chain.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CausalLink {
    BridgeEdge {
        source_instance: u64,
        source_event_index: u64,
        fact_cursor: u64,
        rule: String,
        delivery_index: u64,
        target_instance: u64,
        target_event_index: Option<u64>,
        outcome: CausalDeliveryOutcome,
    },
    CallChain {
        attempt_id: u64,
        source_instance: u64,
        source_event_index: Option<u64>,
        target_instance: u64,
        target_input_event: Option<u64>,
        target_task_id: Option<TaskId>,
        target_reply_event: Option<u64>,
        label: String,
    },
}

/// Structured authorized log entry aligned with the replay timeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleLogEntry {
    pub timestamp_ms: u64,
    pub level: String,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_instance_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_index: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    pub message: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, String>,
}

/// Top-level manifest inside an [`RsBundle`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleManifest {
    pub meta: TapeMeta,
    pub consistency: ConsistencyMode,
    pub sessions: Vec<SessionSpan>,
}

/// Multi-session `.rsbundle` container (`RSB1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RsBundle {
    pub manifest: BundleManifest,
    /// Map from `session_instance_id` to raw `.rst4` bytes.
    pub session_tapes: BTreeMap<u64, Vec<u8>>,
    pub global_event_index: Vec<GlobalEventEntry>,
    pub attempts: Vec<AttemptRecord>,
    pub publication_refs: Vec<PublicationRef>,
    pub causal_links: Vec<CausalLink>,
    pub authorized_logs: Vec<BundleLogEntry>,
}

impl RsBundle {
    pub fn to_bytes(&self, compression_level: u8) -> Result<Vec<u8>, FlightError> {
        let raw = encode_cbor(self, "bundle.body")?;
        let uncompressed_len =
            u32::try_from(raw.len()).map_err(|_| FlightError::BudgetExceeded("bundle_raw"))?;
        let compressed = compress_raw_deflate(&raw, compression_level);
        let payload_crc = crc32(&compressed);

        let mut out = Vec::with_capacity(PREFIX_LEN + compressed.len() + 4);
        out.extend_from_slice(BUNDLE_MAGIC);
        out.push(BUNDLE_VERSION);
        out.push(self.manifest.consistency as u8);
        out.extend_from_slice(&0u16.to_be_bytes());
        out.extend_from_slice(&uncompressed_len.to_be_bytes());
        out.extend_from_slice(&compressed);
        out.extend_from_slice(&payload_crc.to_be_bytes());
        Ok(out)
    }

    pub fn from_bytes(bytes: &[u8], limits: &ReplayLimits) -> Result<Self, FlightError> {
        if bytes.len() > limits.max_import_bytes {
            return Err(FlightError::BudgetExceeded("bundle_import_bytes"));
        }
        if bytes.len() < PREFIX_LEN + 4 {
            return Err(FlightError::InvalidFormat("truncated RSB1 bundle"));
        }
        if &bytes[0..4] != BUNDLE_MAGIC {
            return Err(FlightError::InvalidFormat("RSB1 magic mismatch"));
        }
        if bytes[4] != BUNDLE_VERSION {
            return Err(FlightError::InvalidFormat("unsupported RSB1 version"));
        }
        let flags = u16::from_be_bytes([bytes[6], bytes[7]]);
        if flags != 0 {
            return Err(FlightError::InvalidFormat("unsupported RSB1 flags"));
        }
        let uncompressed_len =
            u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
        if uncompressed_len > limits.max_uncompressed_bytes {
            return Err(FlightError::BudgetExceeded("bundle_uncompressed_bytes"));
        }

        let payload_end = bytes.len() - 4;
        let expected_crc = u32::from_be_bytes([
            bytes[payload_end],
            bytes[payload_end + 1],
            bytes[payload_end + 2],
            bytes[payload_end + 3],
        ]);
        let actual_crc = crc32(&bytes[PREFIX_LEN..payload_end]);
        if actual_crc != expected_crc {
            return Err(FlightError::ChecksumMismatch("bundle_crc32"));
        }

        let raw = decompress_raw_deflate(
            &bytes[PREFIX_LEN..payload_end],
            limits.max_uncompressed_bytes,
            "bundle.body",
        )?;
        if raw.len() != uncompressed_len {
            return Err(FlightError::InvalidFormat(
                "bundle uncompressed length mismatch",
            ));
        }
        let bundle: Self = decode_cbor(&raw, "bundle.body")?;
        if bundle.manifest.sessions.len() > limits.max_bundle_sessions {
            return Err(FlightError::BudgetExceeded("bundle_max_sessions"));
        }
        if bundle.global_event_index.len() > limits.max_events {
            return Err(FlightError::BudgetExceeded("bundle_max_events"));
        }
        // Validate embedded session tapes against limits as well.
        for tape_bytes in bundle.session_tapes.values() {
            let _ = WireTape::from_bytes(tape_bytes, limits)?;
        }
        Ok(bundle)
    }

    /// Build the O(S + G) sparse prefix index mapping `global_cursor (0..=G)` to each
    /// session's exact local cursor state without ever projecting future checkpoints
    /// into earlier global positions or allocating quadratic `S × G` maps.
    pub fn build_timeline_index(&self) -> Result<BundleTimelineIndex, FlightError> {
        BundleTimelineIndex::from_bundle(self)
    }
}

/// Deterministic local state of one session at a given `global_cursor`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionCursorState {
    /// Session had not been created yet at this `global_cursor`.
    NotCreated,
    /// Session existed, but events at this position were evicted by rolling window.
    PrefixEvicted { evicted_events: u64 },
    /// Session is active at local cursor (`0` = start checkpoint, `1..=N` = after Nth retained event).
    At {
        local_cursor: usize,
        event_index: u64,
    },
    /// Session has ended; last retained cursor is preserved for inspection.
    Ended {
        local_cursor: usize,
        event_index: u64,
    },
}

/// Linear-memory O(S + G) sparse per-session prefix index supporting O(log K) lookup of
/// every session's local cursor at any `global_cursor` in `0..=global_event_index.len()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleTimelineIndex {
    entries: Vec<GlobalEventEntry>,
    /// Per-session strictly ascending `(global_cursor, state)` change points.
    per_session: BTreeMap<u64, Vec<(usize, SessionCursorState)>>,
}

impl BundleTimelineIndex {
    pub fn from_bundle(bundle: &RsBundle) -> Result<Self, FlightError> {
        let mut prev_seq = 0u64;
        for entry in &bundle.global_event_index {
            if entry.global_event_seq <= prev_seq {
                return Err(FlightError::InvalidFormat(
                    "global_event_index must have strictly increasing global_event_seq",
                ));
            }
            prev_seq = entry.global_event_seq;
        }

        let gseqs: Vec<u64> = bundle
            .global_event_index
            .iter()
            .map(|e| e.global_event_seq)
            .collect();

        let mut per_session: BTreeMap<u64, Vec<(usize, SessionCursorState)>> = BTreeMap::new();
        let mut spans: BTreeMap<u64, &SessionSpan> = BTreeMap::new();
        for span in &bundle.manifest.sessions {
            spans.insert(span.instance_id, span);
            let initial_st = if span.created_global_seq > 0 {
                SessionCursorState::NotCreated
            } else if span.evicted_prefix_events > 0 {
                SessionCursorState::PrefixEvicted {
                    evicted_events: span.evicted_prefix_events,
                }
            } else {
                SessionCursorState::At {
                    local_cursor: 0,
                    event_index: span.window_start_event_index,
                }
            };
            let mut changes = vec![(0usize, initial_st)];
            if span.created_global_seq > 0 {
                let first_created_idx = gseqs.partition_point(|&s| s < span.created_global_seq);
                if first_created_idx < gseqs.len() {
                    let created_cursor = first_created_idx + 1;
                    let created_st = if span.evicted_prefix_events > 0 {
                        SessionCursorState::PrefixEvicted {
                            evicted_events: span.evicted_prefix_events,
                        }
                    } else {
                        SessionCursorState::At {
                            local_cursor: 0,
                            event_index: span.window_start_event_index,
                        }
                    };
                    changes.push((created_cursor, created_st));
                }
            }
            per_session.insert(span.instance_id, changes);
        }

        let push_change =
            |list: &mut Vec<(usize, SessionCursorState)>, cursor: usize, st: SessionCursorState| {
                if let Some(last) = list.last_mut() {
                    if last.0 == cursor {
                        last.1 = st;
                        return;
                    }
                    if last.1 == st {
                        return;
                    }
                }
                list.push((cursor, st));
            };

        for (idx, entry) in bundle.global_event_index.iter().enumerate() {
            let cursor = idx + 1;
            let gseq = entry.global_event_seq;
            if let (Some(span), Some(changes)) = (
                spans.get(&entry.session_instance_id),
                per_session.get_mut(&entry.session_instance_id),
            ) {
                let st = if entry.event_index <= span.window_start_event_index {
                    SessionCursorState::PrefixEvicted {
                        evicted_events: span.evicted_prefix_events,
                    }
                } else {
                    let local_cursor =
                        usize::try_from(entry.event_index - span.window_start_event_index)
                            .map_err(|_| FlightError::IntegerOverflow("local_cursor"))?;
                    if span.ended_global_seq.is_some_and(|e| gseq >= e) {
                        SessionCursorState::Ended {
                            local_cursor,
                            event_index: entry.event_index,
                        }
                    } else {
                        SessionCursorState::At {
                            local_cursor,
                            event_index: entry.event_index,
                        }
                    }
                };
                push_change(changes, cursor, st);
            }
        }

        for (&id, span) in &spans {
            if let Some(end_seq) = span.ended_global_seq {
                let first_ended_idx = gseqs.partition_point(|&s| s < end_seq);
                if first_ended_idx < gseqs.len() {
                    let end_cursor = first_ended_idx + 1;
                    if let Some(changes) = per_session.get_mut(&id) {
                        let insert_pos = changes.partition_point(|(c, _)| *c <= end_cursor);
                        let prior = if insert_pos > 0 {
                            changes[insert_pos - 1].1
                        } else {
                            SessionCursorState::NotCreated
                        };
                        if let SessionCursorState::At {
                            local_cursor,
                            event_index,
                        } = prior
                        {
                            let ended_st = SessionCursorState::Ended {
                                local_cursor,
                                event_index,
                            };
                            if insert_pos > 0 && changes[insert_pos - 1].0 == end_cursor {
                                changes[insert_pos - 1].1 = ended_st;
                            } else {
                                changes.insert(insert_pos, (end_cursor, ended_st));
                            }
                        }
                    }
                }
            }
        }

        Ok(Self {
            entries: bundle.global_event_index.clone(),
            per_session,
        })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn entry(&self, global_cursor: usize) -> Option<&GlobalEventEntry> {
        if global_cursor == 0 {
            None
        } else {
            self.entries.get(global_cursor - 1)
        }
    }

    pub fn session_state(
        &self,
        global_cursor: usize,
        session_instance_id: u64,
    ) -> Option<SessionCursorState> {
        if global_cursor > self.entries.len() {
            return None;
        }
        let changes = self.per_session.get(&session_instance_id)?;
        let pos = changes.partition_point(|(c, _)| *c <= global_cursor);
        pos.checked_sub(1).map(|i| changes[i].1)
    }

    pub fn snapshot(&self, global_cursor: usize) -> Option<BTreeMap<u64, SessionCursorState>> {
        if global_cursor > self.entries.len() {
            return None;
        }
        let mut out = BTreeMap::new();
        for (&id, changes) in &self.per_session {
            let pos = changes.partition_point(|(c, _)| *c <= global_cursor);
            if let Some(i) = pos.checked_sub(1) {
                out.insert(id, changes[i].1);
            }
        }
        Some(out)
    }
}

/// Violation reported by M2 causal-closure verification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CausalViolation {
    pub source_instance: u64,
    pub required_source_event_index: u64,
    pub actual_source_last_event_index: Option<u64>,
    pub target_instance: u64,
    pub target_event_index: u64,
    pub rule: String,
}

/// Verify M2 causal closure: if target session B includes event `target_event_index`
/// caused by source session A at `source_event_index`, then A's retained window MUST
/// cover `source_event_index` (neither truncated before it nor missing A).
pub fn verify_causal_closure(bundle: &RsBundle) -> Result<(), CausalViolation> {
    let spans: BTreeMap<u64, &SessionSpan> = bundle
        .manifest
        .sessions
        .iter()
        .map(|s| (s.instance_id, s))
        .collect();

    for link in &bundle.causal_links {
        if let CausalLink::BridgeEdge {
            source_instance,
            source_event_index,
            rule,
            target_instance,
            target_event_index: Some(target_ev),
            ..
        } = link
        {
            let target_contains = spans.get(target_instance).is_some_and(|t| {
                t.event_count > 0
                    && *target_ev >= t.first_event_index
                    && *target_ev <= t.last_event_index
            });
            if !target_contains {
                continue;
            }
            let source_ok = spans.get(source_instance).is_some_and(|s| {
                s.event_count > 0
                    && *source_event_index >= s.first_event_index
                    && *source_event_index <= s.last_event_index
            });
            if !source_ok {
                return Err(CausalViolation {
                    source_instance: *source_instance,
                    required_source_event_index: *source_event_index,
                    actual_source_last_event_index: spans
                        .get(source_instance)
                        .map(|s| s.last_event_index),
                    target_instance: *target_instance,
                    target_event_index: *target_ev,
                    rule: rule.clone(),
                });
            }
        }
    }
    Ok(())
}

/// Track A1: compact user-behavior timeline entry (strictly `Origin::User` only).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct A1TimelineEntry {
    pub global_event_seq: u64,
    pub observed_delta_ms: u64,
    pub session_instance_id: u64,
    pub event_index: Option<u64>,
    pub attempt_id: Option<u64>,
    pub action_name: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
}

/// Project a compact A1 user behavior timeline from an [`RsBundle`].
/// Strictly includes ONLY events and attempts explicitly marked [`Origin::User`].
pub fn project_a1_user_timeline(bundle: &RsBundle) -> Vec<A1TimelineEntry> {
    #[derive(Clone)]
    struct Raw {
        gseq: u64,
        observed_ms: u64,
        session_instance_id: u64,
        event_index: Option<u64>,
        attempt_id: Option<u64>,
        action_name: String,
        outcome: String,
        correlation_id: Option<String>,
    }

    let mut rows = Vec::new();
    for ev in &bundle.global_event_index {
        if ev.origin == Origin::User {
            rows.push(Raw {
                gseq: ev.global_event_seq,
                observed_ms: ev.observed_ms,
                session_instance_id: ev.session_instance_id,
                event_index: Some(ev.event_index),
                attempt_id: None,
                action_name: ev
                    .action_name
                    .clone()
                    .unwrap_or_else(|| "user_event".to_owned()),
                outcome: "recorded".to_owned(),
                correlation_id: ev.correlation_id.clone(),
            });
        }
    }
    for att in &bundle.attempts {
        if att.origin == Origin::User {
            rows.push(Raw {
                gseq: att.global_event_seq,
                observed_ms: att.observed_ms,
                session_instance_id: att.session_instance_id,
                event_index: att.target_event.map(|r| r.event_index),
                attempt_id: Some(att.attempt_id),
                action_name: att.action_name.clone(),
                outcome: att.reason_code.clone(),
                correlation_id: att.correlation_id.clone(),
            });
        }
    }
    rows.sort_by_key(|r| (r.gseq, r.attempt_id.unwrap_or(0)));

    let mut prev_ms = 0u64;
    let mut out = Vec::with_capacity(rows.len());
    for (i, r) in rows.into_iter().enumerate() {
        let delta = if i == 0 {
            0
        } else {
            r.observed_ms.saturating_sub(prev_ms)
        };
        prev_ms = r.observed_ms;
        out.push(A1TimelineEntry {
            global_event_seq: r.gseq,
            observed_delta_ms: delta,
            session_instance_id: r.session_instance_id,
            event_index: r.event_index,
            attempt_id: r.attempt_id,
            action_name: r.action_name,
            outcome: r.outcome,
            correlation_id: r.correlation_id,
        });
    }
    out
}

/// Track A2: decoupled executable test action DTO (never raw reducer `Intent`, never
/// targets production backends by default).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionScriptEntry {
    pub step: u64,
    pub action: String,
    pub target_env: String,
    pub wait_condition: Option<String>,
    pub params: BTreeMap<String, String>,
}

/// Phase 4 L2 research prototype: fail-closed deterministic replay environment scheduler.
/// Never guesses or injects unrecorded completions and never touches real network/DB.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledExpectation {
    pub step: u64,
    pub session_instance_id: u64,
    pub task_id: Option<TaskId>,
    pub label: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduleDivergence {
    pub step: u64,
    pub expected: Option<ScheduledExpectation>,
    pub actual_session_instance_id: u64,
    pub actual_task_id: Option<TaskId>,
    pub actual_label: String,
}

/// Fail-closed deterministic schedule verifier for L2 `ReplayEnvironment` experiments (R17).
#[derive(Clone, Debug, Default)]
pub struct ReplayEnvironment {
    schedule: Vec<ScheduledExpectation>,
    cursor: usize,
    halted: Option<ScheduleDivergence>,
}

impl ReplayEnvironment {
    pub fn new(schedule: Vec<ScheduledExpectation>) -> Self {
        Self {
            schedule,
            cursor: 0,
            halted: None,
        }
    }

    pub fn halted(&self) -> Option<&ScheduleDivergence> {
        self.halted.as_ref()
    }

    pub fn remaining(&self) -> usize {
        self.schedule.len().saturating_sub(self.cursor)
    }

    /// Observe the next actual scheduled delivery. On the first mismatch with the recorded
    /// schedule, transitions permanently into fail-closed halted state and returns the
    /// exact [`ScheduleDivergence`].
    pub fn observe(
        &mut self,
        session_instance_id: u64,
        task_id: Option<TaskId>,
        label: impl Into<String>,
    ) -> Result<u64, ScheduleDivergence> {
        let label = label.into();
        if let Some(existing) = &self.halted {
            return Err(existing.clone());
        }
        let expected = self.schedule.get(self.cursor).cloned();
        match &expected {
            Some(exp)
                if exp.session_instance_id == session_instance_id
                    && exp.task_id == task_id
                    && exp.label == label =>
            {
                let step = exp.step;
                self.cursor += 1;
                Ok(step)
            }
            _ => {
                let div = ScheduleDivergence {
                    step: self.cursor as u64 + 1,
                    expected,
                    actual_session_instance_id: session_instance_id,
                    actual_task_id: task_id,
                    actual_label: label,
                };
                self.halted = Some(div.clone());
                Err(div)
            }
        }
    }
}
