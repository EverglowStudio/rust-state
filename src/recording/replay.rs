//! Canonical replay execution core (`ReplaySession<S>`) and time-travel scrubber
//! (`ReplayPlayer<S>`) with non-`Clone` (`from_encoded`) and byte-budgeted sparse
//! checkpoint cache (`from_cloneable`, strict `k < target` rule).

use super::{
    Completion, Continuity, EndReason, EventRef, FlightError, FlightReplayable, Integrity,
    OpaqueCorrelation, Origin, PeriodicDigest, RecordEnvelope, RecordEventPayload,
    RecordingProfile, ReplayLimits, StepWitness, StrictReplayable, TapeMeta, WireTape, decode_cbor,
    decompress_raw_deflate, hash_cbor, hash_store_canonical, hash_store_tasks,
};
use crate::{
    Admission, Divergence, Effect, Feature, Input, Mismatch, Store, TaskId,
    replay::verify_checkpoint, testing::Location,
};
use std::collections::{BTreeMap, VecDeque};

/// Optional product-level executability validator applied to decoded checkpoints
/// and immediately after every replayed transition (before view/metrics projections).
pub type StepValidator<S> = fn(&S) -> Result<(), &'static str>;

/// Safe headroom bound preventing untrusted checkpoints from panicking on `TaskId` allocation.
const MAX_SAFE_REPLAY_TASK_ID: TaskId = u64::MAX / 2;

/// Classification of one frame in [`ReplayPlayer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayFrameKind {
    Initial,
    InputSend,
    InputReceive { task_id: TaskId },
    TaskRetired { task_id: TaskId },
    TasksRetired,
    SessionEnded { reason: EndReason },
}

/// Complete observed frame at cursor `0..=N`.
/// Metrics are explicitly labeled `projected_metrics` (computed purely on `Admission::Applied`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayFrame<S: Feature> {
    pub cursor: usize,
    pub event_index: u64,
    pub store_seq: u64,
    pub global_event_seq: u64,
    pub observed_ms: u64,
    pub store_time_ms: u64,
    pub input_time_ms: Option<u64>,
    pub origin: Option<Origin>,
    pub action_name: Option<String>,
    pub correlation_id: Option<OpaqueCorrelation>,
    pub parent_event: Option<EventRef>,
    pub kind: ReplayFrameKind,
    pub admission: Option<Admission>,
    pub effects: Vec<Effect<S::Work>>,
    pub facts: Vec<S::Fact>,
    pub projected_metrics: Vec<S::Metric>,
    pub view: S::View,
    pub pending_count: usize,
    pub draining_count: usize,
    pub check_error: Option<&'static str>,
}

/// Lightweight marker for timeline scrubber rendering without sending full state per step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimelineMarker {
    pub cursor: usize,
    pub event_index: u64,
    pub store_seq: u64,
    pub global_event_seq: u64,
    pub observed_ms: u64,
    pub origin: Origin,
    pub action_name: Option<String>,
    pub kind: ReplayFrameKind,
    pub admission: Option<Admission>,
    pub has_effects: bool,
    pub has_facts: bool,
    pub check_failed: bool,
}

/// Orthogonal replay summary (`Integrity × Continuity × Completion`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaySummary {
    pub schema: String,
    pub meta: TapeMeta,
    pub profile: u8,
    pub session_instance_id: u64,
    pub total_events: usize,
    pub window_start_event_index: u64,
    pub first_event_index: u64,
    pub last_event_index: u64,
    pub evicted_prefix_events: u64,
    pub integrity: Integrity,
    pub continuity: Continuity,
    pub completion: Completion,
}

/// Terminal result of a full canonical [`ReplaySession::verify`] pass.
pub struct ReplayVerification<S: Feature> {
    pub summary: ReplaySummary,
    pub markers: Vec<TimelineMarker>,
    pub final_store: Store<S>,
}

struct DecodedTape<S: FlightReplayable> {
    tape: WireTape,
    checkpoint_raw: Vec<u8>,
    events: Vec<RecordEnvelope<S::Intent, S::Reply>>,
    input_event_count: u64,
    witnesses: BTreeMap<u64, StepWitness>,
    periodic_digests: BTreeMap<u64, PeriodicDigest>,
}

type EnvelopeList<S> = Vec<RecordEnvelope<<S as Feature>::Intent, <S as Feature>::Reply>>;

fn decode_chunk_envelopes<S: FlightReplayable>(
    raw: &[u8],
    expected_count: u64,
    first_event_index: u64,
) -> Result<EnvelopeList<S>, FlightError> {
    let mut out = Vec::with_capacity(
        usize::try_from(expected_count).map_err(|_| FlightError::BudgetExceeded("chunk_events"))?,
    );
    let mut pos = 0usize;
    let mut expected_idx = first_event_index;
    while pos < raw.len() {
        if raw.len() - pos < 4 {
            return Err(FlightError::InvalidFormat(
                "truncated envelope frame length",
            ));
        }
        let len = u32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]) as usize;
        pos += 4;
        let end = pos
            .checked_add(len)
            .ok_or(FlightError::IntegerOverflow("envelope_end"))?;
        if end > raw.len() {
            return Err(FlightError::InvalidFormat("truncated envelope frame body"));
        }
        let env: RecordEnvelope<S::Intent, S::Reply> =
            decode_cbor(&raw[pos..end], "record.envelope")?;
        if env.event_index != expected_idx {
            return Err(FlightError::InvalidFormat(
                "non-contiguous envelope event_index",
            ));
        }
        expected_idx = expected_idx
            .checked_add(1)
            .ok_or(FlightError::IntegerOverflow("event_index"))?;
        out.push(env);
        pos = end;
    }
    if out.len() as u64 != expected_count {
        return Err(FlightError::InvalidFormat(
            "chunk decoded event count mismatch",
        ));
    }
    Ok(out)
}

fn decode_tape<S: FlightReplayable>(
    tape: WireTape,
    limits: &ReplayLimits,
) -> Result<DecodedTape<S>, FlightError> {
    // Always enforce mandatory structural, sidecar, and allocation bounds even on typed WireTape!
    tape.validate(limits)?;
    if tape.header.schema != S::SCHEMA {
        return Err(FlightError::SchemaMismatch {
            expected: S::SCHEMA.to_owned(),
            actual: tape.header.schema,
        });
    }

    let checkpoint_raw = decompress_raw_deflate(
        &tape.checkpoint_compressed,
        limits.max_uncompressed_bytes,
        "checkpoint",
    )?;
    if checkpoint_raw.len() != tape.header.checkpoint_uncompressed_len as usize {
        return Err(FlightError::InvalidFormat(
            "checkpoint uncompressed length mismatch",
        ));
    }

    let mut events = Vec::with_capacity(
        usize::try_from(tape.header.event_count)
            .map_err(|_| FlightError::BudgetExceeded("max_events"))?,
    );
    for (entry, compressed) in tape
        .header
        .chunk_directory
        .iter()
        .zip(&tape.chunks_compressed)
    {
        let raw = decompress_raw_deflate(compressed, limits.max_chunk_uncompressed_bytes, "chunk")?;
        if raw.len() != entry.uncompressed_len as usize {
            return Err(FlightError::InvalidFormat(
                "chunk uncompressed length mismatch",
            ));
        }
        let mut decoded =
            decode_chunk_envelopes::<S>(&raw, entry.event_count, entry.first_event_index)?;
        events.append(&mut decoded);
    }

    let input_event_count = events
        .iter()
        .filter(|e| matches!(e.payload, RecordEventPayload::Input { .. }))
        .count() as u64;

    let mut witnesses = BTreeMap::new();
    if !tape.witnesses_compressed.is_empty() {
        let raw = decompress_raw_deflate(
            &tape.witnesses_compressed,
            limits.max_uncompressed_bytes,
            "witnesses",
        )?;
        if raw.len() != tape.header.witnesses_uncompressed_len as usize {
            return Err(FlightError::InvalidFormat(
                "witnesses uncompressed length mismatch",
            ));
        }
        let list: Vec<StepWitness> = decode_cbor(&raw, "witnesses")?;
        for w in list {
            witnesses.insert(w.event_index, w);
        }
    }

    let mut periodic_digests = BTreeMap::new();
    if !tape.periodic_digests_compressed.is_empty() {
        let raw = decompress_raw_deflate(
            &tape.periodic_digests_compressed,
            limits.max_uncompressed_bytes,
            "periodic_digests",
        )?;
        if raw.len() != tape.header.periodic_digests_uncompressed_len as usize {
            return Err(FlightError::InvalidFormat(
                "periodic_digests uncompressed length mismatch",
            ));
        }
        let list: Vec<PeriodicDigest> = decode_cbor(&raw, "periodic_digests")?;
        for d in list {
            periodic_digests.insert(d.event_index, d);
        }
    }

    Ok(DecodedTape {
        tape,
        checkpoint_raw,
        events,
        input_event_count,
        witnesses,
        periodic_digests,
    })
}

fn decode_and_validate_checkpoint<S: FlightReplayable>(
    raw: &[u8],
    input_event_count: u64,
    validator: Option<StepValidator<S>>,
) -> Result<Store<S>, FlightError> {
    let store: Store<S> = decode_cbor(raw, "store.checkpoint")?;
    verify_checkpoint(&store).map_err(|d| FlightError::CheckpointInvalid(d.path))?;
    if store.sequence().checked_add(input_event_count).is_none() {
        return Err(FlightError::IntegerOverflow("checkpoint.seq"));
    }
    if store.last_task_id() > MAX_SAFE_REPLAY_TASK_ID {
        return Err(FlightError::IntegerOverflow("checkpoint.tasks.last"));
    }
    if let Some(check_state) = validator {
        if let Err(path) = check_state(store.state()) {
            return Err(FlightError::CheckpointInvalid(path.to_owned()));
        }
    }
    Ok(store)
}

fn check_store<S: Feature>(
    store: &Store<S>,
    validator: Option<StepValidator<S>>,
) -> Option<&'static str> {
    if let Err(path) = store.check() {
        return Some(path);
    }
    if let Some(check_state) = validator {
        if let Err(path) = check_state(store.state()) {
            return Some(path);
        }
    }
    None
}

fn check_headroom<S: Feature>(store: &Store<S>) -> Result<(), FlightError> {
    if store.sequence() == u64::MAX {
        return Err(FlightError::IntegerOverflow("store.seq"));
    }
    if store.last_task_id() > MAX_SAFE_REPLAY_TASK_ID {
        return Err(FlightError::IntegerOverflow("store.tasks.last"));
    }
    Ok(())
}

/// Single canonical execution & verification core shared by CLI, tests, and [`ReplayPlayer`].
pub struct ReplaySession<S: Feature>(std::marker::PhantomData<fn() -> S>);

impl<S: FlightReplayable> ReplaySession<S> {
    /// Build the initial cursor-0 [`ReplayFrame`] directly from `store`.
    pub fn initial_frame(
        store: &Store<S>,
        window_start_event_index: u64,
        start_time_ms: u64,
        validator: Option<StepValidator<S>>,
    ) -> ReplayFrame<S> {
        ReplayFrame {
            cursor: 0,
            event_index: window_start_event_index,
            store_seq: store.sequence(),
            global_event_seq: 0,
            observed_ms: start_time_ms,
            store_time_ms: store.time_ms(),
            input_time_ms: None,
            origin: None,
            action_name: None,
            correlation_id: None,
            parent_event: None,
            kind: ReplayFrameKind::Initial,
            admission: None,
            effects: Vec::new(),
            facts: Vec::new(),
            projected_metrics: Vec::new(),
            view: store.state().view(),
            pending_count: store.pending().len(),
            draining_count: store.draining().len(),
            check_error: check_store(store, validator),
        }
    }

    /// Fast-forward one event without computing view projection or metrics.
    /// Fails closed immediately on overflow headroom or executability invariant failure.
    pub fn apply_event_fast(
        store: &mut Store<S>,
        env: &RecordEnvelope<S::Intent, S::Reply>,
        validator: Option<StepValidator<S>>,
    ) -> Result<(), FlightError> {
        match &env.payload {
            RecordEventPayload::Input { time_ms, input } => {
                check_headroom(store)?;
                let resolved = time_ms.resolve(store.time_ms())?;
                let _ = store.step_at(resolved, input);
            }
            RecordEventPayload::TaskRetired { id } => {
                store.retire_task_for_replay(*id);
            }
            RecordEventPayload::TasksRetired => {
                store.retire_tasks_for_replay();
            }
            RecordEventPayload::SessionEnded { .. } => {}
        }
        if let Some(path) = check_store(store, validator) {
            let at = Location::of(store);
            return Err(FlightError::Divergence(Divergence {
                mismatch: Mismatch::State(store.sequence()),
                path: format!("after.{path}"),
                schema: S::SCHEMA,
                phase: at.phase,
                seq: store.sequence(),
            }));
        }
        Ok(())
    }

    /// Execute one event completely and emit the exact [`ReplayFrame`].
    /// Fails closed IMMEDIATELY after transition if `Store::check()` or `validator` fails,
    /// BEFORE invoking `metrics()` or `view()` projections.
    pub fn apply_event_observed(
        store: &mut Store<S>,
        env: &RecordEnvelope<S::Intent, S::Reply>,
        cursor: usize,
        validator: Option<StepValidator<S>>,
    ) -> Result<ReplayFrame<S>, FlightError> {
        match &env.payload {
            RecordEventPayload::Input { time_ms, input } => {
                check_headroom(store)?;
                let resolved = time_ms.resolve(store.time_ms())?;
                let step = store.step_at(resolved, input);
                // Validate state executability BEFORE projecting metrics or view!
                if let Some(path) = check_store(store, validator) {
                    let at = Location::of(store);
                    return Err(FlightError::Divergence(Divergence {
                        mismatch: Mismatch::State(store.sequence()),
                        path: format!("after.{path}"),
                        schema: S::SCHEMA,
                        phase: at.phase,
                        seq: store.sequence(),
                    }));
                }
                let projected_metrics = if step.admission == Admission::Applied {
                    store.state().metrics(input, &step)
                } else {
                    Vec::new()
                };
                let kind = match input {
                    Input::Send(_) => ReplayFrameKind::InputSend,
                    Input::Receive { id, .. } => ReplayFrameKind::InputReceive { task_id: *id },
                };
                let view = store.state().view();
                Ok(ReplayFrame {
                    cursor,
                    event_index: env.event_index,
                    store_seq: store.sequence(),
                    global_event_seq: env.global_event_seq,
                    observed_ms: env.observed_ms,
                    store_time_ms: store.time_ms(),
                    input_time_ms: Some(resolved),
                    origin: Some(env.origin),
                    action_name: env.action_name.clone(),
                    correlation_id: env.correlation_id.clone(),
                    parent_event: env.parent_event,
                    kind,
                    admission: Some(step.admission),
                    effects: step.effects,
                    facts: step.facts,
                    projected_metrics,
                    view,
                    pending_count: store.pending().len(),
                    draining_count: store.draining().len(),
                    check_error: None,
                })
            }
            RecordEventPayload::TaskRetired { id } => {
                store.retire_task_for_replay(*id);
                if let Some(path) = check_store(store, validator) {
                    let at = Location::of(store);
                    return Err(FlightError::Divergence(Divergence {
                        mismatch: Mismatch::State(store.sequence()),
                        path: format!("after.{path}"),
                        schema: S::SCHEMA,
                        phase: at.phase,
                        seq: store.sequence(),
                    }));
                }
                let view = store.state().view();
                Ok(ReplayFrame {
                    cursor,
                    event_index: env.event_index,
                    store_seq: store.sequence(),
                    global_event_seq: env.global_event_seq,
                    observed_ms: env.observed_ms,
                    store_time_ms: store.time_ms(),
                    input_time_ms: None,
                    origin: Some(env.origin),
                    action_name: env.action_name.clone(),
                    correlation_id: env.correlation_id.clone(),
                    parent_event: env.parent_event,
                    kind: ReplayFrameKind::TaskRetired { task_id: *id },
                    admission: None,
                    effects: Vec::new(),
                    facts: Vec::new(),
                    projected_metrics: Vec::new(),
                    view,
                    pending_count: store.pending().len(),
                    draining_count: store.draining().len(),
                    check_error: None,
                })
            }
            RecordEventPayload::TasksRetired => {
                store.retire_tasks_for_replay();
                if let Some(path) = check_store(store, validator) {
                    let at = Location::of(store);
                    return Err(FlightError::Divergence(Divergence {
                        mismatch: Mismatch::State(store.sequence()),
                        path: format!("after.{path}"),
                        schema: S::SCHEMA,
                        phase: at.phase,
                        seq: store.sequence(),
                    }));
                }
                let view = store.state().view();
                Ok(ReplayFrame {
                    cursor,
                    event_index: env.event_index,
                    store_seq: store.sequence(),
                    global_event_seq: env.global_event_seq,
                    observed_ms: env.observed_ms,
                    store_time_ms: store.time_ms(),
                    input_time_ms: None,
                    origin: Some(env.origin),
                    action_name: env.action_name.clone(),
                    correlation_id: env.correlation_id.clone(),
                    parent_event: env.parent_event,
                    kind: ReplayFrameKind::TasksRetired,
                    admission: None,
                    effects: Vec::new(),
                    facts: Vec::new(),
                    projected_metrics: Vec::new(),
                    view,
                    pending_count: store.pending().len(),
                    draining_count: store.draining().len(),
                    check_error: None,
                })
            }
            RecordEventPayload::SessionEnded { reason } => {
                let view = store.state().view();
                Ok(ReplayFrame {
                    cursor,
                    event_index: env.event_index,
                    store_seq: store.sequence(),
                    global_event_seq: env.global_event_seq,
                    observed_ms: env.observed_ms,
                    store_time_ms: store.time_ms(),
                    input_time_ms: None,
                    origin: Some(env.origin),
                    action_name: env.action_name.clone(),
                    correlation_id: env.correlation_id.clone(),
                    parent_event: env.parent_event,
                    kind: ReplayFrameKind::SessionEnded { reason: *reason },
                    admission: None,
                    effects: Vec::new(),
                    facts: Vec::new(),
                    projected_metrics: Vec::new(),
                    view,
                    pending_count: store.pending().len(),
                    draining_count: store.draining().len(),
                    check_error: None,
                })
            }
        }
    }

    /// Verify a `Flight` or `Diagnostic` tape from start to end using canonical execution.
    /// Note: `QaStrict` tapes passed here will report [`Integrity::MissingWitness`] instead of
    /// `Verified`; use [`Self::verify_strict`] to check layered step witnesses.
    pub fn verify(
        tape: &WireTape,
        limits: &ReplayLimits,
        validator: Option<StepValidator<S>>,
    ) -> Result<ReplayVerification<S>, FlightError> {
        let decoded = decode_tape::<S>(tape.clone(), limits)?;
        Self::verify_decoded(&decoded, validator, None)
    }

    /// Verify a `QaStrict` tape against every layered per-step [`StepWitness`], returning
    /// exact typed [`Mismatch`] (`Admission`, `Effects`, `Facts`, `State`, `View`, `Metrics`).
    pub fn verify_strict(
        tape: &WireTape,
        limits: &ReplayLimits,
        validator: Option<StepValidator<S>>,
    ) -> Result<ReplayVerification<S>, FlightError>
    where
        S: StrictReplayable,
    {
        let decoded = decode_tape::<S>(tape.clone(), limits)?;
        Self::verify_decoded(&decoded, validator, Some(verify_step_witness::<S>))
    }

    fn verify_decoded(
        decoded: &DecodedTape<S>,
        validator: Option<StepValidator<S>>,
        strict_checker: Option<WitnessCheckFn<S>>,
    ) -> Result<ReplayVerification<S>, FlightError> {
        let mut store = decode_and_validate_checkpoint::<S>(
            &decoded.checkpoint_raw,
            decoded.input_event_count,
            validator,
        )?;
        let mut markers = Vec::with_capacity(decoded.events.len());
        let is_strict = decoded.tape.header.profile == RecordingProfile::QaStrict.wire_code();
        // A QaStrict tape can NEVER receive Integrity::Verified without a strict checker!
        let mut integrity = if is_strict && strict_checker.is_none() {
            Integrity::MissingWitness
        } else {
            Integrity::Verified
        };
        let mut saw_ended: Option<EndReason> = None;

        for (idx, env) in decoded.events.iter().enumerate() {
            let cursor = idx + 1;
            // Fail closed immediately on any executability / state invariant failure!
            let frame = Self::apply_event_observed(&mut store, env, cursor, validator)?;

            if let ReplayFrameKind::SessionEnded { reason } = frame.kind {
                saw_ended = Some(reason);
            }

            if integrity == Integrity::Verified {
                let at = Location::of(&store);
                if env.store_seq != store.sequence() {
                    integrity = Integrity::Mismatch(Divergence {
                        mismatch: Mismatch::Sequence(store.sequence()),
                        path: "envelope.store_seq".into(),
                        schema: S::SCHEMA,
                        phase: at.phase,
                        seq: store.sequence(),
                    });
                }
            }

            if integrity == Integrity::Verified {
                if let Some(expected_digest) = decoded.periodic_digests.get(&env.event_index) {
                    let actual_hash = hash_store_canonical(&store)?;
                    if actual_hash != expected_digest.state_hash {
                        let at = Location::of(&store);
                        integrity = Integrity::Mismatch(Divergence {
                            mismatch: Mismatch::Digest(store.sequence()),
                            path: "diagnostic.state_hash".into(),
                            schema: S::SCHEMA,
                            phase: at.phase,
                            seq: store.sequence(),
                        });
                    }
                }
            }

            if integrity == Integrity::Verified
                && is_strict
                && matches!(env.payload, RecordEventPayload::Input { .. })
            {
                if let (Some(check_fn), Some(witness)) =
                    (strict_checker, decoded.witnesses.get(&env.event_index))
                {
                    if let Err(div) = check_fn(&store, &frame, witness) {
                        integrity = Integrity::Mismatch(div);
                    }
                } else {
                    integrity = Integrity::MissingWitness;
                }
            }

            markers.push(TimelineMarker {
                cursor,
                event_index: frame.event_index,
                store_seq: frame.store_seq,
                global_event_seq: frame.global_event_seq,
                observed_ms: frame.observed_ms,
                origin: env.origin,
                action_name: env.action_name.clone(),
                kind: frame.kind,
                admission: frame.admission,
                has_effects: !frame.effects.is_empty(),
                has_facts: !frame.facts.is_empty(),
                check_failed: frame.check_error.is_some(),
            });
        }

        if integrity == Integrity::Verified {
            if decoded.tape.header.continuity == Continuity::Truncated {
                integrity = Integrity::MissingWitness;
            } else if let Some(expected_end_hash) = decoded.tape.header.end_state_hash {
                let actual_end_hash = hash_store_canonical(&store)?;
                if actual_end_hash != expected_end_hash {
                    let at = Location::of(&store);
                    integrity = Integrity::Mismatch(Divergence {
                        mismatch: Mismatch::Digest(store.sequence()),
                        path: "end_state_hash".into(),
                        schema: S::SCHEMA,
                        phase: at.phase,
                        seq: store.sequence(),
                    });
                }
            } else {
                integrity = Integrity::MissingWitness;
            }
        }

        let completion = if let Some(reason) = saw_ended {
            Completion::Ended(reason)
        } else if decoded.tape.header.continuity == Continuity::Truncated {
            Completion::Interrupted
        } else if !store.pending().is_empty() {
            Completion::Active
        } else if !store.draining().is_empty() {
            Completion::Draining
        } else {
            Completion::Idle
        };

        let summary = ReplaySummary {
            schema: decoded.tape.header.schema.clone(),
            meta: decoded.tape.header.meta.clone(),
            profile: decoded.tape.header.profile,
            session_instance_id: decoded.tape.header.session_instance_id,
            total_events: decoded.events.len(),
            window_start_event_index: decoded.tape.header.window_start_event_index,
            first_event_index: decoded.tape.header.first_event_index,
            last_event_index: decoded.tape.header.last_event_index,
            evicted_prefix_events: decoded.tape.header.evicted_prefix_events,
            integrity,
            continuity: decoded.tape.header.continuity,
            completion,
        };

        Ok(ReplayVerification {
            summary,
            markers,
            final_store: store,
        })
    }
}

type WitnessCheckFn<S> = fn(&Store<S>, &ReplayFrame<S>, &StepWitness) -> Result<(), Divergence>;

fn verify_step_witness<S: StrictReplayable>(
    store: &Store<S>,
    frame: &ReplayFrame<S>,
    witness: &StepWitness,
) -> Result<(), Divergence> {
    let at = Location::of(store);
    let seq = store.sequence();
    let fail = |mismatch: Mismatch, path: &str| Divergence {
        mismatch,
        path: path.to_owned(),
        schema: S::SCHEMA,
        phase: at.phase,
        seq,
    };

    if frame.store_seq != witness.store_seq {
        return Err(fail(Mismatch::Sequence(seq), "witness.store_seq"));
    }
    if frame.admission != Some(witness.admission) {
        return Err(fail(Mismatch::Admission(seq), "witness.admission"));
    }
    let effects_hash = hash_cbor(&frame.effects, "witness.effects")
        .map_err(|_| fail(Mismatch::Encoding, "effects"))?;
    if effects_hash != witness.effects_hash {
        return Err(fail(Mismatch::Effects(seq), "witness.effects"));
    }
    let facts_hash =
        hash_cbor(&frame.facts, "witness.facts").map_err(|_| fail(Mismatch::Encoding, "facts"))?;
    if facts_hash != witness.facts_hash {
        return Err(fail(Mismatch::Facts(seq), "witness.facts"));
    }
    let state_hash =
        hash_cbor(store.state(), "witness.state").map_err(|_| fail(Mismatch::Encoding, "state"))?;
    if state_hash != witness.state_hash {
        return Err(fail(Mismatch::State(seq), "witness.state"));
    }
    let tasks_hash = hash_store_tasks(store).map_err(|_| fail(Mismatch::Encoding, "tasks"))?;
    if tasks_hash != witness.tasks_hash {
        return Err(fail(Mismatch::State(seq), "witness.tasks"));
    }
    let view_hash =
        hash_cbor(&frame.view, "witness.view").map_err(|_| fail(Mismatch::Encoding, "view"))?;
    if view_hash != witness.view_hash {
        return Err(fail(Mismatch::View(seq), "witness.view"));
    }
    let metrics_hash = hash_cbor(&frame.projected_metrics, "witness.metrics")
        .map_err(|_| fail(Mismatch::Encoding, "metrics"))?;
    if metrics_hash != witness.metrics_hash {
        return Err(fail(Mismatch::Metrics(seq), "witness.metrics"));
    }
    Ok(())
}

struct CachedCheckpoint<S: Feature> {
    store: Store<S>,
    est_bytes: usize,
}

enum CacheBackend<S: Feature> {
    EncodedOnly,
    Cloneable {
        clone_fn: fn(&Store<S>) -> Store<S>,
        checkpoints: BTreeMap<usize, CachedCheckpoint<S>>,
        lru_order: VecDeque<usize>,
        cached_bytes: usize,
    },
}

/// Interactive time-travel player wrapping [`ReplaySession`] with cursor management,
/// optional byte-budgeted sparse checkpoint caching, and strict `k < target` frame fidelity.
pub struct ReplayPlayer<S: FlightReplayable> {
    decoded: DecodedTape<S>,
    limits: ReplayLimits,
    validator: Option<StepValidator<S>>,
    summary: ReplaySummary,
    markers: Vec<TimelineMarker>,
    cursor: usize,
    current_store: Store<S>,
    current_frame: ReplayFrame<S>,
    cache: CacheBackend<S>,
}

impl<S: FlightReplayable> ReplayPlayer<S> {
    /// Reference implementation requiring NO `S: Clone` bound.
    pub fn from_encoded(bytes: &[u8], limits: ReplayLimits) -> Result<Self, FlightError> {
        Self::from_encoded_with_validator(bytes, limits, None)
    }

    pub fn from_encoded_with_validator(
        bytes: &[u8],
        limits: ReplayLimits,
        validator: Option<StepValidator<S>>,
    ) -> Result<Self, FlightError> {
        let tape = WireTape::from_bytes(bytes, &limits)?;
        let decoded = decode_tape::<S>(tape, &limits)?;
        let verification = ReplaySession::<S>::verify_decoded(&decoded, validator, None)?;
        let initial_store = decode_and_validate_checkpoint::<S>(
            &decoded.checkpoint_raw,
            decoded.input_event_count,
            validator,
        )?;
        let initial_frame = ReplaySession::<S>::initial_frame(
            &initial_store,
            decoded.tape.header.window_start_event_index,
            decoded.tape.header.start_time_ms,
            validator,
        );
        Ok(Self {
            decoded,
            limits,
            validator,
            summary: verification.summary,
            markers: verification.markers,
            cursor: 0,
            current_store: initial_store,
            current_frame: initial_frame,
            cache: CacheBackend::EncodedOnly,
        })
    }

    /// High-speed scrubber for `S: Clone, S::ExpectedReply: Clone` using a byte-budgeted
    /// sparse checkpoint cache. Enforces the strict **`k < target`** cache lookup rule so
    /// exact checkpoint hits NEVER lose `ReplayFrame` observations (`Effects`/`Facts`/`Metrics`).
    pub fn from_cloneable(bytes: &[u8], limits: ReplayLimits) -> Result<Self, FlightError>
    where
        S: Clone,
        S::ExpectedReply: Clone,
    {
        Self::from_cloneable_with_validator(bytes, limits, None)
    }

    pub fn from_cloneable_with_validator(
        bytes: &[u8],
        limits: ReplayLimits,
        validator: Option<StepValidator<S>>,
    ) -> Result<Self, FlightError>
    where
        S: Clone,
        S::ExpectedReply: Clone,
    {
        Self::build_cloneable(bytes, limits, validator, None)
    }

    /// Strict verification variant for `QaStrict` tapes (non-`Clone` compatible).
    pub fn from_strict(
        bytes: &[u8],
        limits: ReplayLimits,
        validator: Option<StepValidator<S>>,
    ) -> Result<Self, FlightError>
    where
        S: StrictReplayable,
    {
        let tape = WireTape::from_bytes(bytes, &limits)?;
        let decoded = decode_tape::<S>(tape, &limits)?;
        let verification = ReplaySession::<S>::verify_decoded(
            &decoded,
            validator,
            Some(verify_step_witness::<S>),
        )?;
        let initial_store = decode_and_validate_checkpoint::<S>(
            &decoded.checkpoint_raw,
            decoded.input_event_count,
            validator,
        )?;
        let initial_frame = ReplaySession::<S>::initial_frame(
            &initial_store,
            decoded.tape.header.window_start_event_index,
            decoded.tape.header.start_time_ms,
            validator,
        );
        Ok(Self {
            decoded,
            limits,
            validator,
            summary: verification.summary,
            markers: verification.markers,
            cursor: 0,
            current_store: initial_store,
            current_frame: initial_frame,
            cache: CacheBackend::EncodedOnly,
        })
    }

    /// Strict verification variant with cloneable sparse checkpoint cache.
    pub fn from_strict_cloneable(
        bytes: &[u8],
        limits: ReplayLimits,
        validator: Option<StepValidator<S>>,
    ) -> Result<Self, FlightError>
    where
        S: StrictReplayable + Clone,
        S::ExpectedReply: Clone,
    {
        Self::build_cloneable(bytes, limits, validator, Some(verify_step_witness::<S>))
    }

    fn build_cloneable(
        bytes: &[u8],
        limits: ReplayLimits,
        validator: Option<StepValidator<S>>,
        strict_checker: Option<WitnessCheckFn<S>>,
    ) -> Result<Self, FlightError>
    where
        S: Clone,
        S::ExpectedReply: Clone,
    {
        let tape = WireTape::from_bytes(bytes, &limits)?;
        let decoded = decode_tape::<S>(tape, &limits)?;
        let verification = ReplaySession::<S>::verify_decoded(&decoded, validator, strict_checker)?;
        let initial_store = decode_and_validate_checkpoint::<S>(
            &decoded.checkpoint_raw,
            decoded.input_event_count,
            validator,
        )?;
        let initial_frame = ReplaySession::<S>::initial_frame(
            &initial_store,
            decoded.tape.header.window_start_event_index,
            decoded.tape.header.start_time_ms,
            validator,
        );

        let est_initial = decoded.checkpoint_raw.len().max(64);
        let mut checkpoints = BTreeMap::new();
        checkpoints.insert(
            0,
            CachedCheckpoint {
                store: initial_store.clone(),
                est_bytes: est_initial,
            },
        );
        let mut cached_bytes = est_initial;
        let mut lru_order = VecDeque::new();

        let stride = limits.checkpoint_stride.max(1);
        if limits.max_cached_checkpoints > 1 && decoded.events.len() > stride {
            let mut walk = initial_store.clone();
            for (idx, env) in decoded.events.iter().enumerate() {
                ReplaySession::<S>::apply_event_fast(&mut walk, env, validator)?;
                let pos = idx + 1;
                if pos % stride == 0 && pos < decoded.events.len() {
                    let est_bytes = super::encode_cbor(&walk, "cache.est")
                        .map(|b| b.len())
                        .unwrap_or(est_initial)
                        .max(64);
                    if checkpoints.len() < limits.max_cached_checkpoints
                        && cached_bytes.saturating_add(est_bytes) <= limits.max_checkpoint_bytes
                    {
                        checkpoints.insert(
                            pos,
                            CachedCheckpoint {
                                store: walk.clone(),
                                est_bytes,
                            },
                        );
                        lru_order.push_back(pos);
                        cached_bytes = cached_bytes.saturating_add(est_bytes);
                    }
                }
            }
        }

        Ok(Self {
            decoded,
            limits,
            validator,
            summary: verification.summary,
            markers: verification.markers,
            cursor: 0,
            current_store: initial_store,
            current_frame: initial_frame,
            cache: CacheBackend::Cloneable {
                clone_fn: Store::<S>::clone,
                checkpoints,
                lru_order,
                cached_bytes,
            },
        })
    }

    pub fn summary(&self) -> &ReplaySummary {
        &self.summary
    }

    pub fn timeline_markers(&self) -> &[TimelineMarker] {
        &self.markers
    }

    pub fn cursor(&self) -> usize {
        self.cursor
    }

    pub fn len(&self) -> usize {
        self.decoded.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.decoded.events.is_empty()
    }

    pub fn cached_checkpoints(&self) -> usize {
        match &self.cache {
            CacheBackend::EncodedOnly => 0,
            CacheBackend::Cloneable { checkpoints, .. } => checkpoints.len(),
        }
    }

    pub fn current_frame(&self) -> &ReplayFrame<S> {
        &self.current_frame
    }

    pub fn current_store(&self) -> &Store<S> {
        &self.current_store
    }

    pub fn events(&self) -> &[RecordEnvelope<S::Intent, S::Reply>] {
        &self.decoded.events
    }

    /// Seek deterministically to `target` in `0..=len()`.
    pub fn seek(&mut self, target: usize) -> Result<&ReplayFrame<S>, FlightError> {
        let max = self.decoded.events.len();
        if target > max {
            return Err(FlightError::CursorOutOfBounds {
                cursor: target,
                max,
            });
        }
        if target == self.cursor {
            return Ok(&self.current_frame);
        }

        if target == 0 {
            let store = match &self.cache {
                CacheBackend::EncodedOnly => decode_and_validate_checkpoint::<S>(
                    &self.decoded.checkpoint_raw,
                    self.decoded.input_event_count,
                    self.validator,
                )?,
                CacheBackend::Cloneable {
                    clone_fn,
                    checkpoints,
                    ..
                } => clone_fn(&checkpoints[&0].store),
            };
            let frame = ReplaySession::<S>::initial_frame(
                &store,
                self.decoded.tape.header.window_start_event_index,
                self.decoded.tape.header.start_time_ms,
                self.validator,
            );
            self.current_store = store;
            self.current_frame = frame;
            self.cursor = 0;
            return Ok(&self.current_frame);
        }

        let best_cached_k = match &self.cache {
            CacheBackend::EncodedOnly => None,
            CacheBackend::Cloneable { checkpoints, .. } => {
                checkpoints.range(..target).next_back().map(|(k, _)| *k)
            }
        };

        let (mut store, start_k) = if target > self.cursor
            && best_cached_k.is_none_or(|k| k <= self.cursor)
        {
            let start_k = self.cursor;
            for env in &self.decoded.events[start_k..target - 1] {
                ReplaySession::<S>::apply_event_fast(&mut self.current_store, env, self.validator)?;
            }
            let frame = ReplaySession::<S>::apply_event_observed(
                &mut self.current_store,
                &self.decoded.events[target - 1],
                target,
                self.validator,
            )?;
            self.cursor = target;
            self.current_frame = frame;
            return Ok(&self.current_frame);
        } else {
            match &mut self.cache {
                CacheBackend::EncodedOnly => (
                    decode_and_validate_checkpoint::<S>(
                        &self.decoded.checkpoint_raw,
                        self.decoded.input_event_count,
                        self.validator,
                    )?,
                    0usize,
                ),
                CacheBackend::Cloneable {
                    clone_fn,
                    checkpoints,
                    ..
                } => {
                    let k = best_cached_k.unwrap_or(0);
                    (clone_fn(&checkpoints[&k].store), k)
                }
            }
        };

        for env in &self.decoded.events[start_k..target - 1] {
            ReplaySession::<S>::apply_event_fast(&mut store, env, self.validator)?;
        }
        let frame = ReplaySession::<S>::apply_event_observed(
            &mut store,
            &self.decoded.events[target - 1],
            target,
            self.validator,
        )?;

        let stride = self.limits.checkpoint_stride.max(1);
        if target % stride == 0 && target < max {
            if let CacheBackend::Cloneable {
                clone_fn,
                checkpoints,
                lru_order,
                cached_bytes,
            } = &mut self.cache
            {
                if !checkpoints.contains_key(&target) && self.limits.max_cached_checkpoints > 1 {
                    let est_bytes = super::encode_cbor(&store, "cache.est")
                        .map(|b| b.len())
                        .unwrap_or(64)
                        .max(64);
                    if est_bytes <= self.limits.max_checkpoint_bytes {
                        while (checkpoints.len() >= self.limits.max_cached_checkpoints
                            || cached_bytes.saturating_add(est_bytes)
                                > self.limits.max_checkpoint_bytes)
                            && !lru_order.is_empty()
                        {
                            if let Some(evict_k) = lru_order.pop_front() {
                                if let Some(old) = checkpoints.remove(&evict_k) {
                                    *cached_bytes = cached_bytes.saturating_sub(old.est_bytes);
                                }
                            }
                        }
                        if checkpoints.len() < self.limits.max_cached_checkpoints
                            && cached_bytes.saturating_add(est_bytes)
                                <= self.limits.max_checkpoint_bytes
                        {
                            checkpoints.insert(
                                target,
                                CachedCheckpoint {
                                    store: clone_fn(&store),
                                    est_bytes,
                                },
                            );
                            lru_order.push_back(target);
                            *cached_bytes = cached_bytes.saturating_add(est_bytes);
                        }
                    }
                }
            }
        }

        self.current_store = store;
        self.current_frame = frame;
        self.cursor = target;
        Ok(&self.current_frame)
    }

    pub fn step_forward(&mut self) -> Result<&ReplayFrame<S>, FlightError> {
        let next = self.cursor.saturating_add(1).min(self.decoded.events.len());
        self.seek(next)
    }

    pub fn step_backward(&mut self) -> Result<&ReplayFrame<S>, FlightError> {
        let prev = self.cursor.saturating_sub(1);
        self.seek(prev)
    }

    pub fn inspect_store(&mut self, target: usize) -> Result<&Store<S>, FlightError> {
        let _ = self.seek(target)?;
        Ok(&self.current_store)
    }

    pub fn into_final_state(mut self) -> Result<S, FlightError> {
        let end = self.len();
        let _ = self.seek(end)?;
        Ok(self.current_store.into_state())
    }
}
