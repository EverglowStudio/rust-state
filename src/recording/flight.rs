//! Bounded runtime flight recorder (`FlightLog<S>`), metadata-only recorder
//! (`MetadataFlightLog`), two-phase lock-free export (`FrozenExport`) with
//! authorization-generation revocation, embedded `RecordedHub<S>`, and `run_operation_recorded`.

use super::{
    ChunkDirectoryEntry, Completion, Continuity, DispatchMeta, EndReason, FlightConfig,
    FlightError, FlightRecordable, MetadataEvent, OpaqueCorrelation, Origin, PeriodicDigest,
    RecordEnvelope, RecordEventPayload, RecordingPolicy, RecordingProfile, RecordingStats,
    StepWitness, StrictRecordable, TapeMeta, TimeDeltaOrAbs, WireHeader, WireTape,
    compress_raw_deflate, encode_cbor, encode_cbor_bounded, hash_cbor, hash_store_canonical,
    hash_store_tasks, sha256,
};
use crate::{
    Admission, DispatchBatch, Effect, Feature, Hub, Input, Operation, OperationError, Serial, Step,
    Store, TaskId, replay::verify_checkpoint,
};
use std::{
    collections::{BTreeMap, VecDeque},
    marker::PhantomData,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Clone)]
struct CompressedBlock {
    compressed: Arc<[u8]>,
    uncompressed_len: u32,
}

impl CompressedBlock {
    fn from_raw(raw: &[u8], level: u8) -> Result<Self, FlightError> {
        let uncompressed_len = u32::try_from(raw.len())
            .map_err(|_| FlightError::BudgetExceeded("block_uncompressed"))?;
        let compressed: Arc<[u8]> = Arc::from(compress_raw_deflate(raw, level));
        Ok(Self {
            compressed,
            uncompressed_len,
        })
    }

    fn from_store<S: FlightRecordable>(store: &Store<S>, level: u8) -> Result<Self, FlightError> {
        let raw = encode_cbor(store, "store.checkpoint")?;
        Self::from_raw(&raw, level)
    }

    fn compressed_len(&self) -> Result<u32, FlightError> {
        u32::try_from(self.compressed.len())
            .map_err(|_| FlightError::BudgetExceeded("block_compressed"))
    }
}

struct SealedChunk {
    first_event_index: u64,
    last_event_index: u64,
    event_count: u64,
    block: CompressedBlock,
    /// Store checkpoint right AFTER `last_event_index` (kept in RAM only for rolling eviction).
    end_checkpoint: CompressedBlock,
}

impl SealedChunk {
    fn resident_bytes(&self) -> usize {
        self.block.compressed.len() + self.end_checkpoint.compressed.len()
    }
}

struct AnchorEntry {
    event_index: u64,
    store_time_ms: u64,
    checkpoint: CompressedBlock,
}

type WitnessFn<S> = fn(
    u64,
    &Store<S>,
    &Input<<S as Feature>::Intent, <S as Feature>::Reply>,
    &Step<<S as Feature>::Work, <S as Feature>::Fact>,
    &<S as Feature>::View,
) -> Result<StepWitness, FlightError>;

/// Compute layered per-step witnesses purely from the committed transition.
/// Projects metrics independently of analytics consent so observers never receive
/// unconsented metrics and default `RecordedHub` matches replay 100%.
fn compute_step_witness<S: StrictRecordable>(
    event_index: u64,
    store: &Store<S>,
    input: &Input<S::Intent, S::Reply>,
    step: &Step<S::Work, S::Fact>,
    view: &S::View,
) -> Result<StepWitness, FlightError> {
    let projected_metrics: Vec<S::Metric> = if step.admission == Admission::Applied {
        store.state().metrics(input, step)
    } else {
        Vec::new()
    };
    Ok(StepWitness {
        event_index,
        store_seq: step.seq,
        admission: step.admission,
        effects_hash: hash_cbor(&step.effects, "witness.effects")?,
        facts_hash: hash_cbor(&step.facts, "witness.facts")?,
        state_hash: hash_cbor(store.state(), "witness.state")?,
        tasks_hash: hash_store_tasks(store)?,
        view_hash: hash_cbor(view, "witness.view")?,
        metrics_hash: hash_cbor(&projected_metrics, "witness.metrics")?,
    })
}

/// Owned, lock-free snapshot returned by Phase A (`FlightLog::freeze`).
/// Bound to a shared authorization generation so revoking or resetting the recorder
/// immediately invalidates any in-flight handle before delivery.
pub struct FrozenExport {
    auth_generation: Arc<AtomicU64>,
    captured_generation: u64,
    schema: String,
    meta: TapeMeta,
    profile: u8,
    session_instance_id: u64,
    window_start_event_index: u64,
    first_event_index: u64,
    last_event_index: u64,
    event_count: u64,
    evicted_prefix_events: u64,
    continuity: Continuity,
    completion: Completion,
    start_time_ms: u64,
    compression_level: u8,
    checkpoint: CompressedBlock,
    sealed_chunks: Vec<(ChunkDirectoryEntry, Arc<[u8]>)>,
    tail_raw: Vec<u8>,
    tail_first_event_index: u64,
    tail_last_event_index: u64,
    tail_event_count: u64,
    witnesses: Vec<StepWitness>,
    periodic_digests: Vec<PeriodicDigest>,
    end_store_raw: Option<Vec<u8>>,
}

impl FrozenExport {
    /// Verify that the originating `FlightLog` has not been revoked or cleared since freeze.
    pub fn check_authorized(&self) -> Result<(), FlightError> {
        if self.auth_generation.load(Ordering::Acquire) != self.captured_generation {
            return Err(FlightError::Revoked);
        }
        Ok(())
    }

    /// Phase B: re-verify authorization generation, compress only the unsealed active tail
    /// (if any), compute terminal hash, and assemble the immutable [`WireTape`].
    pub fn into_wire_tape(self) -> Result<WireTape, FlightError> {
        self.check_authorized()?;

        let mut directory = Vec::with_capacity(self.sealed_chunks.len() + 1);
        let mut chunks_compressed = Vec::with_capacity(self.sealed_chunks.len() + 1);
        let mut total_uncompressed: u64 = u64::from(self.checkpoint.uncompressed_len);

        for (entry, bytes) in self.sealed_chunks {
            total_uncompressed = total_uncompressed
                .checked_add(u64::from(entry.uncompressed_len))
                .ok_or(FlightError::IntegerOverflow("total_uncompressed"))?;
            directory.push(entry);
            chunks_compressed.push(bytes);
        }

        if self.tail_event_count > 0 {
            let tail_block = CompressedBlock::from_raw(&self.tail_raw, self.compression_level)?;
            let entry = ChunkDirectoryEntry {
                first_event_index: self.tail_first_event_index,
                last_event_index: self.tail_last_event_index,
                event_count: self.tail_event_count,
                compressed_len: tail_block.compressed_len()?,
                uncompressed_len: tail_block.uncompressed_len,
            };
            total_uncompressed = total_uncompressed
                .checked_add(u64::from(entry.uncompressed_len))
                .ok_or(FlightError::IntegerOverflow("total_uncompressed"))?;
            directory.push(entry);
            chunks_compressed.push(tail_block.compressed);
        }

        let (witnesses_block, witnesses_uncompressed) = if self.witnesses.is_empty() {
            (Arc::from([] as [u8; 0]), 0u32)
        } else {
            let raw = encode_cbor(&self.witnesses, "export.witnesses")?;
            let block = CompressedBlock::from_raw(&raw, self.compression_level)?;
            (block.compressed, block.uncompressed_len)
        };
        total_uncompressed = total_uncompressed
            .checked_add(u64::from(witnesses_uncompressed))
            .ok_or(FlightError::IntegerOverflow("total_uncompressed"))?;

        let (digests_block, digests_uncompressed) = if self.periodic_digests.is_empty() {
            (Arc::from([] as [u8; 0]), 0u32)
        } else {
            let raw = encode_cbor(&self.periodic_digests, "export.periodic_digests")?;
            let block = CompressedBlock::from_raw(&raw, self.compression_level)?;
            (block.compressed, block.uncompressed_len)
        };
        total_uncompressed = total_uncompressed
            .checked_add(u64::from(digests_uncompressed))
            .ok_or(FlightError::IntegerOverflow("total_uncompressed"))?;

        let end_state_hash = if self.continuity == Continuity::Truncated {
            None
        } else {
            self.end_store_raw.as_deref().map(sha256)
        };

        // Re-check authorization right before returning the assembled tape.
        if self.auth_generation.load(Ordering::Acquire) != self.captured_generation {
            return Err(FlightError::Revoked);
        }

        let header = WireHeader {
            schema: self.schema,
            meta: self.meta,
            profile: self.profile,
            session_instance_id: self.session_instance_id,
            window_start_event_index: self.window_start_event_index,
            first_event_index: self.first_event_index,
            last_event_index: self.last_event_index,
            event_count: self.event_count,
            evicted_prefix_events: self.evicted_prefix_events,
            continuity: self.continuity,
            completion: self.completion,
            start_time_ms: self.start_time_ms,
            total_uncompressed_bytes: total_uncompressed,
            checkpoint_compressed_len: self.checkpoint.compressed_len()?,
            checkpoint_uncompressed_len: self.checkpoint.uncompressed_len,
            chunk_directory: directory,
            witnesses_compressed_len: u32::try_from(witnesses_block.len())
                .map_err(|_| FlightError::BudgetExceeded("witnesses_compressed"))?,
            witnesses_uncompressed_len: witnesses_uncompressed,
            periodic_digests_compressed_len: u32::try_from(digests_block.len())
                .map_err(|_| FlightError::BudgetExceeded("digests_compressed"))?,
            periodic_digests_uncompressed_len: digests_uncompressed,
            end_state_hash,
        };

        Ok(WireTape {
            header,
            checkpoint_compressed: self.checkpoint.compressed,
            chunks_compressed,
            witnesses_compressed: witnesses_block,
            periodic_digests_compressed: digests_block,
        })
    }

    pub fn into_bytes(self) -> Result<Vec<u8>, FlightError> {
        self.into_wire_tape()?.to_bytes()
    }
}

/// Bounded single-continuous-window flight recorder for a single session.
pub struct FlightLog<S: Feature> {
    profile: RecordingProfile,
    config: FlightConfig,
    session_instance_id: u64,
    auth_generation: Arc<AtomicU64>,
    revoked: bool,
    start_checkpoint: CompressedBlock,
    start_time_ms: u64,
    window_start_event_index: u64,
    last_event_index: u64,
    evicted_prefix_events: u64,
    continuity: Continuity,
    ended_reason: Option<EndReason>,
    chunks: VecDeque<SealedChunk>,
    active_raw: Vec<u8>,
    active_first_event_index: u64,
    active_last_event_index: u64,
    active_event_count: u64,
    witness_fn: Option<WitnessFn<S>>,
    witnesses: Vec<StepWitness>,
    periodic_digests: Vec<PeriodicDigest>,
    anchors: BTreeMap<u64, AnchorEntry>,
    next_anchor_id: u64,
    local_global_seq: u64,
    dropped_frames: u64,
    resident_bytes: usize,
    retained_uncompressed_bytes: usize,
    marker: PhantomData<fn() -> S>,
}

impl<S: FlightRecordable> FlightLog<S> {
    /// Create a [`RecordingProfile::Flight`] recorder anchored at `store`.
    pub fn new_flight(
        store: &Store<S>,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError> {
        Self::new_inner(
            store,
            RecordingProfile::Flight,
            config,
            session_instance_id,
            None,
        )
    }

    /// Create a [`RecordingProfile::Diagnostic`] recorder with periodic state digests.
    pub fn new_diagnostic(
        store: &Store<S>,
        digest_every: NonZeroUsize,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError> {
        Self::new_inner(
            store,
            RecordingProfile::Diagnostic { digest_every },
            config,
            session_instance_id,
            None,
        )
    }

    /// Create a [`RecordingProfile::QaStrict`] recorder with per-step layered witnesses.
    pub fn new_strict(
        store: &Store<S>,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError>
    where
        S: StrictRecordable,
    {
        Self::new_inner(
            store,
            RecordingProfile::QaStrict,
            config,
            session_instance_id,
            Some(compute_step_witness::<S>),
        )
    }

    /// Convenience dispatcher for `Flight` / `Diagnostic`. Use [`Self::new_strict`] for `QaStrict`.
    pub fn new(
        store: &Store<S>,
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError> {
        if matches!(profile, RecordingProfile::QaStrict) {
            return Err(FlightError::PolicyRejected(
                "use FlightLog::new_strict for QaStrict profile",
            ));
        }
        Self::new_inner(store, profile, config, session_instance_id, None)
    }

    fn new_inner(
        store: &Store<S>,
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
        witness_fn: Option<WitnessFn<S>>,
    ) -> Result<Self, FlightError> {
        verify_checkpoint(store).map_err(|d| FlightError::CheckpointInvalid(d.path))?;
        let start_checkpoint = CompressedBlock::from_store(store, config.compression_level)?;
        let initial_bytes = start_checkpoint.compressed.len();
        let initial_uncompressed = start_checkpoint.uncompressed_len as usize;
        if initial_bytes > config.max_session_bytes
            || initial_uncompressed > config.max_retained_uncompressed_bytes
        {
            return Err(FlightError::BudgetExceeded("start_checkpoint"));
        }
        Ok(Self {
            profile,
            config,
            session_instance_id,
            auth_generation: Arc::new(AtomicU64::new(1)),
            revoked: false,
            start_checkpoint,
            start_time_ms: store.time_ms(),
            window_start_event_index: 0,
            last_event_index: 0,
            evicted_prefix_events: 0,
            continuity: Continuity::Complete,
            ended_reason: None,
            chunks: VecDeque::new(),
            active_raw: Vec::new(),
            active_first_event_index: 0,
            active_last_event_index: 0,
            active_event_count: 0,
            witness_fn,
            witnesses: Vec::new(),
            periodic_digests: Vec::new(),
            anchors: BTreeMap::new(),
            next_anchor_id: 0,
            local_global_seq: 0,
            dropped_frames: 0,
            resident_bytes: initial_bytes,
            retained_uncompressed_bytes: initial_uncompressed,
            marker: PhantomData,
        })
    }

    pub fn profile(&self) -> RecordingProfile {
        self.profile
    }

    pub fn session_instance_id(&self) -> u64 {
        self.session_instance_id
    }

    pub fn is_revoked(&self) -> bool {
        self.revoked
    }

    pub fn last_event_index(&self) -> u64 {
        self.last_event_index
    }

    pub fn stats(&self) -> RecordingStats {
        let retained_events = self
            .last_event_index
            .saturating_sub(self.window_start_event_index);
        RecordingStats {
            session_instance_id: self.session_instance_id,
            policy: if self.revoked {
                RecordingPolicy::Disabled
            } else {
                RecordingPolicy::Replayable
            },
            total_events: self.last_event_index,
            retained_events,
            evicted_prefix_events: self.evicted_prefix_events,
            sealed_chunks: self.chunks.len(),
            active_page_bytes: self.active_raw.len(),
            resident_bytes: self.resident_bytes,
            dropped_frames: self.dropped_frames,
            anchors: self.anchors.len(),
            continuity: self.continuity.into(),
        }
    }

    fn next_global_seq(&mut self) -> u64 {
        if let Some(counter) = &self.config.global_sequence {
            counter.fetch_add(1, Ordering::Relaxed).saturating_add(1)
        } else {
            self.local_global_seq = self.local_global_seq.saturating_add(1);
            self.local_global_seq
        }
    }

    fn recompute_accounting(&mut self) {
        let chunks_bytes: usize = self.chunks.iter().map(SealedChunk::resident_bytes).sum();
        let anchors_bytes: usize = self
            .anchors
            .values()
            .map(|a| a.checkpoint.compressed.len())
            .sum();
        let witnesses_bytes = self.witnesses.len() * std::mem::size_of::<StepWitness>();
        let digests_bytes = self.periodic_digests.len() * std::mem::size_of::<PeriodicDigest>();
        self.resident_bytes = self.start_checkpoint.compressed.len()
            + chunks_bytes
            + self.active_raw.capacity()
            + anchors_bytes
            + witnesses_bytes
            + digests_bytes;

        let chunks_uncompressed: usize = self
            .chunks
            .iter()
            .map(|c| c.block.uncompressed_len as usize)
            .sum();
        self.retained_uncompressed_bytes = (self.start_checkpoint.uncompressed_len as usize)
            .saturating_add(chunks_uncompressed)
            .saturating_add(self.active_raw.len())
            .saturating_add(witnesses_bytes)
            .saturating_add(digests_bytes);
    }

    fn retained_events(&self) -> u64 {
        self.last_event_index
            .saturating_sub(self.window_start_event_index)
    }

    fn over_limits(&self) -> bool {
        self.resident_bytes > self.config.max_session_bytes
            || self.retained_uncompressed_bytes > self.config.max_retained_uncompressed_bytes
            || self.retained_events() > self.config.max_retained_events as u64
    }

    fn seal_active_page(&mut self, store: &Store<S>) -> Result<(), FlightError> {
        if self.active_event_count == 0 {
            return Ok(());
        }
        let block = CompressedBlock::from_raw(&self.active_raw, self.config.compression_level)?;
        let end_checkpoint = CompressedBlock::from_store(store, self.config.compression_level)?;
        self.chunks.push_back(SealedChunk {
            first_event_index: self.active_first_event_index,
            last_event_index: self.active_last_event_index,
            event_count: self.active_event_count,
            block,
            end_checkpoint,
        });
        self.active_raw.clear();
        self.active_raw.shrink_to(self.config.page_bytes);
        self.active_first_event_index = 0;
        self.active_last_event_index = 0;
        self.active_event_count = 0;
        self.recompute_accounting();
        self.enforce_budget();
        Ok(())
    }

    fn enforce_budget(&mut self) {
        while self.over_limits() && !self.chunks.is_empty() {
            let Some(oldest) = self.chunks.pop_front() else {
                break;
            };
            self.start_checkpoint = oldest.end_checkpoint;
            self.window_start_event_index = oldest.last_event_index;
            self.evicted_prefix_events = self
                .evicted_prefix_events
                .saturating_add(oldest.event_count);
            if self.continuity != Continuity::Truncated {
                self.continuity = Continuity::PrefixEvicted {
                    evicted_events: self.evicted_prefix_events,
                };
            }
            let cutoff = self.window_start_event_index;
            self.witnesses.retain(|w| w.event_index > cutoff);
            self.periodic_digests.retain(|d| d.event_index > cutoff);
            self.anchors.retain(|_, a| a.event_index > cutoff);
            self.recompute_accounting();
        }
        // Evict anchors independently if resident bytes still exceed budget.
        while self.resident_bytes > self.config.max_session_bytes && !self.anchors.is_empty() {
            if let Some(oldest_key) = self.anchors.keys().next().copied() {
                self.anchors.remove(&oldest_key);
                self.recompute_accounting();
            }
        }
        // If even the promoted start checkpoint alone exceeds budget, suspend recording
        // rather than retaining an over-budget checkpoint indefinitely.
        if self.start_checkpoint.compressed.len() > self.config.max_session_bytes
            || (self.start_checkpoint.uncompressed_len as usize)
                > self.config.max_retained_uncompressed_bytes
        {
            self.chunks.clear();
            self.active_raw = Vec::new();
            self.active_event_count = 0;
            self.witnesses.clear();
            self.periodic_digests.clear();
            self.anchors.clear();
            self.continuity = Continuity::Truncated;
            self.recompute_accounting();
        }
    }

    fn append_envelope(
        &mut self,
        store: &Store<S>,
        observed_ms: u64,
        meta: &DispatchMeta,
        payload: RecordEventPayload<S::Intent, S::Reply>,
    ) -> Option<u64> {
        if self.revoked || self.continuity == Continuity::Truncated {
            self.dropped_frames = self.dropped_frames.saturating_add(1);
            return None;
        }
        let Some(event_index) = self.last_event_index.checked_add(1) else {
            self.continuity = Continuity::Truncated;
            self.dropped_frames = self.dropped_frames.saturating_add(1);
            return None;
        };
        let global_event_seq = self.next_global_seq();
        let envelope = RecordEnvelope {
            event_index,
            store_seq: store.sequence(),
            global_event_seq,
            observed_ms,
            origin: meta.origin,
            action_name: meta.action_name.map(str::to_owned),
            correlation_id: meta.correlation_id.clone(),
            parent_event: meta.parent_event,
            payload,
        };

        let prev_len = self.active_raw.len();
        self.active_raw.extend_from_slice(&0u32.to_be_bytes());
        let frame_limit = self.config.max_frame_bytes.min(u32::MAX as usize);
        let frame_len = match encode_cbor_bounded(
            &envelope,
            &mut self.active_raw,
            frame_limit,
            "record.envelope",
        ) {
            Ok(len) => len,
            Err(_) => {
                self.active_raw.truncate(prev_len);
                self.active_raw
                    .shrink_to(self.config.page_bytes.max(prev_len));
                self.continuity = Continuity::Truncated;
                self.dropped_frames = self.dropped_frames.saturating_add(1);
                self.recompute_accounting();
                return None;
            }
        };
        let len_bytes = (frame_len as u32).to_be_bytes();
        self.active_raw[prev_len..prev_len + 4].copy_from_slice(&len_bytes);

        if self.active_event_count == 0 {
            self.active_first_event_index = event_index;
        }
        self.active_last_event_index = event_index;
        self.active_event_count += 1;
        self.last_event_index = event_index;
        self.recompute_accounting();

        if let RecordingProfile::Diagnostic { digest_every } = self.profile {
            if (event_index as usize) % digest_every.get() == 0 {
                if let Ok(state_hash) = hash_store_canonical(store) {
                    self.periodic_digests.push(PeriodicDigest {
                        event_index,
                        store_seq: store.sequence(),
                        state_hash,
                    });
                }
            }
        }

        if (self.active_raw.len() >= self.config.page_bytes || self.over_limits())
            && self.seal_active_page(store).is_err()
        {
            self.continuity = Continuity::Truncated;
            return Some(event_index);
        }
        Some(event_index)
    }

    /// Record a committed `Store` input step. Pass `pre_step_store_time_ms` sampled
    /// BEFORE `store.step_at(...)` so `TimeDeltaOrAbs` preserves backward clock jumps.
    #[allow(clippy::too_many_arguments)]
    pub fn record_input(
        &mut self,
        store: &Store<S>,
        pre_step_store_time_ms: u64,
        input_time_ms: u64,
        observed_ms: u64,
        input: &Input<S::Intent, S::Reply>,
        step: &Step<S::Work, S::Fact>,
        view: &S::View,
        meta: &DispatchMeta,
    ) -> Option<u64> {
        let time_delta = TimeDeltaOrAbs::encode(pre_step_store_time_ms, input_time_ms);
        let event_index =
            self.append_borrowed_input(store, observed_ms, meta, time_delta, input)?;
        if let Some(witness_fn) = self.witness_fn {
            match witness_fn(event_index, store, input, step, view) {
                Ok(witness) => {
                    self.witnesses.push(witness);
                    self.recompute_accounting();
                    self.enforce_budget();
                }
                Err(_) => {
                    self.continuity = Continuity::Truncated;
                }
            }
        }
        Some(event_index)
    }

    /// Borrowed zero-clone bounded encoding path so `FlightLog::record_input` works even when
    /// `S::Intent` and `S::Reply` do not implement `Clone`, and never allocates past `max_frame_bytes`.
    fn append_borrowed_input(
        &mut self,
        store: &Store<S>,
        observed_ms: u64,
        meta: &DispatchMeta,
        time_ms: TimeDeltaOrAbs,
        input: &Input<S::Intent, S::Reply>,
    ) -> Option<u64> {
        #[derive(serde::Serialize)]
        enum BorrowedPayload<'a, I, R> {
            Input {
                time_ms: TimeDeltaOrAbs,
                input: &'a Input<I, R>,
            },
        }
        #[derive(serde::Serialize)]
        struct BorrowedEnvelope<'a, I, R> {
            event_index: u64,
            store_seq: u64,
            global_event_seq: u64,
            observed_ms: u64,
            origin: Origin,
            #[serde(skip_serializing_if = "Option::is_none")]
            action_name: Option<&'static str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            correlation_id: &'a Option<OpaqueCorrelation>,
            #[serde(skip_serializing_if = "Option::is_none")]
            parent_event: &'a Option<super::EventRef>,
            payload: BorrowedPayload<'a, I, R>,
        }

        if self.revoked || self.continuity == Continuity::Truncated {
            self.dropped_frames = self.dropped_frames.saturating_add(1);
            return None;
        }
        let Some(event_index) = self.last_event_index.checked_add(1) else {
            self.continuity = Continuity::Truncated;
            self.dropped_frames = self.dropped_frames.saturating_add(1);
            return None;
        };
        let global_event_seq = self.next_global_seq();
        let envelope = BorrowedEnvelope {
            event_index,
            store_seq: store.sequence(),
            global_event_seq,
            observed_ms,
            origin: meta.origin,
            action_name: meta.action_name,
            correlation_id: &meta.correlation_id,
            parent_event: &meta.parent_event,
            payload: BorrowedPayload::Input { time_ms, input },
        };

        let prev_len = self.active_raw.len();
        self.active_raw.extend_from_slice(&0u32.to_be_bytes());
        let frame_limit = self.config.max_frame_bytes.min(u32::MAX as usize);
        let frame_len = match encode_cbor_bounded(
            &envelope,
            &mut self.active_raw,
            frame_limit,
            "record.envelope",
        ) {
            Ok(len) => len,
            Err(_) => {
                self.active_raw.truncate(prev_len);
                self.active_raw
                    .shrink_to(self.config.page_bytes.max(prev_len));
                self.continuity = Continuity::Truncated;
                self.dropped_frames = self.dropped_frames.saturating_add(1);
                self.recompute_accounting();
                return None;
            }
        };
        let len_bytes = (frame_len as u32).to_be_bytes();
        self.active_raw[prev_len..prev_len + 4].copy_from_slice(&len_bytes);

        if self.active_event_count == 0 {
            self.active_first_event_index = event_index;
        }
        self.active_last_event_index = event_index;
        self.active_event_count += 1;
        self.last_event_index = event_index;
        self.recompute_accounting();

        if let RecordingProfile::Diagnostic { digest_every } = self.profile {
            if (event_index as usize) % digest_every.get() == 0 {
                if let Ok(state_hash) = hash_store_canonical(store) {
                    self.periodic_digests.push(PeriodicDigest {
                        event_index,
                        store_seq: store.sequence(),
                        state_hash,
                    });
                }
            }
        }

        if (self.active_raw.len() >= self.config.page_bytes || self.over_limits())
            && self.seal_active_page(store).is_err()
        {
            self.continuity = Continuity::Truncated;
            return Some(event_index);
        }
        Some(event_index)
    }

    /// Record a non-`Input` single-task retirement (`Hub::retire_task`).
    pub fn record_task_retired(
        &mut self,
        store: &Store<S>,
        id: TaskId,
        observed_ms: u64,
    ) -> Option<u64> {
        self.append_envelope(
            store,
            observed_ms,
            &DispatchMeta::lifecycle(),
            RecordEventPayload::TaskRetired { id },
        )
    }

    /// Record a non-`Input` full active-task retirement (`Hub::retire_tasks`).
    pub fn record_tasks_retired(&mut self, store: &Store<S>, observed_ms: u64) -> Option<u64> {
        self.append_envelope(
            store,
            observed_ms,
            &DispatchMeta::lifecycle(),
            RecordEventPayload::TasksRetired,
        )
    }

    /// Record the terminal session boundary without fabricating task retirements.
    pub fn record_session_ended(
        &mut self,
        store: &Store<S>,
        reason: EndReason,
        observed_ms: u64,
    ) -> Option<u64> {
        self.ended_reason = Some(reason);
        self.append_envelope(
            store,
            observed_ms,
            &DispatchMeta::lifecycle(),
            RecordEventPayload::SessionEnded { reason },
        )
    }

    /// Register a lightweight checkpoint anchor at the current `event_index`, enforcing
    /// both `max_anchors` and `max_session_bytes` admission.
    /// Rejects checkpoint creation once the recording has been truncated (P1-03).
    pub fn mark_checkpoint(&mut self, store: &Store<S>) -> Result<u64, FlightError> {
        if self.revoked {
            return Err(FlightError::Revoked);
        }
        if self.continuity == Continuity::Truncated {
            return Err(FlightError::PolicyRejected(
                "cannot mark checkpoint on a truncated recording",
            ));
        }
        if self.config.max_anchors == 0 {
            return Err(FlightError::BudgetExceeded("anchors_disabled"));
        }
        self.seal_active_page(store)?;
        let checkpoint = CompressedBlock::from_store(store, self.config.compression_level)?;
        let cp_len = checkpoint.compressed.len();
        if cp_len > self.config.max_session_bytes
            || (checkpoint.uncompressed_len as usize) > self.config.max_retained_uncompressed_bytes
        {
            return Err(FlightError::BudgetExceeded("anchor_checkpoint"));
        }
        while self.anchors.len() >= self.config.max_anchors {
            let Some(oldest_key) = self.anchors.keys().next().copied() else {
                break;
            };
            self.anchors.remove(&oldest_key);
        }
        self.recompute_accounting();
        // Evict oldest chunks then oldest anchors until new anchor fits within session budget.
        while self.resident_bytes.saturating_add(cp_len) > self.config.max_session_bytes
            && !self.chunks.is_empty()
        {
            let Some(oldest) = self.chunks.pop_front() else {
                break;
            };
            self.start_checkpoint = oldest.end_checkpoint;
            self.window_start_event_index = oldest.last_event_index;
            self.evicted_prefix_events = self
                .evicted_prefix_events
                .saturating_add(oldest.event_count);
            if self.continuity != Continuity::Truncated {
                self.continuity = Continuity::PrefixEvicted {
                    evicted_events: self.evicted_prefix_events,
                };
            }
            let cutoff = self.window_start_event_index;
            self.witnesses.retain(|w| w.event_index > cutoff);
            self.periodic_digests.retain(|d| d.event_index > cutoff);
            self.anchors.retain(|_, a| a.event_index > cutoff);
            self.recompute_accounting();
        }
        while self.resident_bytes.saturating_add(cp_len) > self.config.max_session_bytes
            && !self.anchors.is_empty()
        {
            if let Some(oldest_key) = self.anchors.keys().next().copied() {
                self.anchors.remove(&oldest_key);
                self.recompute_accounting();
            }
        }
        if self.resident_bytes.saturating_add(cp_len) > self.config.max_session_bytes {
            return Err(FlightError::BudgetExceeded("anchor_budget"));
        }

        self.next_anchor_id = self
            .next_anchor_id
            .checked_add(1)
            .ok_or(FlightError::IntegerOverflow("anchor_id"))?;
        let anchor_id = self.next_anchor_id;
        self.anchors.insert(
            anchor_id,
            AnchorEntry {
                event_index: self.last_event_index,
                store_time_ms: store.time_ms(),
                checkpoint,
            },
        );
        self.recompute_accounting();
        Ok(anchor_id)
    }

    /// Infallibly revoke recording authorization (e.g. logout, account switch, consent withdrawal):
    /// 1. Bumps `auth_generation` so ALL previously frozen [`FrozenExport`] handles fail with [`FlightError::Revoked`].
    /// 2. Permanently disables further recording on this `FlightLog`.
    /// 3. Immediately drops all buffered chunks, checkpoints, anchors, witnesses, and active bytes
    ///    without performing any fallible serialization.
    pub fn revoke(&mut self) {
        self.auth_generation.fetch_add(1, Ordering::AcqRel);
        self.revoked = true;
        self.start_checkpoint = CompressedBlock {
            compressed: Arc::from([] as [u8; 0]),
            uncompressed_len: 0,
        };
        self.chunks.clear();
        self.active_raw = Vec::new();
        self.active_first_event_index = 0;
        self.active_last_event_index = 0;
        self.active_event_count = 0;
        self.witnesses.clear();
        self.periodic_digests.clear();
        self.anchors.clear();
        self.continuity = Continuity::Truncated;
        self.ended_reason = Some(EndReason::Revoked);
        self.recompute_accounting();
    }

    /// Reset all buffered recording data immediately and establish a fresh checkpoint at `store`.
    /// Bumps `auth_generation` and drops ALL old buffers BEFORE attempting fallible serialization
    /// so previous data can never survive a failure.
    pub fn clear(&mut self, store: &Store<S>) -> Result<(), FlightError> {
        if self.revoked {
            return Err(FlightError::Revoked);
        }
        // Invalidate prior exports and wipe all old buffers FIRST before any fallible work!
        self.auth_generation.fetch_add(1, Ordering::AcqRel);
        self.chunks.clear();
        self.active_raw = Vec::new();
        self.active_first_event_index = 0;
        self.active_last_event_index = 0;
        self.active_event_count = 0;
        self.witnesses.clear();
        self.periodic_digests.clear();
        self.anchors.clear();
        self.start_checkpoint = CompressedBlock {
            compressed: Arc::from([] as [u8; 0]),
            uncompressed_len: 0,
        };
        self.evicted_prefix_events = 0;
        self.window_start_event_index = self.last_event_index;
        self.ended_reason = None;
        self.recompute_accounting();

        verify_checkpoint(store).map_err(|d| FlightError::CheckpointInvalid(d.path))?;
        let checkpoint = CompressedBlock::from_store(store, self.config.compression_level)?;
        if checkpoint.compressed.len() > self.config.max_session_bytes
            || (checkpoint.uncompressed_len as usize) > self.config.max_retained_uncompressed_bytes
        {
            self.continuity = Continuity::Truncated;
            return Err(FlightError::BudgetExceeded("start_checkpoint"));
        }
        self.start_checkpoint = checkpoint;
        self.start_time_ms = store.time_ms();
        self.continuity = Continuity::Complete;
        self.recompute_accounting();
        Ok(())
    }

    fn completion_of(&self, store: &Store<S>) -> Completion {
        if let Some(reason) = self.ended_reason {
            Completion::Ended(reason)
        } else if self.continuity == Continuity::Truncated {
            Completion::Interrupted
        } else if !store.pending().is_empty() {
            Completion::Active
        } else if !store.draining().is_empty() {
            Completion::Draining
        } else {
            Completion::Idle
        }
    }

    /// Phase A of non-destructive async export: fast lock-held freeze producing a
    /// self-contained [`FrozenExport`]. Zero cold-chunk re-compression.
    pub fn freeze(
        &self,
        store: &Store<S>,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<FrozenExport, FlightError> {
        if self.revoked {
            return Err(FlightError::Revoked);
        }
        let captured_generation = self.auth_generation.load(Ordering::Acquire);
        let (window_start, start_time_ms, checkpoint, evicted_prefix, continuity) =
            if let Some(id) = anchor_id {
                match self.anchors.get(&id) {
                    Some(anchor) => {
                        if anchor.event_index < self.window_start_event_index {
                            return Err(FlightError::AnchorEvicted(id));
                        }
                        let cont = if self.continuity == Continuity::Truncated {
                            Continuity::Truncated
                        } else {
                            Continuity::Complete
                        };
                        (
                            anchor.event_index,
                            anchor.store_time_ms,
                            anchor.checkpoint.clone(),
                            0u64,
                            cont,
                        )
                    }
                    None => {
                        if id >= 1 && id <= self.next_anchor_id {
                            return Err(FlightError::AnchorEvicted(id));
                        }
                        return Err(FlightError::AnchorNotFound(id));
                    }
                }
            } else {
                (
                    self.window_start_event_index,
                    self.start_time_ms,
                    self.start_checkpoint.clone(),
                    self.evicted_prefix_events,
                    self.continuity,
                )
            };

        let mut sealed_chunks = Vec::new();
        for chunk in &self.chunks {
            if chunk.first_event_index > window_start {
                let entry = ChunkDirectoryEntry {
                    first_event_index: chunk.first_event_index,
                    last_event_index: chunk.last_event_index,
                    event_count: chunk.event_count,
                    compressed_len: chunk.block.compressed_len()?,
                    uncompressed_len: chunk.block.uncompressed_len,
                };
                sealed_chunks.push((entry, Arc::clone(&chunk.block.compressed)));
            }
        }

        let (tail_raw, tail_first, tail_last, tail_count) =
            if self.active_event_count > 0 && self.active_first_event_index > window_start {
                (
                    self.active_raw.clone(),
                    self.active_first_event_index,
                    self.active_last_event_index,
                    self.active_event_count,
                )
            } else {
                (Vec::new(), 0, 0, 0)
            };

        let event_count = self.last_event_index.saturating_sub(window_start);
        let (first_event_index, last_event_index) = if event_count == 0 {
            (window_start, window_start)
        } else {
            (window_start + 1, self.last_event_index)
        };

        let witnesses: Vec<StepWitness> = self
            .witnesses
            .iter()
            .filter(|w| w.event_index > window_start)
            .cloned()
            .collect();

        let periodic_digests: Vec<PeriodicDigest> = self
            .periodic_digests
            .iter()
            .filter(|d| d.event_index > window_start)
            .cloned()
            .collect();

        let end_store_raw = if continuity == Continuity::Truncated {
            None
        } else {
            Some(encode_cbor(store, "export.end_store")?)
        };

        Ok(FrozenExport {
            auth_generation: Arc::clone(&self.auth_generation),
            captured_generation,
            schema: S::SCHEMA.to_owned(),
            meta,
            profile: self.profile.wire_code(),
            session_instance_id: self.session_instance_id,
            window_start_event_index: window_start,
            first_event_index,
            last_event_index,
            event_count,
            evicted_prefix_events: evicted_prefix,
            continuity,
            completion: self.completion_of(store),
            start_time_ms,
            compression_level: self.config.compression_level,
            checkpoint,
            sealed_chunks,
            tail_raw,
            tail_first_event_index: tail_first,
            tail_last_event_index: tail_last,
            tail_event_count: tail_count,
            witnesses,
            periodic_digests,
            end_store_raw,
        })
    }

    /// Convenience synchronous export for tests and embedded `Hub` owners.
    pub fn export_tape(
        &self,
        store: &Store<S>,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<WireTape, FlightError> {
        self.freeze(store, anchor_id, meta)?.into_wire_tape()
    }
}

/// Metadata-only ring buffer for [`RecordingPolicy::MetadataOnly`] (safe for R3 sensitive sessions).
/// Only accepts compile-time static action names and validated [`OpaqueCorrelation`] identifiers.
pub struct MetadataFlightLog {
    session_instance_id: u64,
    max_events: usize,
    revoked: bool,
    global_sequence: Option<Arc<AtomicU64>>,
    local_global_seq: u64,
    last_event_index: u64,
    evicted_prefix_events: u64,
    events: VecDeque<MetadataEvent>,
}

impl MetadataFlightLog {
    pub fn new(config: &FlightConfig, session_instance_id: u64) -> Self {
        let max_events = (config.max_session_bytes / 128).clamp(64, 65_536);
        Self {
            session_instance_id,
            max_events,
            revoked: false,
            global_sequence: config.global_sequence.clone(),
            local_global_seq: 0,
            last_event_index: 0,
            evicted_prefix_events: 0,
            events: VecDeque::new(),
        }
    }

    fn next_global_seq(&mut self) -> u64 {
        if let Some(counter) = &self.global_sequence {
            counter.fetch_add(1, Ordering::Relaxed).saturating_add(1)
        } else {
            self.local_global_seq = self.local_global_seq.saturating_add(1);
            self.local_global_seq
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_step<S: Feature>(
        &mut self,
        store: &Store<S>,
        observed_ms: u64,
        input: &Input<S::Intent, S::Reply>,
        step: &Step<S::Work, S::Fact>,
        metrics_len: usize,
        meta: &DispatchMeta,
    ) -> u64 {
        if self.revoked {
            return self.last_event_index;
        }
        let mut runs = 0usize;
        let mut cancels = 0usize;
        let mut notifications = 0usize;
        for effect in &step.effects {
            match effect {
                Effect::Run { .. } => runs += 1,
                Effect::Cancel { .. } => cancels += 1,
                Effect::Notify { .. } => notifications += 1,
            }
        }
        let safe_corr = meta
            .correlation_id
            .as_ref()
            .filter(|c| OpaqueCorrelation::is_valid(c.as_str()))
            .cloned();
        self.push_event(MetadataEvent {
            event_index: 0,
            store_seq: step.seq,
            global_event_seq: 0,
            observed_ms,
            origin: meta.origin,
            action_name: meta.action_name,
            correlation_id: safe_corr,
            parent_event: meta.parent_event,
            input_kind: match input {
                Input::Send(_) => "send",
                Input::Receive { .. } => "receive",
            },
            admission: Some(step.admission),
            runs,
            cancels,
            notifications,
            facts: step.facts.len(),
            metrics: metrics_len,
            pending: store.pending().len(),
            draining: store.draining().len(),
        })
    }

    pub fn record_lifecycle<S: Feature>(
        &mut self,
        store: &Store<S>,
        observed_ms: u64,
        kind: &'static str,
    ) -> u64 {
        if self.revoked {
            return self.last_event_index;
        }
        self.push_event(MetadataEvent {
            event_index: 0,
            store_seq: store.sequence(),
            global_event_seq: 0,
            observed_ms,
            origin: Origin::Lifecycle,
            action_name: Some(kind),
            correlation_id: None,
            parent_event: None,
            input_kind: kind,
            admission: None,
            runs: 0,
            cancels: 0,
            notifications: 0,
            facts: 0,
            metrics: 0,
            pending: store.pending().len(),
            draining: store.draining().len(),
        })
    }

    fn push_event(&mut self, mut ev: MetadataEvent) -> u64 {
        self.last_event_index = self.last_event_index.saturating_add(1);
        ev.event_index = self.last_event_index;
        ev.global_event_seq = self.next_global_seq();
        if self.events.len() >= self.max_events {
            self.events.pop_front();
            self.evicted_prefix_events = self.evicted_prefix_events.saturating_add(1);
        }
        self.events.push_back(ev);
        self.last_event_index
    }

    pub fn snapshot(&self) -> Vec<MetadataEvent> {
        if self.revoked {
            return Vec::new();
        }
        self.events.iter().cloned().collect()
    }

    pub fn clear(&mut self) {
        self.events.clear();
        self.evicted_prefix_events = 0;
    }

    pub fn revoke(&mut self) {
        self.revoked = true;
        self.events.clear();
        self.evicted_prefix_events = 0;
    }

    pub fn stats(&self) -> RecordingStats {
        RecordingStats {
            session_instance_id: self.session_instance_id,
            policy: if self.revoked {
                RecordingPolicy::Disabled
            } else {
                RecordingPolicy::MetadataOnly
            },
            total_events: self.last_event_index,
            retained_events: self.events.len() as u64,
            evicted_prefix_events: self.evicted_prefix_events,
            sealed_chunks: 0,
            active_page_bytes: 0,
            resident_bytes: self.events.len() * std::mem::size_of::<MetadataEvent>(),
            dropped_frames: 0,
            anchors: 0,
            continuity: if self.evicted_prefix_events > 0 {
                super::ContinuityTag::PrefixEvicted
            } else {
                super::ContinuityTag::Complete
            },
        }
    }
}

/// Embedded synchronous [`Hub`] paired with an optional [`FlightLog`] for synchronous
/// state machines (e.g., navigation, reactions, outbox, media, archive).
pub struct RecordedHub<S: Feature> {
    hub: Hub<S>,
    flight: Option<FlightLog<S>>,
}

impl<S: Feature> RecordedHub<S> {
    pub fn new(initial: S) -> Self {
        Self {
            hub: Hub::new(initial),
            flight: None,
        }
    }

    pub fn from_hub(hub: Hub<S>) -> Self {
        Self { hub, flight: None }
    }

    pub fn hub(&self) -> &Hub<S> {
        &self.hub
    }

    pub fn hub_mut(&mut self) -> &mut Hub<S> {
        &mut self.hub
    }

    pub fn store(&self) -> &Store<S> {
        self.hub.store()
    }

    pub fn state(&self) -> &S {
        self.hub.state()
    }

    pub fn view(&self) -> &S::View {
        self.hub.view()
    }

    pub fn revision(&self) -> u64 {
        self.hub.revision()
    }

    pub fn into_hub(self) -> Hub<S> {
        self.hub
    }

    pub fn enable_metrics(&mut self, enabled: bool) {
        self.hub.enable_metrics(enabled);
    }
}

impl<S: FlightRecordable<View: Clone + PartialEq>> RecordedHub<S> {
    pub fn enable_recording(
        &mut self,
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<(), FlightError> {
        self.flight = Some(FlightLog::new(
            self.hub.store(),
            profile,
            config,
            session_instance_id,
        )?);
        Ok(())
    }

    pub fn enable_strict_recording(
        &mut self,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<(), FlightError>
    where
        S: StrictRecordable,
    {
        self.flight = Some(FlightLog::new_strict(
            self.hub.store(),
            config,
            session_instance_id,
        )?);
        Ok(())
    }

    pub fn disable_recording(&mut self) {
        if let Some(flight) = &mut self.flight {
            flight.revoke();
        }
        self.flight = None;
    }

    pub fn revoke_recording(&mut self) {
        self.disable_recording();
    }

    pub fn recording_stats(&self) -> Option<RecordingStats> {
        self.flight.as_ref().map(FlightLog::stats)
    }

    pub fn mark_checkpoint(&mut self) -> Result<u64, FlightError> {
        let Some(flight) = &mut self.flight else {
            return Err(FlightError::Disabled);
        };
        flight.mark_checkpoint(self.hub.store())
    }

    pub fn clear_recording(&mut self) -> Result<(), FlightError> {
        if let Some(flight) = &mut self.flight {
            flight.clear(self.hub.store())?;
        }
        Ok(())
    }

    pub fn freeze_recording(
        &self,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<FrozenExport, FlightError> {
        let Some(flight) = &self.flight else {
            return Err(FlightError::Disabled);
        };
        flight.freeze(self.hub.store(), anchor_id, meta)
    }

    pub fn export_tape(
        &self,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<WireTape, FlightError> {
        self.freeze_recording(anchor_id, meta)?.into_wire_tape()
    }

    pub fn apply(
        &mut self,
        input: Input<S::Intent, S::Reply>,
        at_ms: u64,
        observed_ms: u64,
        meta: &DispatchMeta,
    ) -> (DispatchBatch<S>, Option<u64>) {
        let pre_time = self.hub.store().time_ms();
        let batch = self.hub.apply(input, at_ms);
        let event_index = if let Some(flight) = &mut self.flight {
            flight.record_input(
                self.hub.store(),
                pre_time,
                at_ms,
                observed_ms,
                &batch.input,
                &batch.step,
                &batch.view,
                meta,
            )
        } else {
            None
        };
        (batch, event_index)
    }

    pub fn record_session_ended(&mut self, reason: EndReason, observed_ms: u64) -> Option<u64> {
        let flight = self.flight.as_mut()?;
        flight.record_session_ended(self.hub.store(), reason, observed_ms)
    }

    pub fn retire_task(&mut self, id: TaskId, observed_ms: u64) -> Option<u64> {
        self.hub.retire_task_for_recording(id);
        let flight = self.flight.as_mut()?;
        flight.record_task_retired(self.hub.store(), id, observed_ms)
    }

    pub fn retire_tasks(&mut self, observed_ms: u64) -> Option<u64> {
        self.hub.retire_tasks_for_recording();
        let flight = self.flight.as_mut()?;
        flight.record_tasks_retired(self.hub.store(), observed_ms)
    }
}

/// Drop-safe archival sink for [`run_operation_recorded`]. Archives the recorded tape
/// (or initialization error) on normal completion, error abort, OR early Future cancellation.
pub struct OperationRecorderSink<O: Operation> {
    archive: Arc<std::sync::Mutex<Vec<Result<WireTape, FlightError>>>>,
    meta: TapeMeta,
    config: FlightConfig,
    profile: RecordingProfile,
    session_instance_id: u64,
    marker: PhantomData<fn() -> O>,
}

impl<O: Operation> Clone for OperationRecorderSink<O> {
    fn clone(&self) -> Self {
        Self {
            archive: Arc::clone(&self.archive),
            meta: self.meta.clone(),
            config: self.config.clone(),
            profile: self.profile,
            session_instance_id: self.session_instance_id,
            marker: PhantomData,
        }
    }
}

impl<O: Operation> OperationRecorderSink<O> {
    pub fn new(
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
        meta: TapeMeta,
    ) -> Result<Self, FlightError> {
        if matches!(profile, RecordingProfile::QaStrict) {
            return Err(FlightError::PolicyRejected(
                "OperationRecorderSink supports Flight and Diagnostic profiles only",
            ));
        }
        Ok(Self {
            archive: Arc::new(std::sync::Mutex::new(Vec::new())),
            meta,
            config,
            profile,
            session_instance_id,
            marker: PhantomData,
        })
    }

    pub fn drain(&self) -> Vec<Result<WireTape, FlightError>> {
        let mut guard = self.archive.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *guard)
    }
}

struct OpArchiveGuard<O>
where
    O: Operation + serde::Serialize,
    O::Output: serde::Serialize,
    O::ExpectedReply: serde::Serialize,
    O::Intent: serde::Serialize,
    O::Reply: serde::Serialize,
{
    hub: Option<Hub<Serial<O>>>,
    flight: Option<FlightLog<Serial<O>>>,
    sink: OperationRecorderSink<O>,
    completed_reason: Option<EndReason>,
    last_observed_ms: u64,
}

impl<O> Drop for OpArchiveGuard<O>
where
    O: Operation + serde::Serialize,
    O::Output: serde::Serialize,
    O::ExpectedReply: serde::Serialize,
    O::Intent: serde::Serialize,
    O::Reply: serde::Serialize,
{
    fn drop(&mut self) {
        if let (Some(mut flight), Some(hub)) = (self.flight.take(), self.hub.as_ref()) {
            let reason = self.completed_reason.unwrap_or(EndReason::Cancelled);
            flight.record_session_ended(hub.store(), reason, self.last_observed_ms);
            let result = flight.export_tape(hub.store(), None, self.sink.meta.clone());
            self.sink
                .archive
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(result);
        }
    }
}

/// Execute a planned serial [`Operation`] while recording every step into `sink`.
/// Guarantees archival (including initialization errors) on completion, abort, or drop.
#[allow(clippy::too_many_arguments)]
pub async fn run_operation_recorded<O, E, D, Pl, Fut, P>(
    operation: O,
    intent: O::Intent,
    mut io: D,
    sink: OperationRecorderSink<O>,
    meta: DispatchMeta,
    mut plan: impl FnMut(&O, O::Work) -> Pl,
    mut drive: impl FnMut(D, Pl) -> Fut,
    mut sample: impl FnMut(&O, &Input<O::Intent, O::Reply>) -> Result<(u64, Option<P>), E>,
    mut guard: impl FnMut(&O, &Input<O::Intent, O::Reply>) -> Result<(), E>,
    mut commit: impl FnMut(&O, &DispatchBatch<Serial<O>>, Option<P>) -> Result<(), E>,
) -> Result<(O::Output, O, D), OperationError<E>>
where
    O: Operation + serde::Serialize,
    O::Output: serde::Serialize,
    O::ExpectedReply: serde::Serialize,
    O::Intent: serde::Serialize,
    O::Reply: serde::Serialize,
    Fut: Future<Output = Result<(D, O::Reply), E>>,
{
    let hub = Hub::new(Serial::new(operation));
    let flight = match FlightLog::new(
        hub.store(),
        sink.profile,
        sink.config.clone(),
        sink.session_instance_id,
    ) {
        Ok(log) => Some(log),
        Err(err) => {
            sink.archive
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(Err(err));
            None
        }
    };
    let mut state_guard = OpArchiveGuard {
        hub: Some(hub),
        flight,
        sink,
        completed_reason: None,
        last_observed_ms: 0,
    };

    let mut input = Input::Send(intent);
    let mut is_first = true;
    loop {
        let (now, permit) = {
            let hub = state_guard.hub.as_ref().expect("hub present while running");
            sample(&hub.state().state, &input).map_err(OperationError::Aborted)?
        };
        state_guard.last_observed_ms = now;
        let step_meta = if is_first {
            meta.clone()
        } else {
            DispatchMeta::driver_reply()
        };
        is_first = false;

        let batch = {
            let hub = state_guard.hub.as_mut().expect("hub present while running");
            let pre_time = hub.store().time_ms();
            hub.enable_metrics(permit.is_some());
            let batch = hub.apply(input, now);
            if let Some(flight) = &mut state_guard.flight {
                flight.record_input(
                    hub.store(),
                    pre_time,
                    now,
                    now,
                    &batch.input,
                    &batch.step,
                    &batch.view,
                    &step_meta,
                );
            }
            batch
        };

        if batch.step.admission != Admission::Applied {
            state_guard.completed_reason = Some(EndReason::DriverFault);
            return Err(OperationError::Rejected(batch.step.admission));
        }
        {
            let state = &state_guard
                .hub
                .as_ref()
                .expect("hub present while running")
                .state()
                .state;
            if let Err(err) = guard(state, &batch.input) {
                state_guard.completed_reason = Some(EndReason::DriverFault);
                return Err(OperationError::Aborted(err));
            }
            if let Err(err) = commit(state, &batch, permit) {
                state_guard.completed_reason = Some(EndReason::DriverFault);
                return Err(OperationError::Aborted(err));
            }
        }
        if let Some(result) = batch.view {
            state_guard.completed_reason = Some(EndReason::GracefulClose);
            let hub = state_guard.hub.take().expect("hub present on finish");
            if let Some(mut flight) = state_guard.flight.take() {
                flight.record_session_ended(hub.store(), EndReason::GracefulClose, now);
                let tape = flight.export_tape(hub.store(), None, state_guard.sink.meta.clone());
                state_guard
                    .sink
                    .archive
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(tape);
            }
            return Ok((result, hub.into_state().state, io));
        }
        let Some(Effect::Run { id, work }) = batch.step.effects.into_iter().next() else {
            unreachable!("Serial always issues exactly one run for Continue")
        };
        let planned = {
            let hub = state_guard.hub.as_ref().expect("hub present while running");
            plan(&hub.state().state, work)
        };
        let (next, reply) = match drive(io, planned).await {
            Ok(pair) => pair,
            Err(err) => {
                state_guard.completed_reason = Some(EndReason::DriverFault);
                return Err(OperationError::Aborted(err));
            }
        };
        io = next;
        input = Input::Receive { id, reply };
    }
}

/// Type-erased runtime recording adapter so `Engine<S>` and `Calls<S, T, P>` require
/// zero extra `Serialize` bounds on `RuntimeFeature` unless replayable recording is enabled.
#[cfg(feature = "runtime-core-recording")]
pub(crate) enum FlightCapture<S: Feature> {
    Replayable(Box<ReplayableCapture<S>>),
    MetadataOnly(MetadataFlightLog),
}

#[cfg(feature = "runtime-core-recording")]
type RecordInputFn<S> = fn(
    &mut FlightLog<S>,
    &Store<S>,
    u64,
    u64,
    u64,
    &Input<<S as Feature>::Intent, <S as Feature>::Reply>,
    &Step<<S as Feature>::Work, <S as Feature>::Fact>,
    &<S as Feature>::View,
    &DispatchMeta,
) -> Option<u64>;

#[cfg(feature = "runtime-core-recording")]
type FreezeFn<S> =
    fn(&FlightLog<S>, &Store<S>, Option<u64>, TapeMeta) -> Result<FrozenExport, FlightError>;

#[cfg(feature = "runtime-core-recording")]
pub(crate) struct ReplayableCapture<S: Feature> {
    log: FlightLog<S>,
    record_input_fn: RecordInputFn<S>,
    #[cfg(feature = "host-bridge")]
    record_task_retired_fn: fn(&mut FlightLog<S>, &Store<S>, TaskId, u64) -> Option<u64>,
    record_tasks_retired_fn: fn(&mut FlightLog<S>, &Store<S>, u64) -> Option<u64>,
    record_session_ended_fn: fn(&mut FlightLog<S>, &Store<S>, EndReason, u64) -> Option<u64>,
    mark_checkpoint_fn: fn(&mut FlightLog<S>, &Store<S>) -> Result<u64, FlightError>,
    freeze_fn: FreezeFn<S>,
    clear_fn: fn(&mut FlightLog<S>, &Store<S>) -> Result<(), FlightError>,
    revoke_fn: fn(&mut FlightLog<S>),
    stats_fn: fn(&FlightLog<S>) -> RecordingStats,
}

#[cfg(feature = "runtime-core-recording")]
impl<S: Feature> FlightCapture<S> {
    pub(crate) fn new_replayable(
        store: &Store<S>,
        profile: RecordingProfile,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError>
    where
        S: FlightRecordable,
    {
        let log = FlightLog::new(store, profile, config, session_instance_id)?;
        Ok(Self::from_log(log))
    }

    pub(crate) fn new_strict(
        store: &Store<S>,
        config: FlightConfig,
        session_instance_id: u64,
    ) -> Result<Self, FlightError>
    where
        S: StrictRecordable,
    {
        let log = FlightLog::new_strict(store, config, session_instance_id)?;
        Ok(Self::from_log(log))
    }

    fn from_log(log: FlightLog<S>) -> Self
    where
        S: FlightRecordable,
    {
        Self::Replayable(Box::new(ReplayableCapture {
            log,
            record_input_fn: FlightLog::<S>::record_input,
            #[cfg(feature = "host-bridge")]
            record_task_retired_fn: FlightLog::<S>::record_task_retired,
            record_tasks_retired_fn: FlightLog::<S>::record_tasks_retired,
            record_session_ended_fn: FlightLog::<S>::record_session_ended,
            mark_checkpoint_fn: FlightLog::<S>::mark_checkpoint,
            freeze_fn: FlightLog::<S>::freeze,
            clear_fn: FlightLog::<S>::clear,
            revoke_fn: FlightLog::<S>::revoke,
            stats_fn: FlightLog::<S>::stats,
        }))
    }

    pub(crate) fn new_metadata(config: &FlightConfig, session_instance_id: u64) -> Self {
        Self::MetadataOnly(MetadataFlightLog::new(config, session_instance_id))
    }

    #[cfg(feature = "host-bridge")]
    pub(crate) fn is_replayable(&self) -> bool {
        matches!(self, Self::Replayable(_))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_input(
        &mut self,
        store: &Store<S>,
        pre_step_store_time_ms: u64,
        input_time_ms: u64,
        observed_ms: u64,
        input: &Input<S::Intent, S::Reply>,
        step: &Step<S::Work, S::Fact>,
        view: &S::View,
        metrics_len: usize,
        meta: &DispatchMeta,
    ) {
        match self {
            Self::Replayable(cap) => {
                let _ = (cap.record_input_fn)(
                    &mut cap.log,
                    store,
                    pre_step_store_time_ms,
                    input_time_ms,
                    observed_ms,
                    input,
                    step,
                    view,
                    meta,
                );
            }
            Self::MetadataOnly(log) => {
                let _ = log.record_step(store, observed_ms, input, step, metrics_len, meta);
            }
        }
    }

    #[cfg(feature = "host-bridge")]
    pub(crate) fn record_task_retired(&mut self, store: &Store<S>, id: TaskId, observed_ms: u64) {
        match self {
            Self::Replayable(cap) => {
                let _ = (cap.record_task_retired_fn)(&mut cap.log, store, id, observed_ms);
            }
            Self::MetadataOnly(log) => {
                let _ = log.record_lifecycle(store, observed_ms, "task_retired");
            }
        }
    }

    pub(crate) fn record_tasks_retired(&mut self, store: &Store<S>, observed_ms: u64) {
        match self {
            Self::Replayable(cap) => {
                let _ = (cap.record_tasks_retired_fn)(&mut cap.log, store, observed_ms);
            }
            Self::MetadataOnly(log) => {
                let _ = log.record_lifecycle(store, observed_ms, "tasks_retired");
            }
        }
    }

    pub(crate) fn record_session_ended(
        &mut self,
        store: &Store<S>,
        reason: EndReason,
        observed_ms: u64,
    ) {
        match self {
            Self::Replayable(cap) => {
                let _ = (cap.record_session_ended_fn)(&mut cap.log, store, reason, observed_ms);
            }
            Self::MetadataOnly(log) => {
                let _ = log.record_lifecycle(store, observed_ms, "session_ended");
            }
        }
    }

    pub(crate) fn mark_checkpoint(&mut self, store: &Store<S>) -> Result<u64, FlightError> {
        match self {
            Self::Replayable(cap) => (cap.mark_checkpoint_fn)(&mut cap.log, store),
            Self::MetadataOnly(_) => Err(FlightError::PolicyRejected(
                "checkpoints unavailable in MetadataOnly mode",
            )),
        }
    }

    pub(crate) fn freeze(
        &self,
        store: &Store<S>,
        anchor_id: Option<u64>,
        meta: TapeMeta,
    ) -> Result<FrozenExport, FlightError> {
        match self {
            Self::Replayable(cap) => (cap.freeze_fn)(&cap.log, store, anchor_id, meta),
            Self::MetadataOnly(_) => Err(FlightError::PolicyRejected(
                "wire tape export unavailable in MetadataOnly mode",
            )),
        }
    }

    pub(crate) fn clear(&mut self, store: &Store<S>) -> Result<(), FlightError> {
        match self {
            Self::Replayable(cap) => (cap.clear_fn)(&mut cap.log, store),
            Self::MetadataOnly(log) => {
                log.clear();
                Ok(())
            }
        }
    }

    pub(crate) fn revoke(&mut self) {
        match self {
            Self::Replayable(cap) => (cap.revoke_fn)(&mut cap.log),
            Self::MetadataOnly(log) => log.revoke(),
        }
    }

    pub(crate) fn stats(&self) -> RecordingStats {
        match self {
            Self::Replayable(cap) => (cap.stats_fn)(&cap.log),
            Self::MetadataOnly(log) => log.stats(),
        }
    }

    pub(crate) fn export_metadata(&self) -> Vec<MetadataEvent> {
        match self {
            Self::Replayable(_) => Vec::new(),
            Self::MetadataOnly(log) => log.snapshot(),
        }
    }
}
