//! Unified flight recording, wire tape (`RST4`), canonical replay (`ReplaySession`),
//! interactive time-travel playback (`ReplayPlayer`), and multi-session bundles (`RSB1`).
//!
//! Codec & compression strategy frozen from Phase 0 real workload benchmarks:
//! Direct Streaming CBOR (`ciborium::ser::into_writer` / `from_reader`, zero `Value` AST,
//! zero recursive key sorting) + `miniz_oxide` Raw DEFLATE + `crc32fast` + `sha2::Sha256`.

pub mod bundle;
mod flight;
mod replay;
#[cfg(feature = "runtime-core-recording")]
pub mod replay_env;
mod wire;

use crate::{Admission, Divergence, Feature, Input, Store, TaskId};
use miniz_oxide::inflate::stream::{InflateState, inflate};
use miniz_oxide::{DataFormat, MZFlush, MZStatus};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{fmt, io::Cursor, num::NonZeroUsize, sync::Arc, sync::atomic::AtomicU64};

#[cfg(feature = "runtime-core-recording")]
pub(crate) use flight::FlightCapture;
pub use flight::{
    FlightLog, FrozenExport, MetadataFlightLog, OperationRecorderSink, RecordedHub,
    run_operation_recorded,
};
pub use replay::{
    ReplayFrame, ReplayFrameKind, ReplayPlayer, ReplaySession, ReplaySummary, ReplayVerification,
    StepValidator, TimelineMarker,
};
#[cfg(all(feature = "runtime-core-recording", feature = "host-bridge"))]
pub use replay_env::ReplayHostConfig;
#[cfg(feature = "runtime-core-recording")]
pub use replay_env::{
    ReplayClock, ReplayEnvError, ReplayEnvReport, ReplayEnvStep, ReplayEnvironment,
    ReplayIdGenerator, ScheduleDivergence,
};
pub use wire::{ChunkDirectoryEntry, WireHeader, WireTape};

/// Encoding contract for `Flight` and `Diagnostic` recording.
/// Only the store state, expected replies, intents, and replies require `Serialize`;
/// `Work`, `Fact`, `View`, and `Metric` stay unconstrained.
pub trait FlightRecordable:
    Feature<ExpectedReply: Serialize, Intent: Serialize, Reply: Serialize> + Serialize
{
}

impl<S> FlightRecordable for S where
    S: Feature<ExpectedReply: Serialize, Intent: Serialize, Reply: Serialize> + Serialize
{
}

/// Strict encoding contract for `QaStrict` layered step witnesses.
pub trait StrictRecordable:
    FlightRecordable + Feature<Work: Serialize, Fact: Serialize, View: Serialize, Metric: Serialize>
{
}

impl<S> StrictRecordable for S where
    S: FlightRecordable
        + Feature<Work: Serialize, Fact: Serialize, View: Serialize, Metric: Serialize>
{
}

/// Replay decoding contract for `Flight` and `Diagnostic` tapes.
/// Does NOT require `S: Clone` (non-`Clone` features use [`ReplayPlayer::from_encoded`]).
pub trait FlightReplayable:
    FlightRecordable
    + DeserializeOwned
    + Feature<ExpectedReply: DeserializeOwned, Intent: DeserializeOwned, Reply: DeserializeOwned>
{
}

impl<S> FlightReplayable for S where
    S: FlightRecordable
        + DeserializeOwned
        + Feature<ExpectedReply: DeserializeOwned, Intent: DeserializeOwned, Reply: DeserializeOwned>
{
}

/// Replay contract for verifying `QaStrict` layered step witnesses.
pub trait StrictReplayable: FlightReplayable + StrictRecordable {}

impl<S> StrictReplayable for S where S: FlightReplayable + StrictRecordable {}

/// Call-site origin of an input. Defaults to [`Origin::Unknown`]; user behavior
/// timelines (A1) only trust events explicitly tagged as [`Origin::User`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum Origin {
    #[default]
    Unknown = 0,
    User = 1,
    ExternalPush = 2,
    BridgeRoute = 3,
    Timer = 4,
    Lifecycle = 5,
    DriverReply = 6,
}

impl Origin {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Unknown),
            1 => Some(Self::User),
            2 => Some(Self::ExternalPush),
            3 => Some(Self::BridgeRoute),
            4 => Some(Self::Timer),
            5 => Some(Self::Lifecycle),
            6 => Some(Self::DriverReply),
            _ => None,
        }
    }
}

/// Validated low-cardinality opaque correlation identifier safe for `MetadataOnly`
/// logs and R3 sensitive sessions. Rejects URLs, slashes, whitespace, and strings > 64 bytes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct OpaqueCorrelation(String);

impl OpaqueCorrelation {
    pub const MAX_LEN: usize = 64;

    pub fn new(raw: impl Into<String>) -> Result<Self, FlightError> {
        let s = raw.into();
        if Self::is_valid(&s) {
            Ok(Self(s))
        } else {
            Err(FlightError::PolicyRejected(
                "correlation_id must be 1..=64 ASCII [A-Za-z0-9_.-] characters",
            ))
        }
    }

    pub fn is_valid(s: &str) -> bool {
        !s.is_empty()
            && s.len() <= Self::MAX_LEN
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for OpaqueCorrelation {
    type Error = &'static str;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        if Self::is_valid(&value) {
            Ok(Self(value))
        } else {
            Err("invalid opaque correlation identifier")
        }
    }
}

impl From<OpaqueCorrelation> for String {
    fn from(value: OpaqueCorrelation) -> Self {
        value.0
    }
}

/// Reference to a specific recorded event in another (or the same) session instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EventRef {
    pub session_instance_id: u64,
    pub event_index: u64,
}

/// Optional call-site attribution attached when dispatching an intent.
/// Uses static action names and validated [`OpaqueCorrelation`] identifiers so
/// arbitrary secret strings cannot bypass R3 `MetadataOnly` isolation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DispatchMeta {
    pub origin: Origin,
    pub parent_event: Option<EventRef>,
    pub correlation_id: Option<OpaqueCorrelation>,
    pub action_name: Option<&'static str>,
}

impl DispatchMeta {
    pub fn user() -> Self {
        Self {
            origin: Origin::User,
            ..Self::default()
        }
    }

    pub fn external_push() -> Self {
        Self {
            origin: Origin::ExternalPush,
            ..Self::default()
        }
    }

    pub fn bridge_route(parent: EventRef) -> Self {
        Self {
            origin: Origin::BridgeRoute,
            parent_event: Some(parent),
            ..Self::default()
        }
    }

    pub fn timer() -> Self {
        Self {
            origin: Origin::Timer,
            ..Self::default()
        }
    }

    pub fn lifecycle() -> Self {
        Self {
            origin: Origin::Lifecycle,
            ..Self::default()
        }
    }

    pub fn driver_reply() -> Self {
        Self {
            origin: Origin::DriverReply,
            ..Self::default()
        }
    }

    /// Attach a validated opaque correlation ID; invalid strings (URLs, secrets with
    /// whitespace/slashes, > 64 bytes) are dropped silently or rejected by [`OpaqueCorrelation::new`].
    pub fn with_correlation(mut self, id: OpaqueCorrelation) -> Self {
        self.correlation_id = Some(id);
        self
    }

    pub fn with_parent(mut self, parent: EventRef) -> Self {
        self.parent_event = Some(parent);
        self
    }

    pub fn with_action(mut self, action: &'static str) -> Self {
        self.action_name = Some(action);
        self
    }
}

/// Explicit 3-tier recording governance decoupled from `Serialize` derivations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum RecordingPolicy {
    /// No raw state or inputs are recorded (production default).
    #[default]
    Disabled = 0,
    /// Only static action names, origins, admissions, counts, and validated opaque correlation IDs.
    /// Safe for R3 sensitive sessions.
    MetadataOnly = 1,
    /// Full replayable state checkpoint and typed input envelopes.
    /// Restricted to allowlisted sessions under test/synthetic/authorized accounts.
    Replayable = 2,
}

/// Verification profile sharing the unified `RST4` wire container and `ReplaySession`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordingProfile {
    /// Low-overhead default: start checkpoint + envelopes + terminal state hash.
    #[default]
    Flight,
    /// Flight plus periodic state hashes every `digest_every` events to narrow divergence.
    Diagnostic { digest_every: NonZeroUsize },
    /// Strict independent historical oracle with per-step layered component witnesses.
    QaStrict,
}

impl RecordingProfile {
    pub const fn wire_code(self) -> u8 {
        match self {
            Self::Flight => 1,
            Self::Diagnostic { .. } => 2,
            Self::QaStrict => 3,
        }
    }
}

/// Reason a session ended cleanly or abnormally.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum EndReason {
    GracefulClose = 1,
    Cancelled = 2,
    DriverFault = 3,
    Revoked = 4,
    Dropped = 5,
}

/// Signed delta relative to the pre-step `Store::time_ms()`, or absolute fallback.
/// Preserves backward jumps (e.g. `100 -> 90 -> 105` yielding `Admission::TimeWentBack`)
/// and remains exact across rolling-window checkpoint promotion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeDeltaOrAbs {
    Delta(i64),
    Abs(u64),
}

impl TimeDeltaOrAbs {
    pub fn encode(base_store_time_ms: u64, input_time_ms: u64) -> Self {
        if input_time_ms >= base_store_time_ms {
            let diff = input_time_ms - base_store_time_ms;
            if diff <= i64::MAX as u64 {
                Self::Delta(diff as i64)
            } else {
                Self::Abs(input_time_ms)
            }
        } else {
            let diff = base_store_time_ms - input_time_ms;
            if diff <= i64::MAX as u64 {
                Self::Delta(-(diff as i64))
            } else {
                Self::Abs(input_time_ms)
            }
        }
    }

    pub fn resolve(self, base_store_time_ms: u64) -> Result<u64, FlightError> {
        match self {
            Self::Abs(v) => Ok(v),
            Self::Delta(d) if d >= 0 => base_store_time_ms
                .checked_add(d as u64)
                .ok_or(FlightError::IntegerOverflow("time_ms")),
            Self::Delta(d) => base_store_time_ms
                .checked_sub(d.unsigned_abs())
                .ok_or(FlightError::IntegerOverflow("time_ms")),
        }
    }
}

/// Payload inside each [`RecordEnvelope`]. Captures both `Store` inputs and
/// non-`Input` mutations (`Hub::retire_task`, `Hub::retire_tasks`) plus shutdown boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordEventPayload<I, R> {
    Input {
        time_ms: TimeDeltaOrAbs,
        input: Input<I, R>,
    },
    TaskRetired {
        id: TaskId,
    },
    TasksRetired,
    SessionEnded {
        reason: EndReason,
    },
}

/// Canonical event envelope addressed by strictly increasing `event_index`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordEnvelope<I, R> {
    pub event_index: u64,
    pub store_seq: u64,
    pub global_event_seq: u64,
    pub observed_ms: u64,
    pub origin: Origin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<OpaqueCorrelation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_event: Option<EventRef>,
    pub payload: RecordEventPayload<I, R>,
}

/// Layered per-step witness emitted under [`RecordingProfile::QaStrict`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepWitness {
    pub event_index: u64,
    pub store_seq: u64,
    pub admission: Admission,
    pub effects_hash: [u8; 32],
    pub facts_hash: [u8; 32],
    pub state_hash: [u8; 32],
    pub tasks_hash: [u8; 32],
    pub view_hash: [u8; 32],
    pub metrics_hash: [u8; 32],
}

/// Periodic state digest emitted under [`RecordingProfile::Diagnostic`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeriodicDigest {
    pub event_index: u64,
    pub store_seq: u64,
    pub state_hash: [u8; 32],
}

/// Safe metadata-only event emitted under [`RecordingPolicy::MetadataOnly`].
/// Never contains raw state, inputs, replies, arbitrary strings, or sensitive work payloads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataEvent {
    pub event_index: u64,
    pub store_seq: u64,
    pub global_event_seq: u64,
    pub observed_ms: u64,
    pub origin: Origin,
    pub action_name: Option<&'static str>,
    pub correlation_id: Option<OpaqueCorrelation>,
    pub parent_event: Option<EventRef>,
    pub input_kind: &'static str,
    pub admission: Option<Admission>,
    pub runs: usize,
    pub cancels: usize,
    pub notifications: usize,
    pub facts: usize,
    pub metrics: usize,
    pub pending: usize,
    pub draining: usize,
}

/// Orthogonal verification dimension 1: cryptographic & deterministic integrity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Integrity {
    Verified,
    Mismatch(Divergence),
    MissingWitness,
    Invalid(String),
}

/// Orthogonal verification dimension 2: continuity of the single window.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Continuity {
    Complete,
    PrefixEvicted { evicted_events: u64 },
    Truncated,
}

/// Orthogonal verification dimension 3: business/task lifecycle completion state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Completion {
    Idle,
    Active,
    Draining,
    Interrupted,
    Ended(EndReason),
}

/// Build and deployment metadata recorded in the `RST4` header.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TapeMeta {
    pub dto_version: u32,
    pub app_version: String,
    pub git_sha: String,
    pub rust_state_rev: String,
}

/// Protective limits and page sizing for [`FlightLog`].
#[derive(Clone, Debug)]
pub struct FlightConfig {
    /// Target uncompressed active page size before sealing into a cold chunk (default 16 KiB).
    pub page_bytes: usize,
    /// Maximum single serialized envelope size before rejecting and truncating the window.
    pub max_frame_bytes: usize,
    /// Maximum resident compressed+active bytes per session before rolling the window forward.
    pub max_session_bytes: usize,
    /// Compatible retained uncompressed byte bound (aligned below [`ReplayLimits::max_uncompressed_bytes`]).
    pub max_retained_uncompressed_bytes: usize,
    /// Compatible retained event count bound (aligned below [`ReplayLimits::max_events`]).
    pub max_retained_events: usize,
    /// Maximum retained checkpoints registered via `mark_checkpoint` (`0` disables anchors).
    pub max_anchors: usize,
    /// Raw DEFLATE compression level (1..=10; default 1 for lowest latency).
    pub compression_level: u8,
    /// Optional shared monotonic sequence generator for multi-session bundles.
    pub global_sequence: Option<Arc<AtomicU64>>,
}

impl FlightConfig {
    pub fn native_default() -> Self {
        Self {
            page_bytes: 16 * 1024,
            max_frame_bytes: 4 * 1024 * 1024,
            max_session_bytes: 16 * 1024 * 1024,
            max_retained_uncompressed_bytes: 64 * 1024 * 1024,
            max_retained_events: 250_000,
            max_anchors: 64,
            compression_level: 1,
            global_sequence: None,
        }
    }

    pub fn wasm_default() -> Self {
        Self {
            page_bytes: 16 * 1024,
            max_frame_bytes: 1024 * 1024,
            max_session_bytes: 4 * 1024 * 1024,
            max_retained_uncompressed_bytes: 16 * 1024 * 1024,
            max_retained_events: 50_000,
            max_anchors: 32,
            compression_level: 1,
            global_sequence: None,
        }
    }

    pub fn with_global_sequence(mut self, seq: Arc<AtomicU64>) -> Self {
        self.global_sequence = Some(seq);
        self
    }
}

impl Default for FlightConfig {
    fn default() -> Self {
        #[cfg(target_arch = "wasm32")]
        {
            Self::wasm_default()
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            Self::native_default()
        }
    }
}

/// Live telemetry counters for tuning recording budgets in internal builds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordingStats {
    pub session_instance_id: u64,
    pub policy: RecordingPolicy,
    pub total_events: u64,
    pub retained_events: u64,
    pub evicted_prefix_events: u64,
    pub sealed_chunks: usize,
    pub active_page_bytes: usize,
    pub resident_bytes: usize,
    pub dropped_frames: u64,
    pub anchors: usize,
    pub continuity: ContinuityTag,
}

/// Compact tag mirror of [`Continuity`] suitable for stats telemetry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum ContinuityTag {
    #[default]
    Complete = 0,
    PrefixEvicted = 1,
    Truncated = 2,
}

impl From<Continuity> for ContinuityTag {
    fn from(c: Continuity) -> Self {
        match c {
            Continuity::Complete => Self::Complete,
            Continuity::PrefixEvicted { .. } => Self::PrefixEvicted,
            Continuity::Truncated => Self::Truncated,
        }
    }
}

/// Defensive bounds enforced on untrusted external `.rst4` / `.rsbundle` imports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayLimits {
    pub max_import_bytes: usize,
    pub max_header_bytes: usize,
    pub max_uncompressed_bytes: usize,
    pub max_chunk_uncompressed_bytes: usize,
    pub max_events: usize,
    pub max_bundle_sessions: usize,
    pub max_checkpoint_bytes: usize,
    pub max_cached_checkpoints: usize,
    pub checkpoint_stride: usize,
}

impl ReplayLimits {
    pub const fn native_default() -> Self {
        Self {
            max_import_bytes: 32 * 1024 * 1024,
            max_header_bytes: 1024 * 1024,
            max_uncompressed_bytes: 128 * 1024 * 1024,
            max_chunk_uncompressed_bytes: 8 * 1024 * 1024,
            max_events: 500_000,
            max_bundle_sessions: 256,
            max_checkpoint_bytes: 32 * 1024 * 1024,
            max_cached_checkpoints: 64,
            checkpoint_stride: 32,
        }
    }

    pub const fn wasm_default() -> Self {
        Self {
            max_import_bytes: 8 * 1024 * 1024,
            max_header_bytes: 512 * 1024,
            max_uncompressed_bytes: 32 * 1024 * 1024,
            max_chunk_uncompressed_bytes: 2 * 1024 * 1024,
            max_events: 100_000,
            max_bundle_sessions: 128,
            max_checkpoint_bytes: 8 * 1024 * 1024,
            max_cached_checkpoints: 24,
            checkpoint_stride: 32,
        }
    }
}

impl Default for ReplayLimits {
    fn default() -> Self {
        #[cfg(target_arch = "wasm32")]
        {
            Self::wasm_default()
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            Self::native_default()
        }
    }
}

/// Errors produced by flight recording, wire encoding/decoding, and replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlightError {
    Disabled,
    Revoked,
    PolicyRejected(&'static str),
    Encoding(&'static str),
    Decoding(&'static str),
    Decompression(&'static str),
    BudgetExceeded(&'static str),
    InvalidFormat(&'static str),
    ChecksumMismatch(&'static str),
    SchemaMismatch { expected: String, actual: String },
    CheckpointInvalid(String),
    AnchorNotFound(u64),
    AnchorEvicted(u64),
    CursorOutOfBounds { cursor: usize, max: usize },
    IntegerOverflow(&'static str),
    Divergence(Divergence),
    Closed,
}

impl fmt::Display for FlightError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => f.write_str("flight recording is disabled"),
            Self::Revoked => f.write_str("flight recording authorization revoked"),
            Self::PolicyRejected(msg) => write!(f, "recording policy rejected: {msg}"),
            Self::Encoding(ctx) => write!(f, "recording encoding failed at {ctx}"),
            Self::Decoding(ctx) => write!(f, "recording decoding failed at {ctx}"),
            Self::Decompression(ctx) => write!(f, "recording decompression failed at {ctx}"),
            Self::BudgetExceeded(ctx) => write!(f, "recording budget exceeded: {ctx}"),
            Self::InvalidFormat(msg) => write!(f, "invalid recording format: {msg}"),
            Self::ChecksumMismatch(ctx) => write!(f, "checksum mismatch in {ctx}"),
            Self::SchemaMismatch { expected, actual } => {
                write!(f, "schema mismatch: expected {expected}, got {actual}")
            }
            Self::CheckpointInvalid(path) => write!(f, "invalid checkpoint invariant: {path}"),
            Self::AnchorNotFound(id) => write!(f, "checkpoint anchor {id} not found"),
            Self::AnchorEvicted(id) => write!(f, "checkpoint anchor {id} was evicted"),
            Self::CursorOutOfBounds { cursor, max } => {
                write!(f, "replay cursor {cursor} out of bounds (max {max})")
            }
            Self::IntegerOverflow(ctx) => write!(f, "integer overflow at {ctx}"),
            Self::Divergence(d) => write!(f, "replay divergence: {d}"),
            Self::Closed => f.write_str("session closed"),
        }
    }
}

impl std::error::Error for FlightError {}

impl From<Divergence> for FlightError {
    fn from(d: Divergence) -> Self {
        Self::Divergence(d)
    }
}

/// Bounded `io::Write` adapter rejecting oversized frames BEFORE allocation grows past `limit`.
pub(crate) struct BoundedWriter<'a> {
    buf: &'a mut Vec<u8>,
    limit: usize,
    written: usize,
}

impl<'a> BoundedWriter<'a> {
    pub(crate) fn new(buf: &'a mut Vec<u8>, limit: usize) -> Self {
        Self {
            buf,
            limit,
            written: 0,
        }
    }

    pub(crate) fn written(&self) -> usize {
        self.written
    }
}

impl std::io::Write for BoundedWriter<'_> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let Some(next) = self.written.checked_add(data.len()) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "frame size overflow",
            ));
        };
        if next > self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "frame budget exceeded",
            ));
        }
        self.buf.extend_from_slice(data);
        self.written = next;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn encode_cbor<T: Serialize>(
    value: &T,
    ctx: &'static str,
) -> Result<Vec<u8>, FlightError> {
    let mut buf = Vec::new();
    ciborium::ser::into_writer(value, &mut buf).map_err(|_| FlightError::Encoding(ctx))?;
    Ok(buf)
}

pub(crate) fn encode_cbor_bounded<T: Serialize>(
    value: &T,
    out: &mut Vec<u8>,
    limit: usize,
    ctx: &'static str,
) -> Result<usize, FlightError> {
    let mut writer = BoundedWriter::new(out, limit);
    ciborium::ser::into_writer(value, &mut writer).map_err(|_| FlightError::Encoding(ctx))?;
    Ok(writer.written())
}

pub(crate) fn decode_cbor<T: DeserializeOwned>(
    bytes: &[u8],
    ctx: &'static str,
) -> Result<T, FlightError> {
    let mut cursor = Cursor::new(bytes);
    let value: T =
        ciborium::de::from_reader(&mut cursor).map_err(|_| FlightError::Decoding(ctx))?;
    if cursor.position() != bytes.len() as u64 {
        return Err(FlightError::InvalidFormat("trailing bytes in CBOR item"));
    }
    Ok(value)
}

pub(crate) fn compress_raw_deflate(raw: &[u8], level: u8) -> Vec<u8> {
    miniz_oxide::deflate::compress_to_vec(raw, level.clamp(1, 10))
}

/// Strictly bounded Raw DEFLATE decompression requiring:
/// 1. Total output `<= max_bytes` (anti-zip-bomb),
/// 2. Complete single DEFLATE stream (`MZStatus::StreamEnd`),
/// 3. Exact consumption of ALL compressed input bytes (zero trailing garbage).
pub(crate) fn decompress_raw_deflate(
    compressed: &[u8],
    max_bytes: usize,
    ctx: &'static str,
) -> Result<Vec<u8>, FlightError> {
    let mut state = InflateState::new_boxed(DataFormat::Raw);
    let mut out = Vec::new();
    let mut in_pos = 0usize;
    let mut chunk_buf = vec![0u8; 8192];

    loop {
        let res = inflate(
            &mut state,
            &compressed[in_pos..],
            &mut chunk_buf,
            MZFlush::None,
        );
        in_pos = in_pos
            .checked_add(res.bytes_consumed)
            .ok_or(FlightError::IntegerOverflow("inflate_in"))?;
        if res.bytes_written > 0 {
            let next_len = out
                .len()
                .checked_add(res.bytes_written)
                .ok_or(FlightError::BudgetExceeded(ctx))?;
            if next_len > max_bytes {
                return Err(FlightError::BudgetExceeded(ctx));
            }
            out.extend_from_slice(&chunk_buf[..res.bytes_written]);
        }
        match res.status {
            Ok(MZStatus::StreamEnd) => {
                if in_pos != compressed.len() {
                    return Err(FlightError::InvalidFormat(
                        "trailing garbage after Raw DEFLATE stream",
                    ));
                }
                return Ok(out);
            }
            Ok(MZStatus::Ok) => {
                if res.bytes_consumed == 0 && res.bytes_written == 0 {
                    return Err(FlightError::Decompression(ctx));
                }
            }
            Ok(MZStatus::NeedDict) | Err(_) => {
                return Err(FlightError::Decompression(ctx));
            }
        }
    }
}

pub(crate) fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

pub(crate) fn hash_cbor<T: Serialize>(
    value: &T,
    ctx: &'static str,
) -> Result<[u8; 32], FlightError> {
    let bytes = encode_cbor(value, ctx)?;
    Ok(sha256(&bytes))
}

#[derive(Serialize)]
struct TasksSnapshot<'a, E> {
    seq: u64,
    time_ms: u64,
    last: TaskId,
    active: &'a std::collections::BTreeSet<TaskId>,
    draining: &'a std::collections::BTreeSet<TaskId>,
    expected_len: usize,
    expected: Vec<(TaskId, &'a E)>,
}

pub(crate) fn hash_store_tasks<S: FlightRecordable>(
    store: &Store<S>,
) -> Result<[u8; 32], FlightError> {
    let expected: Vec<(TaskId, &S::ExpectedReply)> = store
        .pending()
        .iter()
        .filter_map(|id| store.expected(*id).map(|exp| (*id, exp)))
        .collect();
    let snap = TasksSnapshot {
        seq: store.sequence(),
        time_ms: store.time_ms(),
        last: store.last_task_id(),
        active: store.pending(),
        draining: store.draining(),
        expected_len: expected.len(),
        expected,
    };
    hash_cbor(&snap, "store.tasks")
}

pub(crate) fn hash_store_canonical<S: FlightRecordable>(
    store: &Store<S>,
) -> Result<[u8; 32], FlightError> {
    hash_cbor(store, "store.canonical")
}
