//! `RST4` versioned single-continuous-window binary wire tape container.
//!
//! Layout:
//! - Fixed 16-byte prefix: `b"RST4"` (4) | version=4 (1) | profile (1) | codec=1 (1) |
//!   compression=1 (1) | digest_alg=1 (1) | flags=0 (2) | reserved=0 (1) | header_len (4 BE)
//! - Header CBOR (`header_len` bytes)
//! - `header_crc32` (4 BE, covers prefix + header CBOR)
//! - Payload (covered by trailing `payload_crc32`):
//!   - `checkpoint_compressed`
//!   - `chunks_compressed[0..N]` (each Raw DEFLATE of length-prefixed CBOR `RecordEnvelope`s)
//!   - `witnesses_compressed` (Raw DEFLATE of `Vec<StepWitness>`, empty unless `QaStrict`)
//!   - `periodic_digests_compressed` (Raw DEFLATE of `Vec<PeriodicDigest>`, empty unless `Diagnostic`)
//! - `payload_crc32` (4 BE)

use super::{
    Completion, Continuity, FlightError, RecordingProfile, ReplayLimits, TapeMeta, crc32,
    decode_cbor, encode_cbor,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const MAGIC: &[u8; 4] = b"RST4";
pub const FORMAT_VERSION: u8 = 4;
pub const CODEC_DIRECT_CBOR: u8 = 1;
pub const COMPRESSION_RAW_DEFLATE: u8 = 1;
pub const DIGEST_SHA256: u8 = 1;
const PREFIX_LEN: usize = 16;

/// Directory entry describing one independently Raw-DEFLATE-compressed cold chunk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkDirectoryEntry {
    pub first_event_index: u64,
    pub last_event_index: u64,
    pub event_count: u64,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
}

/// Self-describing CBOR header for an `RST4` single continuous window.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireHeader {
    pub schema: String,
    pub meta: TapeMeta,
    pub profile: u8,
    pub session_instance_id: u64,
    /// Event index at `start_checkpoint` (`0` for fresh store, or evicted/anchor boundary).
    pub window_start_event_index: u64,
    /// First recorded event index in this window (`window_start_event_index + 1` when non-empty).
    pub first_event_index: u64,
    /// Last recorded event index in this window (`window_start_event_index` when empty).
    pub last_event_index: u64,
    pub event_count: u64,
    pub evicted_prefix_events: u64,
    pub continuity: Continuity,
    pub completion: Completion,
    pub start_time_ms: u64,
    pub total_uncompressed_bytes: u64,
    pub checkpoint_compressed_len: u32,
    pub checkpoint_uncompressed_len: u32,
    pub chunk_directory: Vec<ChunkDirectoryEntry>,
    pub witnesses_compressed_len: u32,
    pub witnesses_uncompressed_len: u32,
    pub periodic_digests_compressed_len: u32,
    pub periodic_digests_uncompressed_len: u32,
    /// Canonical SHA-256 of terminal `Store<S>`. MUST be `None` when `continuity == Truncated`.
    pub end_state_hash: Option<[u8; 32]>,
}

/// Immutable single-continuous-window `RST4` wire tape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireTape {
    pub header: WireHeader,
    pub checkpoint_compressed: Arc<[u8]>,
    pub chunks_compressed: Vec<Arc<[u8]>>,
    pub witnesses_compressed: Arc<[u8]>,
    pub periodic_digests_compressed: Arc<[u8]>,
}

impl WireTape {
    /// Shared mandatory structural, profile-sidecar, contiguity, and allocation-limit
    /// validation enforced on BOTH `from_bytes` AND typed `ReplaySession::verify*` calls.
    pub fn validate(&self, limits: &ReplayLimits) -> Result<(), FlightError> {
        let h = &self.header;
        if !(1..=3).contains(&h.profile) {
            return Err(FlightError::InvalidFormat("unknown profile"));
        }
        // Reject incompatible sidecars per profile.
        if h.profile == RecordingProfile::Flight.wire_code()
            && (!self.witnesses_compressed.is_empty()
                || h.witnesses_compressed_len != 0
                || h.witnesses_uncompressed_len != 0
                || !self.periodic_digests_compressed.is_empty()
                || h.periodic_digests_compressed_len != 0
                || h.periodic_digests_uncompressed_len != 0)
        {
            return Err(FlightError::InvalidFormat(
                "Flight tape must not contain witnesses or periodic digests",
            ));
        }
        if h.profile
            == (RecordingProfile::Diagnostic {
                digest_every: std::num::NonZeroUsize::new(1).unwrap(),
            })
            .wire_code()
            && (!self.witnesses_compressed.is_empty()
                || h.witnesses_compressed_len != 0
                || h.witnesses_uncompressed_len != 0)
        {
            return Err(FlightError::InvalidFormat(
                "Diagnostic tape must not contain strict witnesses",
            ));
        }
        if h.profile == RecordingProfile::QaStrict.wire_code()
            && (!self.periodic_digests_compressed.is_empty()
                || h.periodic_digests_compressed_len != 0
                || h.periodic_digests_uncompressed_len != 0)
        {
            return Err(FlightError::InvalidFormat(
                "QaStrict tape must not contain periodic digests",
            ));
        }

        if h.continuity == Continuity::Truncated && h.end_state_hash.is_some() {
            return Err(FlightError::InvalidFormat(
                "truncated tape cannot carry end_state_hash",
            ));
        }
        if h.event_count > limits.max_events as u64 {
            return Err(FlightError::BudgetExceeded("max_events"));
        }

        if self.checkpoint_compressed.len() != h.checkpoint_compressed_len as usize {
            return Err(FlightError::InvalidFormat(
                "checkpoint compressed length mismatch",
            ));
        }
        if self.chunks_compressed.len() != h.chunk_directory.len() {
            return Err(FlightError::InvalidFormat(
                "chunk directory length mismatch",
            ));
        }
        if self.witnesses_compressed.len() != h.witnesses_compressed_len as usize {
            return Err(FlightError::InvalidFormat(
                "witnesses compressed length mismatch",
            ));
        }
        if self.periodic_digests_compressed.len() != h.periodic_digests_compressed_len as usize {
            return Err(FlightError::InvalidFormat(
                "periodic_digests compressed length mismatch",
            ));
        }
        if self.witnesses_compressed.is_empty() && h.witnesses_uncompressed_len != 0 {
            return Err(FlightError::InvalidFormat(
                "empty witnesses with nonzero uncompressed len",
            ));
        }
        if self.periodic_digests_compressed.is_empty() && h.periodic_digests_uncompressed_len != 0 {
            return Err(FlightError::InvalidFormat(
                "empty periodic_digests with nonzero uncompressed len",
            ));
        }

        // Validate single continuous window coordinates and chunk contiguity.
        if h.event_count == 0 {
            if !h.chunk_directory.is_empty()
                || h.first_event_index != h.window_start_event_index
                || h.last_event_index != h.window_start_event_index
            {
                return Err(FlightError::InvalidFormat("inconsistent empty window"));
            }
        } else {
            let expected_first = h
                .window_start_event_index
                .checked_add(1)
                .ok_or(FlightError::IntegerOverflow("first_event_index"))?;
            let expected_last = h
                .window_start_event_index
                .checked_add(h.event_count)
                .ok_or(FlightError::IntegerOverflow("last_event_index"))?;
            if h.first_event_index != expected_first || h.last_event_index != expected_last {
                return Err(FlightError::InvalidFormat("non-contiguous window bounds"));
            }
        }

        // Validate anti-zip-bomb uncompressed limits before any decompression.
        let mut total_uncompressed: usize = 0;
        let add_uncompressed =
            |acc: &mut usize, len: u32, limit: usize| -> Result<(), FlightError> {
                let n = usize::try_from(len)
                    .map_err(|_| FlightError::BudgetExceeded("uncompressed"))?;
                if n > limit {
                    return Err(FlightError::BudgetExceeded("uncompressed_chunk"));
                }
                *acc = acc
                    .checked_add(n)
                    .ok_or(FlightError::BudgetExceeded("uncompressed_total"))?;
                if *acc > limits.max_uncompressed_bytes {
                    return Err(FlightError::BudgetExceeded("uncompressed_total"));
                }
                Ok(())
            };

        add_uncompressed(
            &mut total_uncompressed,
            h.checkpoint_uncompressed_len,
            limits.max_uncompressed_bytes,
        )?;

        let mut next_event_index = h
            .window_start_event_index
            .checked_add(1)
            .ok_or(FlightError::IntegerOverflow("chunk.first_event_index"))?;
        let mut counted_events: u64 = 0;
        for (entry, chunk) in h.chunk_directory.iter().zip(&self.chunks_compressed) {
            if chunk.len() != entry.compressed_len as usize {
                return Err(FlightError::InvalidFormat(
                    "chunk compressed length mismatch",
                ));
            }
            if entry.event_count == 0 {
                return Err(FlightError::InvalidFormat("empty chunk entry"));
            }
            if entry.first_event_index != next_event_index {
                return Err(FlightError::InvalidFormat("gap in chunk directory"));
            }
            let expected_chunk_last = entry
                .first_event_index
                .checked_add(entry.event_count - 1)
                .ok_or(FlightError::IntegerOverflow("chunk.last_event_index"))?;
            if entry.last_event_index != expected_chunk_last {
                return Err(FlightError::InvalidFormat("bad chunk event bounds"));
            }
            next_event_index = entry
                .last_event_index
                .checked_add(1)
                .ok_or(FlightError::IntegerOverflow("chunk.next_event_index"))?;
            counted_events = counted_events
                .checked_add(entry.event_count)
                .ok_or(FlightError::IntegerOverflow("chunk.event_count"))?;
            add_uncompressed(
                &mut total_uncompressed,
                entry.uncompressed_len,
                limits.max_chunk_uncompressed_bytes,
            )?;
        }
        if counted_events != h.event_count {
            return Err(FlightError::InvalidFormat("chunk event_count sum mismatch"));
        }

        add_uncompressed(
            &mut total_uncompressed,
            h.witnesses_uncompressed_len,
            limits.max_uncompressed_bytes,
        )?;
        add_uncompressed(
            &mut total_uncompressed,
            h.periodic_digests_uncompressed_len,
            limits.max_uncompressed_bytes,
        )?;
        Ok(())
    }

    /// Serialize directly into the `RST4` binary format without re-compressing cold chunks.
    pub fn to_bytes(&self) -> Result<Vec<u8>, FlightError> {
        if self.header.continuity == Continuity::Truncated && self.header.end_state_hash.is_some() {
            return Err(FlightError::InvalidFormat(
                "truncated tape cannot carry end_state_hash",
            ));
        }
        if self.chunks_compressed.len() != self.header.chunk_directory.len() {
            return Err(FlightError::InvalidFormat(
                "chunk directory length mismatch",
            ));
        }

        let header_bytes = encode_cbor(&self.header, "wire.header")?;
        let header_len = u32::try_from(header_bytes.len())
            .map_err(|_| FlightError::IntegerOverflow("header_len"))?;

        let payload_len = self
            .checkpoint_compressed
            .len()
            .checked_add(
                self.chunks_compressed
                    .iter()
                    .try_fold(0usize, |acc, c| acc.checked_add(c.len()))
                    .ok_or(FlightError::IntegerOverflow("chunks_len"))?,
            )
            .and_then(|n| n.checked_add(self.witnesses_compressed.len()))
            .and_then(|n| n.checked_add(self.periodic_digests_compressed.len()))
            .ok_or(FlightError::IntegerOverflow("payload_len"))?;

        let total_len = PREFIX_LEN
            .checked_add(header_bytes.len())
            .and_then(|n| n.checked_add(4))
            .and_then(|n| n.checked_add(payload_len))
            .and_then(|n| n.checked_add(4))
            .ok_or(FlightError::IntegerOverflow("wire_len"))?;

        let mut out = Vec::with_capacity(total_len);
        out.extend_from_slice(MAGIC);
        out.push(FORMAT_VERSION);
        out.push(self.header.profile);
        out.push(CODEC_DIRECT_CBOR);
        out.push(COMPRESSION_RAW_DEFLATE);
        out.push(DIGEST_SHA256);
        out.extend_from_slice(&0u16.to_be_bytes());
        out.push(0u8);
        out.extend_from_slice(&header_len.to_be_bytes());
        out.extend_from_slice(&header_bytes);

        let header_crc = crc32(&out);
        out.extend_from_slice(&header_crc.to_be_bytes());

        let payload_start = out.len();
        out.extend_from_slice(&self.checkpoint_compressed);
        for chunk in &self.chunks_compressed {
            out.extend_from_slice(chunk);
        }
        out.extend_from_slice(&self.witnesses_compressed);
        out.extend_from_slice(&self.periodic_digests_compressed);

        let payload_crc = crc32(&out[payload_start..]);
        out.extend_from_slice(&payload_crc.to_be_bytes());
        debug_assert_eq!(out.len(), total_len);
        Ok(out)
    }

    /// Parse and validate the `RST4` container envelope strictly before any decompression
    /// or domain deserialization.
    pub fn from_bytes(bytes: &[u8], limits: &ReplayLimits) -> Result<Self, FlightError> {
        if bytes.len() > limits.max_import_bytes {
            return Err(FlightError::BudgetExceeded("import_bytes"));
        }
        if bytes.len() < PREFIX_LEN + 8 {
            return Err(FlightError::InvalidFormat(
                "input shorter than RST4 framing",
            ));
        }
        if &bytes[0..4] != MAGIC {
            return Err(FlightError::InvalidFormat("magic mismatch"));
        }
        if bytes[4] != FORMAT_VERSION {
            return Err(FlightError::InvalidFormat("unsupported format version"));
        }
        let profile = bytes[5];
        if !(1..=3).contains(&profile) {
            return Err(FlightError::InvalidFormat("unknown profile"));
        }
        if bytes[6] != CODEC_DIRECT_CBOR {
            return Err(FlightError::InvalidFormat("unsupported codec"));
        }
        if bytes[7] != COMPRESSION_RAW_DEFLATE {
            return Err(FlightError::InvalidFormat("unsupported compression"));
        }
        if bytes[8] != DIGEST_SHA256 {
            return Err(FlightError::InvalidFormat("unsupported digest algorithm"));
        }
        let flags = u16::from_be_bytes([bytes[9], bytes[10]]);
        if flags != 0 || bytes[11] != 0 {
            return Err(FlightError::InvalidFormat("unsupported header flags"));
        }
        let header_len = u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]) as usize;
        if header_len == 0 || header_len > limits.max_header_bytes {
            return Err(FlightError::BudgetExceeded("header_bytes"));
        }

        let header_end = PREFIX_LEN
            .checked_add(header_len)
            .ok_or(FlightError::IntegerOverflow("header_end"))?;
        let header_crc_end = header_end
            .checked_add(4)
            .ok_or(FlightError::IntegerOverflow("header_crc_end"))?;
        if bytes.len() < header_crc_end + 4 {
            return Err(FlightError::InvalidFormat("truncated header or trailer"));
        }

        let expected_header_crc = u32::from_be_bytes([
            bytes[header_end],
            bytes[header_end + 1],
            bytes[header_end + 2],
            bytes[header_end + 3],
        ]);
        let actual_header_crc = crc32(&bytes[0..header_end]);
        if actual_header_crc != expected_header_crc {
            return Err(FlightError::ChecksumMismatch("header_crc32"));
        }

        let payload_start = header_crc_end;
        let payload_end = bytes.len() - 4;
        let expected_payload_crc = u32::from_be_bytes([
            bytes[payload_end],
            bytes[payload_end + 1],
            bytes[payload_end + 2],
            bytes[payload_end + 3],
        ]);
        let actual_payload_crc = crc32(&bytes[payload_start..payload_end]);
        if actual_payload_crc != expected_payload_crc {
            return Err(FlightError::ChecksumMismatch("payload_crc32"));
        }

        let header: WireHeader = decode_cbor(&bytes[PREFIX_LEN..header_end], "wire.header")?;
        if header.profile != profile {
            return Err(FlightError::InvalidFormat("header profile mismatch"));
        }

        let payload = &bytes[payload_start..payload_end];
        let mut pos = 0usize;
        let take = |pos: &mut usize, len: u32| -> Result<Arc<[u8]>, FlightError> {
            let n = usize::try_from(len).map_err(|_| FlightError::InvalidFormat("length"))?;
            let end = pos
                .checked_add(n)
                .ok_or(FlightError::IntegerOverflow("payload_slice"))?;
            if end > payload.len() {
                return Err(FlightError::InvalidFormat("truncated payload"));
            }
            let slice: Arc<[u8]> = Arc::from(&payload[*pos..end]);
            *pos = end;
            Ok(slice)
        };

        let checkpoint_compressed = take(&mut pos, header.checkpoint_compressed_len)?;
        let mut chunks_compressed = Vec::with_capacity(header.chunk_directory.len());
        for entry in &header.chunk_directory {
            chunks_compressed.push(take(&mut pos, entry.compressed_len)?);
        }
        let witnesses_compressed = take(&mut pos, header.witnesses_compressed_len)?;
        let periodic_digests_compressed = take(&mut pos, header.periodic_digests_compressed_len)?;

        if pos != payload.len() {
            return Err(FlightError::InvalidFormat("trailing bytes in payload"));
        }

        let tape = Self {
            header,
            checkpoint_compressed,
            chunks_compressed,
            witnesses_compressed,
            periodic_digests_compressed,
        };
        tape.validate(limits)?;
        Ok(tape)
    }
}
