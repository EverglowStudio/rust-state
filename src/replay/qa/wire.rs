//! All framing integers are big-endian u64 except format (u32), profile,
//! digest version and mode (one byte each). A segment holds one hashed
//! checkpoint followed by a nonempty sequence of hashed frames. An empty
//! recording has a single checkpoint. No handles are serialized.
use super::{
    Divergence, Feature, Location, Mismatch, QaLimits, QaMode, QaTape,
    canonical::{PROFILE, SHA256, digest},
};
use std::{collections::VecDeque, marker::PhantomData};

const FORMAT: u32 = 3;
const MAGIC: &[u8; 4] = b"RSTA";
const FIXED: usize = 4 + 4 + 3 + 8 + 8 + 8;

pub(super) struct Block {
    pub bytes: Vec<u8>,
    pub hash: [u8; 32],
}

impl Block {
    pub fn checkpoint(bytes: Vec<u8>) -> Self {
        let hash = digest(&bytes);
        Self { bytes, hash }
    }

    pub fn size(&self) -> usize {
        Self::encoded_size(self.bytes.len())
    }

    pub fn encoded_size(payload_len: usize) -> usize {
        8 + 32 + payload_len
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.bytes.len() as u64).to_be_bytes());
        out.extend_from_slice(&self.hash);
        out.extend_from_slice(&self.bytes);
    }
}

pub(super) struct Segment {
    pub checkpoint: Block,
    pub frames: Vec<Block>,
}

impl Segment {
    pub fn size(&self) -> usize {
        self.checkpoint.size() + 8 + self.frames.iter().map(Block::size).sum::<usize>()
    }
}

struct Reader<'a> {
    remaining: &'a [u8],
    at: Location,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], Divergence> {
        let (head, tail) = self
            .remaining
            .split_at_checked(len)
            .ok_or_else(|| self.at.error(Mismatch::Incomplete, "bytes"))?;
        self.remaining = tail;
        Ok(head)
    }

    fn number(&mut self) -> Result<u64, Divergence> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn length(&mut self) -> Result<usize, Divergence> {
        usize::try_from(self.number()?).map_err(|_| self.at.error(Mismatch::Incomplete, "length"))
    }

    fn block(&mut self) -> Result<Block, Divergence> {
        let len = self.length()?;
        let hash = self.take(32)?.try_into().unwrap();
        let bytes = self.take(len)?.to_vec();
        Ok(Block { bytes, hash })
    }
}

impl<S: Feature> QaTape<S> {
    pub(super) fn header_size() -> usize {
        FIXED + S::SCHEMA.len()
    }

    /// Includes the header, all framing, checkpoint bytes and digests.
    pub fn byte_len(&self) -> usize {
        self.size
    }

    pub fn steps(&self) -> usize {
        (self.end - self.start) as usize
    }

    pub fn checkpoints(&self) -> usize {
        self.segments.len()
    }

    pub fn checkpoint_seq(&self) -> u64 {
        self.start
    }

    pub fn mode(&self) -> QaMode {
        self.mode
    }

    /// Raw synthetic QA data. Never log or persist private production inputs.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.size);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&FORMAT.to_be_bytes());
        out.extend_from_slice(&[PROFILE, SHA256, self.mode as u8]);
        out.extend_from_slice(&(S::SCHEMA.len() as u64).to_be_bytes());
        out.extend_from_slice(S::SCHEMA.as_bytes());
        out.extend_from_slice(&self.start.to_be_bytes());
        out.extend_from_slice(&self.end.to_be_bytes());
        for segment in &self.segments {
            segment.checkpoint.write(&mut out);
            out.extend_from_slice(&(segment.frames.len() as u64).to_be_bytes());
            for frame in &segment.frames {
                frame.write(&mut out);
            }
        }
        debug_assert_eq!(out.len(), self.size);
        out
    }

    /// Parse only the envelope. Reject unsupported rules and malformed windows
    /// before deserializing application values or running any feature code.
    pub fn from_bytes(input: &[u8], limits: QaLimits) -> Result<Self, Divergence> {
        let at = Location {
            schema: S::SCHEMA,
            phase: "header",
            seq: 0,
        };
        let mut r = Reader {
            remaining: input,
            at,
        };
        if input.len() > limits.bytes.get() {
            return Err(at.error(Mismatch::Budget, "bytes"));
        }
        if r.take(4)? != MAGIC || r.take(4)? != FORMAT.to_be_bytes() {
            return Err(at.error(Mismatch::Format, "format"));
        }
        if r.take(2)? != [PROFILE, SHA256] {
            return Err(at.error(Mismatch::Format, "encoding"));
        }
        let mode = match r.take(1)?[0] {
            1 => QaMode::Full,
            2 => QaMode::Compact,
            _ => return Err(at.error(Mismatch::Format, "mode")),
        };
        let len = r.length()?;
        if r.take(len)? != S::SCHEMA.as_bytes() {
            return Err(at.error(Mismatch::Schema, "schema"));
        }
        let start = r.number()?;
        let end = r.number()?;
        let steps = end
            .checked_sub(start)
            .ok_or_else(|| at.error(Mismatch::Incomplete, "end_seq"))?;
        if steps > limits.frames.get() as u64 {
            return Err(at.error(Mismatch::Budget, "frames"));
        }
        let mut segments = VecDeque::new();
        r.at.seq = start;
        while !r.remaining.is_empty() {
            let checkpoint = r.block()?;
            if checkpoint.hash != digest(&checkpoint.bytes) {
                return Err(r.at.error(Mismatch::Checkpoint, "checkpoint.digest"));
            }
            let count = r.length()?;
            if count as u64 > end - r.at.seq || (count == 0 && (steps != 0 || !segments.is_empty()))
            {
                return Err(r.at.error(Mismatch::Incomplete, "frames"));
            }
            if count > limits.checkpoint_every.get() {
                return Err(r.at.error(Mismatch::Budget, "checkpoint_every"));
            }
            let mut frames = Vec::new();
            for _ in 0..count {
                r.at.seq += 1;
                frames.push(r.block()?);
            }
            segments.push_back(Segment { checkpoint, frames });
        }
        if segments.is_empty() || r.at.seq != end {
            return Err(r.at.error(Mismatch::Incomplete, "end_seq"));
        }
        Ok(Self {
            start,
            end,
            mode,
            size: input.len(),
            segments,
            marker: PhantomData,
        })
    }
}
