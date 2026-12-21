//! Synthetic-data recording with exact encoded byte and frame budgets.
//! One writer handles explicit synthetic scripts and both runtime drivers.
mod canonical;
mod wire;

use super::{
    Check, Divergence, Feature, Frame, Input, Location, Mismatch, Store, TaskId, TransitionOf,
    check, verify_checkpoint, verify_end, verify_frame,
};
use canonical::{decode, digest, encode};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::VecDeque, fmt, marker::PhantomData, num::NonZeroUsize};
use wire::{Block, Segment};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum QaMode {
    Full = 1,
    Compact = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QaLimits {
    pub frames: NonZeroUsize,
    pub bytes: NonZeroUsize,
    /// Maximum number of frames between recording checkpoints.
    pub checkpoint_every: NonZeroUsize,
}

impl QaLimits {
    /// Start with a checkpoint every 16 frames. A smaller window or byte
    /// limit can create an earlier boundary. Override checkpoint_every to tune it.
    pub const fn new(frames: NonZeroUsize, bytes: NonZeroUsize) -> Self {
        Self {
            frames,
            bytes,
            checkpoint_every: NonZeroUsize::new(16).unwrap(),
        }
    }
}

/// A rolling v3 window. Only the retained checkpoints and frames are kept;
/// Compact frames never retain a copy of the post-step private state.
pub struct QaTape<S: Feature> {
    mode: QaMode,
    start: u64,
    end: u64,
    size: usize,
    segments: VecDeque<Segment>,
    marker: PhantomData<fn() -> S>,
}

impl<S: Feature> fmt::Debug for QaTape<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QaTape")
            .field("mode", &self.mode)
            .field("checkpoint_seq", &self.start)
            .field("steps", &self.steps())
            .field("bytes", &self.size)
            .finish_non_exhaustive()
    }
}

enum Boundary {
    Initial,
    Full { offset: usize },
    Compact(Vec<u8>),
}

impl<S: Feature> QaTape<S> {
    fn periodic(&self, limits: QaLimits) -> bool {
        self.segments.back().unwrap().frames.len() >= limits.checkpoint_every.get()
    }

    fn needs_room(&self, limits: QaLimits, frame_size: usize) -> bool {
        self.steps() >= limits.frames.get() || frame_size > limits.bytes.get() - self.size
    }

    fn append(
        &mut self,
        limits: QaLimits,
        at: Location,
        prior: Boundary,
        frame: Block,
    ) -> Result<(), Divergence> {
        // Establish the new boundary before discarding any previous frames.
        let needs_room = |tape: &Self| tape.needs_room(limits, frame.size());
        while self.segments.len() > 1 && needs_room(self) {
            self.evict();
        }
        if self.periodic(limits) || needs_room(self) {
            let checkpoint = match prior {
                Boundary::Initial => return Err(at.error(Mismatch::Budget, "frame.bytes")),
                Boundary::Full { offset } => {
                    let last = self.segments.back().unwrap().frames.last().unwrap();
                    last.bytes[offset..].to_vec()
                }
                Boundary::Compact(bytes) => bytes,
            };
            let segment = Segment {
                checkpoint: Block::checkpoint(checkpoint),
                frames: Vec::new(),
            };
            let overhead = Self::header_size() + segment.size();
            if overhead > limits.bytes.get() {
                return Err(at.error(Mismatch::Budget, "checkpoint.bytes"));
            }
            if frame.size() > limits.bytes.get() - overhead {
                return Err(at.error(Mismatch::Budget, "frame.bytes"));
            }
            self.size += segment.size();
            self.segments.push_back(segment);
            while self.size > limits.bytes.get() || needs_room(self) {
                self.evict();
            }
        }
        self.size += frame.size();
        self.segments.back_mut().unwrap().frames.push(frame);
        self.end = at.seq;
        Ok(())
    }

    fn evict(&mut self) {
        debug_assert!(self.segments.len() > 1);
        let old = self.segments.pop_front().unwrap();
        self.start += old.frames.len() as u64;
        self.size -= old.size();
    }
}

/// The only retained data between calls are the encoded segments. Prepare
/// Compact inputs before mutation so the exact frame size is known. Full
/// keeps the offset of the previous post-state in its final encoded frame.
/// A failure drops all segments and stays terminal.
pub(crate) struct Window<S: Feature> {
    limits: QaLimits,
    tape: Result<QaTape<S>, Divergence>,
    prior: Boundary,
    timed_input: Vec<u8>,
}

impl<S: Feature> Window<S> {
    pub(crate) fn new(store: &Store<S>, mode: QaMode, limits: QaLimits) -> Result<Self, Divergence>
    where
        Store<S>: Serialize,
    {
        verify_checkpoint(store)?;
        let at = Location::of(store);
        let checkpoint = encode(store).map_err(|_| at.error(Mismatch::Encoding, "checkpoint"))?;
        let segment = Segment {
            checkpoint: Block::checkpoint(checkpoint),
            frames: Vec::new(),
        };
        let size = QaTape::<S>::header_size() + segment.size();
        if size > limits.bytes.get() {
            return Err(at.error(Mismatch::Budget, "checkpoint.bytes"));
        }
        let tape = QaTape {
            mode,
            start: at.seq,
            end: at.seq,
            size,
            segments: VecDeque::from([segment]),
            marker: PhantomData,
        };
        Ok(Self {
            limits,
            tape: Ok(tape),
            prior: Boundary::Initial,
            timed_input: Vec::new(),
        })
    }

    pub(crate) fn prepare(
        &mut self,
        store: &Store<S>,
        time_ms: u64,
        input: &Input<S::Intent, S::Reply>,
    ) -> bool
    where
        Store<S>: Serialize,
        S::Intent: Serialize,
        S::Reply: Serialize,
    {
        let Ok(tape) = &self.tape else { return false };
        let mut at = Location::of(store);
        if at.seq == u64::MAX {
            self.tape = Err(at.error(Mismatch::Sequence(at.seq), "step.seq"));
            return false;
        }
        if tape.mode == QaMode::Compact {
            at.seq += 1;
            let Ok(bytes) = encode(&(time_ms, input)) else {
                self.tape = Err(at.error(Mismatch::Encoding, "input"));
                return false;
            };
            if tape.steps() > 0
                && (tape.periodic(self.limits)
                    || tape.needs_room(self.limits, Block::encoded_size(bytes.len())))
            {
                let Ok(checkpoint) = encode(store) else {
                    self.tape = Err(at.error(Mismatch::Encoding, "checkpoint"));
                    return false;
                };
                self.prior = Boundary::Compact(checkpoint);
            }
            self.timed_input = bytes;
        }
        true
    }

    pub(crate) fn append(
        &mut self,
        store: &Store<S>,
        step: &crate::Step<S::Work, S::Fact>,
        transition: &impl Serialize,
    ) where
        Store<S>: Serialize,
    {
        let Ok(tape) = &mut self.tape else { return };
        let prior = std::mem::replace(&mut self.prior, Boundary::Initial);
        let timed = std::mem::take(&mut self.timed_input);
        let at = Location::of(store);
        let capture = || {
            check(store, step, None).map_err(|path| at.error(Mismatch::State(at.seq), path))?;
            let (full, offset) = canonical::frame(transition, store)
                .map_err(|_| at.error(Mismatch::Encoding, "frame"))?;
            let hash = digest(&full);
            let bytes = match tape.mode {
                QaMode::Full => full,
                QaMode::Compact => timed,
            };
            tape.append(self.limits, at, prior, Block { bytes, hash })?;
            Ok(offset)
        };
        match capture() {
            Ok(offset) if tape.mode == QaMode::Full => self.prior = Boundary::Full { offset },
            Ok(_) => {}
            Err(error) => self.tape = Err(error),
        }
    }

    pub(crate) fn finish(self) -> Result<QaTape<S>, Divergence> {
        self.tape
    }
}

/// Explicit recording for synthetic, canonically serializable fixtures.
/// A failure permanently interrupts capture. Finish cannot return a prefix
/// disguised as a successful recording.
pub struct QaRecorder<S: Feature> {
    store: Store<S>,
    window: Window<S>,
}

impl<S: Feature> QaRecorder<S>
where
    Store<S>: Serialize,
    TransitionOf<S>: Serialize,
    S::Intent: Serialize,
    S::Reply: Serialize,
{
    pub fn new(initial: S, mode: QaMode, limits: QaLimits) -> Result<Self, Divergence> {
        Self::from_store(Store::new(initial), mode, limits)
    }

    pub fn from_store(store: Store<S>, mode: QaMode, limits: QaLimits) -> Result<Self, Divergence> {
        Ok(Self {
            window: Window::new(&store, mode, limits)?,
            store,
        })
    }

    pub fn store(&self) -> &Store<S> {
        &self.store
    }

    pub fn dispatch_at(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
    ) -> Result<TransitionOf<S>, Divergence> {
        if !self.window.prepare(&self.store, time_ms, &input) {
            return Err(self.window.tape.as_ref().unwrap_err().clone());
        }
        let tx = self.store.dispatch_at(time_ms, input);
        self.window.append(&self.store, &tx.step, &tx);
        self.window.tape.as_ref().map_err(Clone::clone)?;
        Ok(tx)
    }

    pub fn finish(self) -> Result<QaTape<S>, Divergence> {
        self.window.finish()
    }
}

type TimedInput<S> = (u64, Input<<S as Feature>::Intent, <S as Feature>::Reply>);

impl<S: Feature + PartialEq> QaTape<S>
where
    Store<S>: Serialize + DeserializeOwned,
    TransitionOf<S>: Serialize + DeserializeOwned,
    S::Intent: Serialize + DeserializeOwned + Clone,
    S::Reply: Serialize + DeserializeOwned + Clone,
    S::Work: PartialEq,
    S::Fact: PartialEq,
    S::View: PartialEq,
    S::Metric: PartialEq,
{
    pub fn replay(&self) -> Result<S, Divergence> {
        self.replay_prefix(&[], &[])
    }

    pub fn replay_prefix(&self, active: &[TaskId], draining: &[TaskId]) -> Result<S, Divergence> {
        self.replay_with(active, draining, None)
    }

    fn initial(&self) -> Result<Store<S>, Divergence> {
        let at = Location {
            seq: self.start,
            schema: S::SCHEMA,
            phase: "checkpoint",
        };
        let first = &self.segments[0].checkpoint;
        let store: Store<S> =
            decode(&first.bytes).map_err(|_| at.error(Mismatch::Checkpoint, "checkpoint"))?;
        if store.sequence() != self.start {
            return Err(at.error(Mismatch::Checkpoint, "checkpoint.seq"));
        }
        verify_checkpoint(&store)?;
        Ok(store)
    }

    /// Verify every retained frame, including rejected inputs and the exact
    /// terminal task sets. Always start from the first retained checkpoint.
    pub fn replay_with(
        &self,
        active: &[TaskId],
        draining: &[TaskId],
        property: Option<Check<S>>,
    ) -> Result<S, Divergence> {
        let mut store = self.initial()?;
        for segment in &self.segments {
            let at = Location::of(&store);
            let expected =
                encode(&store).map_err(|_| at.error(Mismatch::Encoding, "checkpoint"))?;
            if expected != segment.checkpoint.bytes || digest(&expected) != segment.checkpoint.hash
            {
                return Err(at.error(Mismatch::Checkpoint, "checkpoint.digest"));
            }
            for block in &segment.frames {
                let mut at = Location::of(&store);
                at.seq += 1;
                match self.mode {
                    QaMode::Full => {
                        let (transition, after): (TransitionOf<S>, Store<S>) = decode(&block.bytes)
                            .map_err(|_| at.error(Mismatch::Encoding, "frame"))?;
                        let actual =
                            verify_frame(&mut store, &Frame { transition, after }, property)?;
                        let replayed = encode(&(&actual, &store))
                            .map_err(|_| at.error(Mismatch::Encoding, "frame"))?;
                        if replayed != block.bytes || digest(&block.bytes) != block.hash {
                            return Err(Location::of(&store)
                                .error(Mismatch::Digest(at.seq), "frame.digest"));
                        }
                    }
                    QaMode::Compact => {
                        let (time, input): TimedInput<S> = decode(&block.bytes)
                            .map_err(|_| at.error(Mismatch::Encoding, "input"))?;
                        let tx = store.dispatch_at(time, input);
                        let at = Location::of(&store);
                        check(&store, &tx.step, property)
                            .map_err(|path| at.error(Mismatch::State(at.seq), path))?;
                        let bytes = encode(&(&tx, &store))
                            .map_err(|_| at.error(Mismatch::Encoding, "frame"))?;
                        if digest(&bytes) != block.hash {
                            return Err(at.error(Mismatch::Digest(at.seq), "output.digest"));
                        }
                    }
                }
            }
        }
        verify_end(store, self.steps() == 0, active, draining)
    }

    /// Decode an explicitly requested, byte-bounded Full tape into the
    /// in-memory test oracle for typed comparisons and fault injection.
    /// This allocates the private snapshots. Live capture never does so.
    pub fn full_oracle(&self) -> Result<super::Recording<S>, Divergence> {
        let checkpoint = self.initial()?;
        let mut frames = VecDeque::new();
        self.visit_full(|frame| {
            frames.push_back(frame);
            Ok(())
        })?;
        Ok(super::Tape {
            schema: S::SCHEMA.into(),
            checkpoint,
            end_seq: self.end,
            frames,
        })
    }

    /// Inspect decoded Full observations without executing application code.
    /// Supply independent expectations and return only a static field path
    /// for the first difference. The callback sees sensitive fixture values.
    pub fn inspect_full(
        &self,
        mut inspect: impl FnMut(&TransitionOf<S>, &Store<S>) -> Result<(), &'static str>,
    ) -> Result<(), Divergence> {
        self.visit_full(|frame| inspect(&frame.transition, &frame.after))
    }

    fn visit_full(
        &self,
        mut inspect: impl FnMut(Frame<S, TransitionOf<S>>) -> Result<(), &'static str>,
    ) -> Result<(), Divergence> {
        let mut at = Location {
            schema: S::SCHEMA,
            phase: "inspection",
            seq: self.start,
        };
        if self.mode != QaMode::Full {
            return Err(at.error(Mismatch::Format, "mode"));
        }
        for block in self.segments.iter().flat_map(|segment| &segment.frames) {
            at.seq += 1;
            let (tx, after): (TransitionOf<S>, Store<S>) =
                decode(&block.bytes).map_err(|_| at.error(Mismatch::Encoding, "frame"))?;
            if tx.step.seq != at.seq || after.sequence() != at.seq {
                return Err(at.error(Mismatch::Sequence(at.seq), "frame.seq"));
            }
            at = Location::of(&after);
            if digest(&block.bytes) != block.hash {
                return Err(at.error(Mismatch::Digest(at.seq), "frame.digest"));
            }
            inspect(Frame {
                transition: tx,
                after,
            })
            .map_err(|path| at.error(Mismatch::Expectation(at.seq), path))?;
        }
        Ok(())
    }

    /// Re-execute a Compact schedule for Full inspection. This generates new
    /// observations, not an oracle. Compare to an independent fixture or
    /// property. Refuse to silently truncate the diagnostic run.
    pub fn rerun_full(&self, limits: QaLimits) -> Result<Self, Divergence> {
        let mut recorder = QaRecorder::from_store(self.initial()?, QaMode::Full, limits)?;
        if self.mode != QaMode::Compact {
            return Err(Location::of(recorder.store()).error(Mismatch::Format, "mode"));
        }
        for block in self.segments.iter().flat_map(|s| &s.frames) {
            let mut at = Location::of(recorder.store());
            at.seq += 1;
            let (time, input): TimedInput<S> =
                decode(&block.bytes).map_err(|_| at.error(Mismatch::Encoding, "input"))?;
            let _ = recorder.dispatch_at(time, input)?;
            if recorder.window.tape.as_ref().map_err(Clone::clone)?.start != self.start {
                return Err(at.error(Mismatch::Budget, "window"));
            }
        }
        recorder.finish()
    }
}

#[cfg(test)]
mod tests;
