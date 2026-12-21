//! Synthetic-data recording with exact encoded byte and frame budgets.
//! This recorder is deliberately separate from live Store dispatch.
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

impl<S: Feature> QaTape<S> {
    fn append(
        &mut self,
        limits: QaLimits,
        at: Location,
        prior: Vec<u8>,
        frame: Block,
    ) -> Result<(), Divergence> {
        // Establish the new boundary before discarding any previous frames.
        let periodic = self.segments.back().unwrap().frames.len() >= limits.checkpoint_every.get();
        let needs_room = |tape: &Self| {
            tape.steps() >= limits.frames.get() || frame.size() > limits.bytes.get() - tape.size
        };
        while self.segments.len() > 1 && needs_room(self) {
            self.evict();
        }
        if periodic || needs_room(self) {
            let segment = Segment {
                checkpoint: Block::checkpoint(prior),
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

/// Explicit recording for synthetic, canonically serializable fixtures.
/// An encoding, invariant or budget failure permanently interrupts the
/// recording. Neither further dispatches nor finish can return a partial tape.
pub struct QaRecorder<S: Feature> {
    store: Store<S>,
    limits: QaLimits,
    tape: QaTape<S>,
    interrupted: Option<Divergence>,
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
        verify_checkpoint(&store)?;
        let at = Location::of(&store);
        let checkpoint = encode(&store).map_err(|_| at.error(Mismatch::Encoding, "checkpoint"))?;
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
            store,
            limits,
            tape,
            interrupted: None,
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
        if let Some(error) = &self.interrupted {
            return Err(error.clone());
        }
        let result = self.record(time_ms, input);
        if let Err(error) = &result {
            self.interrupted = Some(error.clone());
        }
        result
    }

    fn record(
        &mut self,
        time_ms: u64,
        input: Input<S::Intent, S::Reply>,
    ) -> Result<TransitionOf<S>, Divergence> {
        let at = Location::of(&self.store);
        if at.seq == u64::MAX {
            return Err(at.error(Mismatch::Sequence(at.seq), "step.seq"));
        }
        let prior = encode(&self.store).map_err(|_| at.error(Mismatch::Encoding, "checkpoint"))?;
        let tx = self.store.dispatch_at(time_ms, input);
        let at = Location::of(&self.store);
        check(&self.store, &tx.step, None)
            .map_err(|path| at.error(Mismatch::State(at.seq), path))?;
        let full =
            encode(&(&tx, &self.store)).map_err(|_| at.error(Mismatch::Encoding, "frame"))?;
        let hash = digest(&full);
        let bytes = match self.tape.mode {
            QaMode::Full => full,
            QaMode::Compact => {
                encode(&(time_ms, &tx.input)).map_err(|_| at.error(Mismatch::Encoding, "input"))?
            }
        };
        self.tape
            .append(self.limits, at, prior, Block { bytes, hash })?;
        Ok(tx)
    }

    pub fn finish(self) -> Result<QaTape<S>, Divergence> {
        match self.interrupted {
            Some(error) => Err(error),
            None => Ok(self.tape),
        }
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

    /// Inspect decoded Full observations without executing application code.
    /// Supply independent expectations and return only a static field path
    /// for the first difference. The callback sees sensitive fixture values.
    pub fn inspect_full(
        &self,
        mut inspect: impl FnMut(&TransitionOf<S>, &Store<S>) -> Result<(), &'static str>,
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
            inspect(&tx, &after).map_err(|path| at.error(Mismatch::Expectation(at.seq), path))?;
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
            if recorder.tape.start != self.start {
                return Err(at.error(Mismatch::Budget, "window"));
            }
        }
        recorder.finish()
    }
}

#[cfg(test)]
mod tests;
