//! Native comparison harness. No I/O, timers or executors in the reducer.
mod calls;
mod script;
mod session;

#[cfg(candidate)]
use rust_state::{QaLimits, QaMode, QaRecorder, QaTape};
#[cfg(not(candidate))]
use rust_state::{Recorder, Recording};
use rust_state::{Store, TransitionOf};
use serde::Serialize;
use session::*;
use std::{num::NonZeroUsize, time::Instant};

#[derive(Default, Serialize)]
struct Outcome {
    steps: usize,
    runs: usize,
    cancels: usize,
    facts: usize,
    rejected: usize,
    completed: usize,
    closed: usize,
    expired: usize,
    writes: usize,
    acquired: usize,
    released: usize,
    peak_queue: usize,
    peak_active: usize,
    peak_draining: usize,
    peak_leases: usize,
    peak_waiters: usize,
    rows: usize,
    checksum: u64,
}

#[derive(Default, Serialize)]
struct Sample {
    outcome: Outcome,
    dispatch_ns: u64,
    drain_ns: Option<u64>,
    encode_ns: Option<u64>,
    decode_ns: Option<u64>,
    replay_ns: Option<u64>,
    lifecycle_ns: u64,
    frames: usize,
    checkpoints: usize,
    start_seq: u64,
    bytes: usize,
    state_clones: usize,
    retained_states: usize,
    peak_dispatch_states: usize,
    peak_lifecycle_states: usize,
    projections: usize,
    metric_calls: usize,
    live_after_drop: usize,
}

struct Config {
    case: String,
    mode: String,
    cycles: usize,
    rows: u32,
    frames: NonZeroUsize,
    #[cfg(candidate)]
    limits: QaLimits,
}

enum Driver {
    Live(Store<Session>),
    #[cfg(not(candidate))]
    Full(Recorder<Session>),
    #[cfg(candidate)]
    Qa(QaRecorder<Session>),
}

enum Tape {
    #[cfg(not(candidate))]
    Full(Recording<Session>),
    #[cfg(candidate)]
    Qa(QaTape<Session>),
}

impl Driver {
    fn new(c: &Config) -> Self {
        let initial = Session::default();
        match c.mode.as_str() {
            "live" => Self::Live(Store::new(initial)),
            #[cfg(not(candidate))]
            "full" => Self::Full(Recorder::new(initial, c.frames)),
            #[cfg(candidate)]
            "full" | "compact" => {
                let mode = if c.mode == "full" {
                    QaMode::Full
                } else {
                    QaMode::Compact
                };
                Self::Qa(QaRecorder::new(initial, mode, c.limits).unwrap())
            }
            _ => panic!("unsupported mode"),
        }
    }

    fn dispatch(&mut self, time: u64, input: Event) -> TransitionOf<Session> {
        match self {
            Self::Live(store) => store.dispatch_at(time, input),
            #[cfg(not(candidate))]
            Self::Full(recorder) => recorder.dispatch_at(time, input),
            #[cfg(candidate)]
            Self::Qa(recorder) => recorder.dispatch_at(time, input).unwrap(),
        }
    }

    fn store(&self) -> &Store<Session> {
        match self {
            Self::Live(store) => store,
            #[cfg(not(candidate))]
            Self::Full(recorder) => recorder.store(),
            #[cfg(candidate)]
            Self::Qa(recorder) => recorder.store(),
        }
    }

    fn finish(self) -> Option<Tape> {
        match self {
            Self::Live(_) => None,
            #[cfg(not(candidate))]
            Self::Full(recorder) => Some(Tape::Full(recorder.finish())),
            #[cfg(candidate)]
            Self::Qa(recorder) => Some(Tape::Qa(recorder.finish().unwrap())),
        }
    }
}

fn timed<T>(f: impl FnOnce() -> T) -> (T, u64) {
    let start = Instant::now();
    let result = f();
    (result, start.elapsed().as_nanos() as u64)
}

impl Sample {
    fn replay(&mut self, c: &Config, tape: Tape) {
        let (state, bytes, encode, decode, replay) = match tape {
            #[cfg(not(candidate))]
            Tape::Full(raw) => {
                self.frames = raw.steps();
                self.start_seq = raw.checkpoint_seq();
                self.checkpoints = 1;
                let (bytes, encode) = timed(|| serde_json::to_vec(&raw).unwrap());
                drop(raw);
                let (loaded, decode) =
                    timed(|| serde_json::from_slice::<Recording<Session>>(&bytes).unwrap());
                let (state, replay) = timed(|| loaded.replay().unwrap());
                (state, bytes.len(), encode, decode, replay)
            }
            #[cfg(candidate)]
            Tape::Qa(raw) => {
                self.frames = raw.steps();
                self.checkpoints = raw.checkpoints();
                self.start_seq = raw.checkpoint_seq();
                let (bytes, encode) = timed(|| raw.to_bytes());
                assert_eq!(bytes.len(), raw.byte_len());
                assert!(bytes.len() <= c.limits.bytes.get());
                drop(raw);
                let (loaded, decode) =
                    timed(|| QaTape::<Session>::from_bytes(&bytes, c.limits).unwrap());
                let (state, replay) = timed(|| loaded.replay().unwrap());
                (state, bytes.len(), encode, decode, replay)
            }
        };
        self.bytes = bytes;
        self.encode_ns = Some(encode);
        self.decode_ns = Some(decode);
        self.replay_ns = Some(replay);
        assert!(self.frames > 0 && self.frames <= c.frames.get());
        assert_eq!(
            self.start_seq + self.frames as u64,
            self.outcome.steps as u64
        );
        assert!(state.leases.is_empty() && state.draining.is_empty() && state.pending.is_empty());
        assert_eq!(state.completed, self.outcome.completed);
        assert_eq!(state.closed, c.case == "close");
        assert_eq!(state.valid, c.case == "expiry");
        assert!(state.rows.iter().copied().eq(0..c.rows));
    }
}

fn sample(c: &Config) -> Sample {
    assert_eq!(STATES.get(), 0);
    PEAK_STATES.set(0);
    REDUCTIONS.set(0);
    EMITTED.set(0);
    CLONES.set(0);
    METRICS.set(0);
    PROJECTIONS.set(0);
    let start = Instant::now();
    let ((outcome, drain_ns, tape), dispatch_ns) = timed(|| {
        if c.case == "calls" {
            let (outcome, recording) = calls::run(c);
            (outcome, None, recording)
        } else {
            let mut driver = Driver::new(c);
            let (outcome, drain) = script::Script::new(&mut driver).run(&c.case, c.rows, c.cycles);
            (
                outcome,
                (c.case == "close").then_some(drain),
                driver.finish(),
            )
        }
    });
    assert_eq!(outcome.steps, REDUCTIONS.get() + outcome.rejected);
    assert_eq!(outcome.facts, EMITTED.get());
    let mut sample = Sample {
        peak_dispatch_states: PEAK_STATES.get(),
        outcome,
        dispatch_ns,
        drain_ns,
        state_clones: CLONES.get(),
        retained_states: STATES.get(),
        projections: PROJECTIONS.get(),
        metric_calls: METRICS.get(),
        ..Sample::default()
    };
    assert!(sample.retained_states <= c.frames.get() + 1);
    assert_eq!(tape.is_none(), c.mode == "live");
    if let Some(tape) = tape {
        sample.replay(c, tape);
    } else {
        assert_eq!(sample.state_clones, 0);
        #[cfg(candidate)]
        if c.case == "calls" {
            assert_eq!(sample.metric_calls, 0);
        }
    }
    sample.peak_lifecycle_states = PEAK_STATES.get();
    sample.live_after_drop = STATES.get();
    assert_eq!(sample.live_after_drop, 0);
    sample.lifecycle_ns = start.elapsed().as_nanos() as u64;
    sample
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let frames = args[5].parse().unwrap();
    let c = Config {
        case: args[1].clone(),
        mode: args[2].clone(),
        rows: args[3].parse().unwrap(),
        cycles: args[4].parse().unwrap(),
        frames,
        #[cfg(candidate)]
        limits: QaLimits {
            frames,
            bytes: args[6].parse().unwrap(),
            checkpoint_every: args[7].parse().unwrap(),
        },
    };
    let warmup: usize = args[8].parse().unwrap();
    let samples: usize = args[9].parse().unwrap();
    for _ in 0..warmup {
        std::hint::black_box(sample(&c));
    }
    for _ in 0..samples {
        println!("{}", serde_json::to_string(&sample(&c)).unwrap());
    }
}
