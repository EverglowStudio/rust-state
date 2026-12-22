use super::*;
use crate::{Admission, Context, Effect, Scope, Step, TaskSnapshot};
use serde::Deserialize;

#[derive(Default, Serialize, Deserialize, PartialEq)]
struct Lease {
    scope: Scope<u8>,
    closing: Option<TaskId>,
    completed: u16,
}

#[derive(Clone, Serialize, Deserialize)]
enum Action {
    Open(u8),
    Withdraw,
    Drained(TaskId),
    Padding(String),
}

type Token = (u8, u64);

impl Feature for Lease {
    const SCHEMA: &'static str = "qa.lease/v1";
    type Intent = Action;
    type Work = Token;
    type ExpectedReply = Token;
    type Reply = Token;
    type View = (u64, u16);
    type Fact = u8;
    type Metric = u16;

    fn accepts(&self, id: TaskId, expected: &Token, reply: &Token) -> bool {
        self.scope.tasks().contains(&id) && expected == reply
    }
    fn expected(work: &Token) -> Token {
        *work
    }
    fn view(&self) -> Self::View {
        (self.scope.generation(), self.completed)
    }
    fn metrics(&self, _: &Input<Action, Token>, step: &Step<Token, u8>) -> Vec<u16> {
        step.facts.iter().map(|_| self.completed).collect()
    }
    fn reduce(&mut self, input: &Input<Action, Token>, cx: &mut Context<Token, u8>) {
        match input {
            Input::Send(Action::Open(key)) => {
                self.scope.restart(Some(*key), cx);
                self.scope.track(cx.run((*key, self.scope.generation())));
            }
            Input::Send(Action::Withdraw) => {
                if let Some(id) = self.scope.tasks().first().copied() {
                    cx.drain(id);
                    self.scope.retire(id);
                    self.closing = Some(id);
                }
            }
            Input::Send(Action::Drained(id)) if cx.drained(*id) => self.closing = None,
            Input::Receive { id, reply } => {
                self.scope.retire(*id);
                self.completed += 1;
                cx.fact(reply.0);
            }
            _ => {}
        }
    }
}

fn limits(frames: usize, bytes: usize, every: usize) -> QaLimits {
    QaLimits {
        frames: frames.try_into().unwrap(),
        bytes: bytes.try_into().unwrap(),
        checkpoint_every: every.try_into().unwrap(),
    }
}

fn budget() -> QaLimits {
    limits(20, 65536, 3)
}

fn script(mode: QaMode, limits: QaLimits, n: usize) -> QaTape<Lease> {
    use Action::*;
    use Admission::*;
    use Input::*;
    let mut recorder = QaRecorder::new(Lease::default(), mode, limits).unwrap();
    let inputs = [
        (10, Send(Open(4)), Applied),
        (20, Send(Withdraw), Applied),
        (30, Send(Open(4)), Applied),
        (
            40,
            Receive {
                id: 1,
                reply: (4, 1),
            },
            Stale,
        ),
        (
            45,
            Receive {
                id: 2,
                reply: (4, 1),
            },
            InvalidReply,
        ),
        (
            29,
            Receive {
                id: 2,
                reply: (4, 2),
            },
            TimeWentBack,
        ),
        (50, Send(Drained(1)), Applied),
        (
            60,
            Receive {
                id: 2,
                reply: (4, 2),
            },
            Applied,
        ),
    ];
    for (i, (time, input, admission)) in inputs.into_iter().take(n).enumerate() {
        let tx = recorder.dispatch_at(time, input).unwrap();
        assert_eq!(tx.step.admission, admission);
        assert_eq!(tx.step.seq, i as u64 + 1);
        let effects = match i {
            0 => vec![Effect::Run {
                id: 1,
                work: (4, 1),
            }],
            1 => vec![Effect::Cancel { id: 1 }],
            2 => vec![Effect::Run {
                id: 2,
                work: (4, 2),
            }],
            _ => vec![],
        };
        assert_eq!(tx.step.effects, effects);
        assert_eq!(tx.view, (if i < 2 { 1 } else { 2 }, u16::from(i == 7)));
        assert_eq!(tx.step.facts, if i == 7 { vec![4] } else { vec![] });
        assert_eq!(tx.metrics, if i == 7 { vec![1] } else { vec![] });
    }
    let tape = recorder.finish().unwrap();
    assert_eq!(tape.byte_len(), tape.to_bytes().len());
    assert!(tape.steps() <= limits.frames.get() && tape.byte_len() <= limits.bytes.get());
    tape
}

fn required_obligations(
    lease: &Lease,
    tasks: TaskSnapshot<'_, Lease>,
    step: &Step<Token, u8>,
) -> Result<(), &'static str> {
    if (4..=6).contains(&step.seq)
        && (tasks.active != lease.scope.tasks()
            || tasks.last != 2
            || tasks.expected.get(&2) != Some(&(4, 2))
            || tasks.draining.iter().copied().ne([1])
            || lease.closing != Some(1))
    {
        return Err("lease");
    }
    Ok(())
}

#[test]
fn full_and_compact_share_script_oracle_and_restore_all_obligations() {
    for mode in [QaMode::Full, QaMode::Compact] {
        let prefix = script(mode, budget(), 3);
        assert_eq!(
            prefix.replay().err().unwrap().mismatch,
            Mismatch::Unfinished(3)
        );
        assert_eq!(
            prefix.replay_prefix(&[2], &[]).err().unwrap().path,
            "after.tasks.draining"
        );
        assert!(prefix.replay_prefix(&[2, 2], &[1]).is_err());
        let lease = prefix.replay_prefix(&[2], &[1]).unwrap();
        assert_eq!(lease.scope.generation(), 2);
        assert_eq!(lease.closing, Some(1));

        let tape = script(mode, limits(5, 65536, 3), 8);
        assert_eq!(
            (tape.checkpoint_seq(), tape.checkpoints(), tape.steps()),
            (3, 2, 5)
        );
        let restored = QaTape::<Lease>::from_bytes(&tape.to_bytes(), budget()).unwrap();
        let store = restored.initial().unwrap();
        assert_eq!(store.time_ms(), 30);
        assert_eq!(store.expected(2), Some(&(4, 2)));
        assert_eq!(store.state().scope.key(), Some(&4));
        assert_eq!(store.state().closing, Some(1));
        let lease = restored
            .replay_with(&[], &[], Some(required_obligations))
            .unwrap();
        assert_eq!(lease.completed, 1);
        assert!(lease.scope.tasks().is_empty() && lease.closing.is_none());
        let failure = restored
            .replay_with(
                &[],
                &[],
                Some(|_, _, step| {
                    if step.seq == 5 {
                        Err("rejected")
                    } else {
                        Ok(())
                    }
                }),
            )
            .err()
            .unwrap();
        assert_eq!((failure.seq, failure.phase), (5, "active+draining"));
    }
}

#[test]
fn compact_is_a_digest_not_a_second_copy_of_the_full_window() {
    let tape = script(QaMode::Compact, budget(), 8);
    let full = script(QaMode::Full, budget(), 8);
    assert!(tape.byte_len() < full.byte_len());
    let rerun = tape.rerun_full(budget()).unwrap();
    rerun
        .inspect_full(|tx, after| {
            if tx.step.seq == 8 && (tx.view != (2, 1) || after.state().completed != 1) {
                return Err("view.completed");
            }
            Ok(())
        })
        .unwrap();
    let err = rerun
        .inspect_full(|tx, _| {
            if tx.step.seq == 5 && tx.step.admission != Admission::Applied {
                return Err("step.admission");
            }
            Ok(())
        })
        .unwrap_err();
    assert_eq!(err.mismatch, Mismatch::Expectation(5));
    assert_eq!(err.path, "step.admission");
    assert_eq!(
        tape.rerun_full(budget()).unwrap().to_bytes(),
        full.to_bytes()
    );
    assert_eq!(
        tape.rerun_full(limits(2, 65536, 2)).unwrap_err().mismatch,
        Mismatch::Budget
    );
}

#[test]
fn version_schema_and_truncated_windows_fail_before_deserialization() {
    let tape = script(QaMode::Compact, budget(), 8);
    let bytes = tape.to_bytes();
    for n in 0..bytes.len() {
        assert!(QaTape::<Lease>::from_bytes(&bytes[..n], budget()).is_err());
    }
    for (index, mismatch) in [
        (7, Mismatch::Format),
        (8, Mismatch::Format),
        (9, Mismatch::Format),
        (10, Mismatch::Format),
        (19, Mismatch::Schema),
    ] {
        let mut corrupt = bytes.clone();
        corrupt[index] ^= 1;
        assert_eq!(
            QaTape::<Lease>::from_bytes(&corrupt, budget())
                .unwrap_err()
                .mismatch,
            mismatch
        );
    }
    let mut corrupt = bytes.clone();
    corrupt[QaTape::<Lease>::header_size() + 8] ^= 1;
    assert_eq!(
        QaTape::<Lease>::from_bytes(&corrupt, budget())
            .unwrap_err()
            .mismatch,
        Mismatch::Checkpoint
    );
    for bound in [
        limits(7, 65536, 3),
        limits(8, bytes.len() - 1, 3),
        limits(8, 65536, 2),
    ] {
        assert_eq!(
            QaTape::<Lease>::from_bytes(&bytes, bound)
                .unwrap_err()
                .mismatch,
            Mismatch::Budget
        );
    }
}

#[test]
fn first_full_difference_and_compact_digest_identify_the_step() {
    let mut full = script(QaMode::Full, budget(), 8);
    let first = &mut full.segments[0].frames[0];
    let (mut tx, store): (TransitionOf<Lease>, Store<Lease>) = decode(&first.bytes).unwrap();
    tx.view.0 = 42;
    first.bytes = encode(&(&tx, &store)).unwrap();
    full.segments[1].frames[1].hash[0] ^= 1;
    let err = full.replay().err().unwrap();
    assert_eq!(err.mismatch, Mismatch::View(1));
    assert_eq!(err.path, "transition.view");
    tx.step.effects.clear();
    full.segments[0].frames[0].bytes = encode(&(&tx, &store)).unwrap();
    let err = full.replay().err().unwrap();
    assert_eq!(err.mismatch, Mismatch::Effects(1));
    assert_eq!(err.path, "transition.step.effects[0]");

    let mut compact = script(QaMode::Compact, budget(), 8);
    compact.segments[1].frames[1].hash[0] ^= 1;
    let err = compact.replay().err().unwrap();
    assert_eq!(err.mismatch, Mismatch::Digest(5));
    assert_eq!(err.path, "output.digest");
    compact.segments[1].checkpoint.bytes[3] ^= 1;
    let err = compact.replay().err().unwrap();
    assert_eq!(err.mismatch, Mismatch::Checkpoint);
    assert_eq!(err.seq, 3);
}

#[test]
fn exact_byte_boundary_promotes_checkpoints_then_fails_closed_on_oversize() {
    for mode in [QaMode::Compact, QaMode::Full] {
        let empty = script(mode, budget(), 0);
        let one = script(mode, budget(), 1);
        let boundary = script(mode, limits(4, one.byte_len(), 3), 1);
        assert_eq!(boundary.byte_len(), one.byte_len());
        let failure = QaRecorder::new(Lease::default(), mode, limits(4, empty.byte_len() - 1, 3))
            .err()
            .unwrap();
        assert_eq!(failure.path, "checkpoint.bytes");
        let mut recorder =
            QaRecorder::new(Lease::default(), mode, limits(4, one.byte_len() - 1, 3)).unwrap();
        let failure = recorder
            .dispatch_at(10, Input::Send(Action::Open(4)))
            .err()
            .unwrap();
        assert_eq!(failure.path, "frame.bytes");
        assert_eq!(recorder.finish().unwrap_err(), failure);

        let mut recorder = QaRecorder::new(Lease::default(), mode, limits(8, 1024, 3)).unwrap();
        let _ = recorder
            .dispatch_at(1, Input::Send(Action::Open(4)))
            .unwrap();
        let private = "synthetic-private-value".repeat(150);
        let err = recorder
            .dispatch_at(2, Input::Send(Action::Padding(private)))
            .err()
            .unwrap();
        assert_eq!(err.mismatch, Mismatch::Budget);
        assert!(!format!("{err:?} {err}").contains("private"));
        assert_eq!(
            recorder
                .dispatch_at(3, Input::Send(Action::Withdraw))
                .err()
                .unwrap(),
            err
        );
        assert_eq!(recorder.finish().unwrap_err(), err);

        let initial = script(mode, budget(), 5);
        let rolling = script(mode, limits(10, initial.byte_len(), 3), 8);
        assert!(rolling.checkpoint_seq() >= 3);
        assert_eq!(rolling.replay().unwrap().completed, 1);
    }
}

#[test]
fn reject_ambiguous_or_noncanonical_synthetic_encodings() {
    for n in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        assert!(encode(&n).is_err());
    }
    assert_ne!(encode(&-0.0).unwrap(), encode(&0.0).unwrap());
    assert!(decode::<u64>(&[0x18, 0]).is_err());
    assert!(decode::<u64>(&[0, 0]).is_err());
    use ciborium::Value;
    assert!(
        encode(&Value::Map(vec![
            (Value::Null, Value::Bool(false)),
            (Value::Null, Value::Bool(true))
        ]))
        .is_err()
    );
}

#[test]
fn text_fields_use_the_same_length_first_order_as_encoded_cbor_keys() {
    use ciborium::Value;
    let keys = [
        "z".repeat(23),
        "a".repeat(24),
        "é".into(),
        "z".into(),
        "ab".into(),
        "".into(),
    ];
    let mut pairs: Vec<_> = keys
        .into_iter()
        .map(|s| (Value::Text(s), Value::Null))
        .collect();
    let actual = encode(&Value::Map(pairs.clone())).unwrap();
    pairs.sort_by_cached_key(|(k, _)| {
        let mut bytes = Vec::new();
        ciborium::ser::into_writer(k, &mut bytes).unwrap();
        (bytes.len(), bytes)
    });
    let mut expected = Vec::new();
    ciborium::ser::into_writer(&Value::Map(pairs.clone()), &mut expected).unwrap();
    assert_eq!(actual, expected);
    pairs.push(pairs[0].clone());
    assert!(encode(&Value::Map(pairs)).is_err());
}
