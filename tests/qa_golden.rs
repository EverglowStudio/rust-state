//! The same entry point runs under native cargo test and bare Wasm + Node.
//! Independent CBOR fixture, including nonlexical map order, signed integer
//! boundaries, a finite float, enum tags and the SHA-256 of both outputs.
use rust_state::{Context, Feature, Input, QaLimits, QaMode, QaRecorder, QaTape, TaskId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, num::NonZeroUsize};

#[derive(Serialize, Deserialize, PartialEq)]
struct Balance {
    balance: i64,
    lane: BTreeMap<String, u32>,
    ratio: f64,
}

#[derive(Serialize, Deserialize, Clone)]
enum Command {
    Add(i64),
}

impl Feature for Balance {
    const SCHEMA: &'static str = "synthetic.golden/v1";
    type Intent = Command;
    type Work = i64;
    type Reply = ();
    type ExpectedReply = ();
    type Fact = i64;
    type Metric = ();
    type View = (i64, f64);

    fn view(&self) -> Self::View {
        (self.balance, self.ratio)
    }
    fn expected(_: &i64) {}
    fn accepts(&self, _: TaskId, _: &(), _: &()) -> bool {
        false
    }

    fn reduce(&mut self, input: &Input<Command, ()>, cx: &mut Context<i64, i64>) {
        if let Input::Send(Command::Add(n)) = input {
            self.balance += n;
            cx.notify(self.balance);
            cx.fact(self.balance);
        }
    }
}

const COMPACT: &str = concat!(
    "5253544100000003010102000000000000001373796e7468657469632e676f6c64656e2f",
    "7631000000000000000000000000000000010000000000000064c78cf9a8d62fd15d9cda",
    "5b27be7b6a37799bc0451730f6c4f536b4f22a331c3ba56373657100657374617465a364",
    "6c616e65a2617a18186261611a0001000065726174696ff93e006762616c616e63653818",
    "657461736b73a3646c61737400666163746976658068647261696e696e67806774696d65",
    "5f6d7300686578706563746564a00000000000000001000000000000000fbe6daf42648c",
    "3a981b14268300c7674e6088e8e48d86f17749756419b11365208211a16453656e64a163",
    "4164641821",
);

fn main() {
    let limits = QaLimits {
        frames: NonZeroUsize::MIN,
        bytes: NonZeroUsize::new(512).unwrap(),
        checkpoint_every: NonZeroUsize::MIN,
    };
    for mode in [QaMode::Compact, QaMode::Full] {
        let initial = Balance {
            balance: -25,
            lane: BTreeMap::from([("aa".into(), 65536), ("z".into(), 24)]),
            ratio: 1.5,
        };
        let mut recorder = QaRecorder::new(initial, mode, limits).unwrap();
        let tx = recorder
            .dispatch_at(17, Input::Send(Command::Add(33)))
            .unwrap();
        assert_eq!(tx.view, (8, 1.5));
        assert_eq!(tx.step.facts, [8]);
        let bytes = recorder.finish().unwrap().to_bytes();
        match mode {
            QaMode::Compact => {
                assert_eq!(bytes.len(), 257);
                for (i, byte) in bytes.iter().enumerate() {
                    assert_eq!(
                        *byte,
                        u8::from_str_radix(&COMPACT[i * 2..i * 2 + 2], 16).unwrap()
                    );
                }
            }
            QaMode::Full => {
                assert_eq!(bytes.len(), 451);
                assert_eq!(
                    format!("{:x}", Sha256::digest(&bytes)),
                    "bed425c0735d3b0d5a2fda9e2ea679e23f5584608df0ccc2904e93ef3383d0be"
                );
            }
        }
        let result = QaTape::<Balance>::from_bytes(&bytes, limits)
            .unwrap()
            .replay()
            .unwrap();
        assert_eq!(result.balance, 8);
        assert_eq!(result.lane["aa"], 65536);
    }
}
