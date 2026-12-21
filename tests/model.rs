//! Finite scheduling alphabet for two independent write slots, each with two
//! waiters. The implementation uses bit masks and run_latest. The oracle uses
//! a table of obligations and sets, and never consults the implementation
//! when choosing an ID, an admission or an expected output.
use rust_state::{Admission, Context, Effect, Feature, Input, Store, TaskId};
use std::collections::{BTreeMap, BTreeSet};

type Key = usize;
type Waiter = u8;
type Token = (Key, u32);
type Settlement = (Key, Waiter, bool);
type Event = Input<Intent, (Token, bool)>;

#[derive(Clone, Copy)]
enum Intent {
    Join(Key, Waiter),
    Leave(Key, Waiter),
    Restart(Key),
    Released(TaskId),
}

#[derive(Default)]
struct Slot {
    id: Option<TaskId>,
    draining: Option<TaskId>,
    waiters: u8,
    generation: u32,
}

#[derive(Default)]
struct Writes([Slot; 2]);

impl Feature for Writes {
    const SCHEMA: &'static str = "model.writes/v1";
    type Intent = Intent;
    type Reply = (Token, bool);
    type Work = Token;
    type ExpectedReply = Token;
    type Fact = Settlement;
    type View = ();
    type Metric = ();
    fn view(&self) {}
    fn expected(work: &Token) -> Token {
        *work
    }
    fn accepts(&self, id: TaskId, token: &Token, reply: &(Token, bool)) -> bool {
        *token == reply.0 && self.0[token.0].id == Some(id)
    }
    fn reduce(&mut self, event: &Event, cx: &mut Context<Token, Settlement>) {
        match *event {
            Input::Send(Intent::Join(key, waiter)) if self.0[key].draining.is_none() => {
                let slot = &mut self.0[key];
                slot.waiters |= 1 << waiter;
                if slot.id.is_none() {
                    slot.generation += 1;
                    slot.id = Some(cx.run((key, slot.generation)));
                }
            }
            Input::Send(Intent::Leave(key, waiter)) => {
                let slot = &mut self.0[key];
                slot.waiters &= !(1 << waiter);
                if slot.waiters == 0 {
                    if let Some(id) = slot.id.take() {
                        cx.drain(id);
                        slot.draining = Some(id);
                    }
                }
            }
            Input::Send(Intent::Restart(key)) if self.0[key].id.is_some() => {
                let slot = &mut self.0[key];
                slot.generation += 1;
                cx.run_latest(&mut slot.id, (key, slot.generation));
            }
            Input::Send(Intent::Released(id)) if cx.drained(id) => {
                for slot in &mut self.0 {
                    if slot.draining == Some(id) {
                        slot.draining = None;
                    }
                }
            }
            Input::Receive {
                reply: ((key, _), ok),
                ..
            } => {
                let slot = &mut self.0[key];
                for waiter in 0..2 {
                    if slot.waiters & (1 << waiter) != 0 {
                        cx.fact((key, waiter, ok));
                    }
                }
                slot.waiters = 0;
                slot.id = None;
            }
            _ => {}
        }
    }
}

#[derive(Default)]
struct Model {
    issued: TaskId,
    generation: [u32; 2],
    active: BTreeMap<TaskId, Token>,
    waiters: [BTreeSet<Waiter>; 2],
    draining: BTreeMap<TaskId, Key>,
    retired: Option<TaskId>,
    time_ms: u64,
}

impl Model {
    fn current(&self, key: Key) -> Option<TaskId> {
        self.active
            .iter()
            .find_map(|(&id, &(k, _))| (key == k).then_some(id))
    }

    // Collapse numeric IDs into current, different, stale and never issued.
    fn event(&self, symbol: u8) -> (u64, Event) {
        use Intent::*;
        let key = usize::from(symbol / 12 % 2);
        let id = self.current(key).unwrap_or(self.issued + 1);
        let token = (key, self.generation[key]);
        let event = match symbol % 12 {
            0 | 1 => Input::Send(Join(key, symbol % 2)),
            2 | 3 => Input::Send(Leave(key, symbol % 2)),
            4 => Input::Send(Restart(key)),
            5 => Input::Receive {
                id,
                reply: (token, true),
            },
            6 => Input::Receive {
                id,
                reply: (token, false),
            },
            7 => Input::Receive {
                id,
                reply: ((key, 0), true),
            },
            8 => Input::Receive {
                id: self.retired.unwrap_or(0),
                reply: (token, true),
            },
            9 => Input::Receive {
                id: self.current(1 - key).unwrap_or(0),
                reply: (token, true),
            },
            10 => Input::Send(Released(
                self.draining
                    .iter()
                    .find(|(_, k)| **k == key)
                    .map_or(0, |(&id, _)| id),
            )),
            _ => Input::Send(Released(self.retired.unwrap_or(0))),
        };
        (
            if symbol & 128 != 0 {
                0
            } else {
                self.time_ms + 1
            },
            event,
        )
    }

    fn apply(&mut self, store: &mut Store<Writes>, symbol: u8) {
        use Admission::*;
        use Intent::*;
        let (time, event) = self.event(symbol);
        let mut effects = Vec::new();
        let mut facts = Vec::new();
        let admission = match event {
            _ if time < self.time_ms => TimeWentBack,
            Input::Receive { id, .. } if id == 0 || id > self.issued => UnknownTask,
            Input::Receive { id, .. } if !self.active.contains_key(&id) => Stale,
            Input::Receive {
                id,
                reply: (token, _),
            } if self.active[&id] != token => InvalidReply,
            Input::Receive {
                id,
                reply: ((key, _), ok),
            } => {
                self.active.remove(&id);
                self.retired = Some(id);
                for waiter in std::mem::take(&mut self.waiters[key]) {
                    facts.push((key, waiter, ok));
                }
                Applied
            }
            Input::Send(intent) => {
                match intent {
                    Join(key, waiter) if !self.draining.values().any(|&k| k == key) => {
                        if self.waiters[key].is_empty() {
                            self.issue(key, &mut effects);
                        }
                        self.waiters[key].insert(waiter);
                    }
                    Restart(key) => {
                        if let Some(id) = self.current(key) {
                            self.active.remove(&id);
                            self.retired = Some(id);
                            effects.push(Effect::Cancel { id });
                            self.issue(key, &mut effects);
                        }
                    }
                    Leave(key, waiter)
                        if self.waiters[key].remove(&waiter) && self.waiters[key].is_empty() =>
                    {
                        let id = self.current(key).unwrap();
                        self.active.remove(&id);
                        self.retired = Some(id);
                        self.draining.insert(id, key);
                        effects.push(Effect::Cancel { id });
                    }
                    Released(id) => {
                        self.draining.remove(&id);
                    }
                    _ => {}
                }
                Applied
            }
        };
        if admission == Applied {
            self.time_ms = time;
        }
        let actual = store.step_at(time, &event);
        assert_eq!(actual.admission, admission);
        assert_eq!(actual.effects, effects);
        assert_eq!(actual.facts, facts);
        assert_eq!(store.time_ms(), self.time_ms);
        assert!(store.pending().iter().eq(self.active.keys()));
        assert!(store.draining().iter().eq(self.draining.keys()));
        assert!(store.pending().len() + store.draining().len() <= 2);
        for (&id, token) in &self.active {
            assert_eq!(store.expected(id), Some(token));
        }
        for key in 0..2 {
            let slot = &store.state().0[key];
            assert_eq!(slot.id, self.current(key));
            assert_eq!(slot.generation, self.generation[key]);
            assert_eq!(
                slot.waiters,
                self.waiters[key].iter().map(|n| 1u8 << n).sum::<u8>()
            );
            assert_eq!(
                slot.draining,
                self.draining
                    .iter()
                    .find_map(|(&id, &k)| (k == key).then_some(id))
            );
        }
        store.check().unwrap();
    }

    fn issue(&mut self, key: Key, effects: &mut Vec<Effect<Token>>) {
        self.issued += 1;
        self.generation[key] += 1;
        let work = (key, self.generation[key]);
        self.active.insert(self.issued, work);
        effects.push(Effect::Run {
            id: self.issued,
            work,
        });
    }
}

fn verify(schedule: &[u8]) {
    let mut model = Model::default();
    let mut store = Store::new(Writes::default());
    for &symbol in schedule {
        model.apply(&mut store, symbol);
    }
    // Deliver every external timeout or cleanup, then duplicate each one.
    for symbol in [6, 18, 10, 22, 8, 11, 23] {
        model.apply(&mut store, symbol);
    }
    assert!(store.pending().is_empty() && store.draining().is_empty());
}

const CORPUS: &[&[u8]] = &[
    &[0, 1, 2, 3, 8, 10, 10, 0, 7, 5, 8],
    &[0, 12, 9, 21, 7, 19, 4, 16, 8, 20, 17, 5],
    &[0, 0, 1, 1, 4, 8, 7, 6, 8, 5],
    &[0, 2, 0, 1, 12, 14, 10, 22, 1, 129, 5],
];

#[test]
fn enumerate_two_generations_two_waiters_and_two_slots() {
    for &seed in CORPUS {
        verify(seed);
    }
    for a in 0..24 {
        for b in 0..24 {
            for c in 0..24 {
                verify(&[0, 1, 12, a, b, c]);
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod generators {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]
        #[test]
        fn longer_schedules(symbols in prop::collection::vec(any::<u8>(),0..96)) {
            verify(&symbols);
        }
    }

    #[test]
    fn mutate_historical_schedules() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(96)
            .for_each(|bytes: &[u8]| {
                let Some((&selector, tail)) = bytes.split_first() else {
                    return;
                };
                let mut schedule = CORPUS[usize::from(selector) % CORPUS.len()].to_vec();
                for (i, &byte) in tail.iter().take(96).enumerate() {
                    if i < schedule.len() && byte & 16 != 0 {
                        schedule[i] ^= byte;
                    } else {
                        schedule.push(byte);
                    }
                }
                verify(&schedule);
            });
    }
}
