use crate::{Driver, Event, Fact, Intent, Outcome, View, Work};
use rust_state::{Admission, Effect, Input, TaskId};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Instant,
};

pub struct Script<'a> {
    driver: &'a mut Driver,
    out: Outcome,
    now: u64,
    queue: VecDeque<(TaskId, Work)>,
    held: BTreeMap<u32, Box<[u8; 256]>>,
    last_write: Option<u64>,
    pub drain_ns: u64,
}

impl<'a> Script<'a> {
    pub fn new(driver: &'a mut Driver) -> Self {
        Self {
            driver,
            out: Outcome::default(),
            now: 0,
            queue: VecDeque::new(),
            held: BTreeMap::new(),
            last_write: None,
            drain_ns: 0,
        }
    }

    fn step(
        &mut self,
        input: Event,
        admission: Admission,
        effects: &[Effect<Work>],
        facts: &[Fact],
    ) -> View {
        let tx = self.driver.dispatch(self.now, input);
        self.out.steps += 1;
        assert_eq!(tx.step.seq, self.out.steps as u64);
        assert_eq!(tx.step.time_ms, self.now);
        assert_eq!(tx.step.admission, admission);
        assert_eq!(tx.step.effects, effects);
        assert_eq!(tx.step.facts, facts);
        assert!(tx.metrics.is_empty());
        self.out.facts += tx.step.facts.len();
        if admission != Admission::Applied {
            self.out.rejected += 1;
        }
        for effect in tx.step.effects {
            match effect {
                Effect::Run { id, work } => {
                    self.out.runs += 1;
                    self.queue.push_back((id, work));
                    if let Work::Save(n) = work {
                        // The host has committed this command even if the reply is lost.
                        if self.last_write != Some(n) {
                            self.out.writes += 1;
                            self.last_write = Some(n);
                        }
                    }
                }
                Effect::Cancel { id } => {
                    self.out.cancels += 1;
                    assert_eq!(self.queue.pop_front().unwrap().0, id);
                }
                #[cfg(candidate)]
                Effect::Notify { .. } => panic!("unexpected notification"),
            }
        }
        let store = self.driver.store();
        self.out.peak_queue = self.out.peak_queue.max(self.queue.len());
        self.out.peak_active = self.out.peak_active.max(store.pending().len());
        assert!(
            store
                .pending()
                .iter()
                .copied()
                .eq(self.queue.iter().map(|item| item.0))
        );
        self.out.peak_draining = self.out.peak_draining.max(store.state().draining.len());
        #[cfg(candidate)]
        assert_eq!(store.draining(), &store.state().draining);
        assert!(tx.view.leases.iter().eq(self.held.keys()));
        assert_eq!(tx.view.completed, self.out.completed);
        self.now += 1;
        tx.view
    }

    fn send(&mut self, intent: Intent, effects: &[Effect<Work>], facts: &[Fact]) -> View {
        self.step(Input::Send(intent), Admission::Applied, effects, facts)
    }

    fn start(&mut self, work: Work) -> TaskId {
        let id = self.out.runs as u64 + 1;
        self.send(Intent::Start(work), &[Effect::Run { id, work }], &[]);
        id
    }

    fn withdraw(&mut self, id: TaskId) {
        self.send(Intent::Withdraw(id), &[Effect::Cancel { id }], &[]);
    }

    fn complete(&mut self) -> View {
        let (id, reply) = self.queue.pop_front().unwrap();
        self.out.completed += 1;
        match reply {
            Work::Acquire(key) => {
                assert!(self.held.insert(key, Box::new([0x55; 256])).is_none());
                self.out.acquired += 1;
                self.out.peak_leases = self.out.peak_leases.max(self.held.len());
            }
            Work::Release(key) => {
                let lease = self.held.remove(&key).unwrap();
                assert_eq!(lease[0], 0x55);
                self.out.released += 1;
            }
            _ => {}
        }
        self.step(
            Input::Receive { id, reply },
            Admission::Applied,
            &[],
            &[Fact::Completed(reply)],
        )
    }

    fn search(&mut self, rows: u32) {
        let stale = self.start(Work::Search(1));
        self.withdraw(stale);
        let current = self.start(Work::Search(rows));
        self.step(
            Input::Receive {
                id: stale,
                reply: Work::Search(1),
            },
            Admission::Stale,
            &[],
            &[],
        );
        self.step(
            Input::Receive {
                id: current,
                reply: Work::Shared,
            },
            Admission::InvalidReply,
            &[],
            &[],
        );
        let view = self.complete();
        assert!(view.rows.iter().copied().eq(0..rows));
        self.out.rows += view.rows.len();
        self.out.checksum += view.rows.iter().map(|&v| u64::from(v)).sum::<u64>();
    }

    // Same admitted inputs as Calls. This path allows replay with Compact;
    // actual ticket allocation, polling and drop are measured separately.
    fn shared(&mut self) {
        for withdraw in [false, true] {
            let id = self.start(Work::Shared);
            self.send(Intent::Start(Work::Shared), &[], &[Fact::Joined(id)]);
            self.out.peak_waiters = 2;
            if withdraw {
                self.withdraw(id)
            } else {
                self.complete();
            }
        }
    }

    fn scroll(&mut self) {
        for key in 0..4 {
            self.start(Work::Acquire(key));
        }
        for _ in 0..4 {
            self.complete();
        }
        for key in 0..4 {
            self.start(Work::Release(key));
            self.complete();
            self.start(Work::Acquire(key + 4));
            self.complete();
        }
        for key in 4..8 {
            self.start(Work::Release(key));
        }
        for _ in 0..4 {
            self.complete();
        }
    }

    fn close(&mut self) {
        assert!(!self.send(Intent::Open, &[], &[]).closed);
        let ids = [0, 1, 2, 3].map(|key| self.start(Work::Read(key)));
        let started = Instant::now();
        let cancellations = ids.map(|id| Effect::Cancel { id });
        assert!(!self.send(Intent::Close, &cancellations, &[]).closed);
        self.step(
            Input::Receive {
                id: ids[0],
                reply: Work::Read(0),
            },
            Admission::Stale,
            &[],
            &[],
        );
        for id in ids[..3].iter().rev() {
            assert!(!self.send(Intent::Drained(*id), &[], &[]).closed);
        }
        assert!(
            self.send(Intent::Drained(ids[3]), &[], &[Fact::Closed])
                .closed
        );
        self.drain_ns += started.elapsed().as_nanos() as u64;
        assert!(self.send(Intent::Close, &[], &[]).closed);
        self.out.closed += 1;
    }

    fn retry(&mut self, cycle: u64) {
        let default_id = 2 * cycle + 1;
        let normalize = |supplied: Option<u64>| Work::Save(supplied.unwrap_or(default_id));
        let generated = normalize(None);
        let id = self.start(generated);
        self.withdraw(id);
        self.step(
            Input::Receive {
                id,
                reply: generated,
            },
            Admission::Stale,
            &[],
            &[],
        );
        let retry = normalize(Some(default_id));
        assert_eq!(generated, retry);
        self.start(retry);
        self.complete();
        self.start(normalize(Some(default_id + 1)));
        self.complete();
        assert_eq!(self.out.writes as u64, 2 * (cycle + 1));
    }

    fn expiry(&mut self, cycle: u64) {
        let id = 2 * cycle + 1;
        let deadline = self.now + 10;
        assert!(self.send(Intent::Preview(id, deadline), &[], &[]).valid);
        self.now = deadline - 1;
        assert!(self.send(Intent::Tick(id), &[], &[]).valid);
        assert!(!self.send(Intent::Tick(id), &[], &[]).valid);
        assert!(!self.send(Intent::Tick(id), &[], &[]).valid);
        assert!(!self.send(Intent::Resume, &[], &[]).valid);
        assert!(!self.send(Intent::Confirm, &[], &[Fact::Expired]).valid);
        assert!(
            self.send(Intent::Preview(id + 1, self.now + 10), &[], &[])
                .valid
        );
        assert!(self.send(Intent::Tick(id), &[], &[]).valid);
        self.out.expired += 1;
    }

    pub fn run(mut self, case: &str, rows: u32, cycles: usize) -> (Outcome, u64) {
        for cycle in 0..cycles {
            match case {
                "search" => self.search(rows),
                "shared" => self.shared(),
                "scroll" => self.scroll(),
                "close" => self.close(),
                "retry" => self.retry(cycle as u64),
                "expiry" => self.expiry(cycle as u64),
                _ => panic!("unknown case"),
            }
            assert!(self.queue.is_empty() && self.held.is_empty());
            let state = self.driver.store().state();
            assert!(
                state.pending.is_empty() && state.draining.is_empty() && state.leases.is_empty()
            );
            assert_eq!(self.out.acquired, self.out.released);
        }
        (self.out, self.drain_ns)
    }
}
