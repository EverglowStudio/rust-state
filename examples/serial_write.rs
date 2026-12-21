//! A lost receipt leaves the current command unresolved. Only an explicit
//! lookup of that same ID can unlock the next write.
use futures_util::StreamExt;
use rust_state::{Context, Engine, Feature, Input, TaskId};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Write(u64),
    Check(u64),
}

// Intentionally move-only live work. The driver holds private payloads and
// consumes the corresponding entry only for Write, never for Check.
struct Permit(Operation);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Idle,
    Running(Operation),
    Unknown(u64),
    Confirmed(u64),
}

impl Feature for State {
    const SCHEMA: &'static str = "serial/v1";
    type Intent = Operation;
    type Work = Permit;
    type ExpectedReply = Operation;
    type Reply = (Operation, bool);
    type Fact = &'static str;
    type View = State;
    type Metric = ();

    fn expected(work: &Permit) -> Operation {
        work.0
    }
    fn accepts(&self, _: TaskId, expected: &Operation, reply: &Self::Reply) -> bool {
        self == &Self::Running(*expected) && reply.0 == *expected
    }
    fn view(&self) -> State {
        *self
    }
    fn reduce(
        &mut self,
        input: &Input<Operation, Self::Reply>,
        cx: &mut Context<Permit, Self::Fact>,
    ) {
        match *input {
            Input::Send(op) => {
                let allowed = match (*self, op) {
                    (Self::Idle, Operation::Write(_)) => true,
                    (Self::Confirmed(last), Operation::Write(next)) => next > last,
                    (Self::Unknown(id), Operation::Check(original)) => id == original,
                    _ => false,
                };
                if allowed {
                    *self = Self::Running(op);
                    cx.run(Permit(op));
                } else {
                    cx.fact("blocked");
                }
            }
            Input::Receive {
                reply: (Operation::Write(id) | Operation::Check(id), confirmed),
                ..
            } => {
                *self = if confirmed {
                    Self::Confirmed(id)
                } else {
                    Self::Unknown(id)
                };
            }
        }
    }
}

async fn settled(engine: &Engine<State>) -> State {
    let mut views = engine.updates();
    loop {
        let view = views.next().await.unwrap().unwrap().view;
        if !matches!(view, State::Running(_)) {
            return view;
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    use Operation::{Check, Write};
    let mut drafts = BTreeMap::from([(1, "private note"), (2, "next note")]);
    let mut ledger = BTreeMap::new();
    let engine = Engine::start(State::Idle, move |Permit(op)| {
        let confirmed = match op {
            Write(id) => {
                // A second send would fail this independent server-side check.
                assert!(ledger.insert(id, drafts.remove(&id).unwrap()).is_none());
                id != 1 // Drop the first receipt after the commit.
            }
            Check(id) => ledger.contains_key(&id),
        };
        async move { (op, confirmed) }
    })
    .unwrap();
    engine.dispatch(Write(1)).await.unwrap();
    assert_eq!(settled(&engine).await, State::Unknown(1));
    for blocked in [Write(2), Write(1), Check(2)] {
        assert_eq!(engine.dispatch(blocked).await.unwrap().facts, ["blocked"]);
    }
    engine.dispatch(Check(1)).await.unwrap();
    assert_eq!(settled(&engine).await, State::Confirmed(1));
    assert_eq!(engine.dispatch(Write(1)).await.unwrap().facts, ["blocked"]);
    engine.dispatch(Write(2)).await.unwrap();
    assert_eq!(settled(&engine).await, State::Confirmed(2));
    assert!(engine.begin_close().wait().await.is_clean());
}
