//! One save, one read-back and a replay. The bytes never enter the state machine.
use rust_state::{Context, Feature, Input, Metrics, Recorder, Step, run_operation};
use std::{convert::Infallible, num::NonZeroUsize};

#[derive(Clone, Debug, PartialEq)]
enum Save {
    Ready,
    Writing,
    Checking,
    Finished(bool),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Work {
    Write,
    Check,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Event {
    Started,
    Verified,
    Failed,
}

impl Feature for Save {
    type ExpectedReply = ();
    fn expected(_: &Self::Work) {}
    fn accepts(&self, _: u64, _: &(), _: &Self::Reply) -> bool {
        true
    }
    const SCHEMA: &'static str = "demo.save/v1";
    type Intent = ();
    type Work = Work;
    type Reply = bool;
    type Fact = Event;
    type Metric = Event;
    type View = Option<bool>;

    fn view(&self) -> Option<bool> {
        match self {
            Self::Finished(ok) => Some(*ok),
            _ => None,
        }
    }

    fn reduce(&mut self, input: &Input<(), bool>, cx: &mut Context<Work, Event>) {
        match (&*self, input) {
            (Self::Ready, Input::Send(())) => {
                cx.fact(Event::Started);
                cx.run(Work::Write);
                *self = Self::Writing;
            }
            (Self::Writing, Input::Receive { reply: true, .. }) => {
                cx.run(Work::Check);
                *self = Self::Checking;
            }
            (Self::Writing | Self::Checking, Input::Receive { reply, .. }) => {
                cx.fact(if *reply {
                    Event::Verified
                } else {
                    Event::Failed
                });
                *self = Self::Finished(*reply);
            }
            _ => unreachable!("a single operation has one start and one reply per task"),
        }
    }

    fn metrics(&self, _: &Input<(), bool>, step: &Step<Work, Event>) -> Vec<Event> {
        step.facts.clone()
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let limit = NonZeroUsize::new(3).unwrap();
    let mut qa = Recorder::new(Save::Ready, limit);
    let mut sink = Metrics::new(limit);
    sink.set_enabled(true);
    let mut guarded_steps = 0;
    let (verified, stored) = run_operation(
        (),
        |input| qa.dispatch(input),
        Vec::new(),
        |mut stored, work| async move {
            let bytes = b"synthetic local draft";
            let ok = match work {
                Work::Write => {
                    stored.extend_from_slice(bytes);
                    true
                }
                Work::Check => stored == bytes,
            };
            Ok::<_, Infallible>((stored, ok))
        },
        |events| {
            // The intermediate write reply has no metrics and still reaches this guard.
            guarded_steps += 1;
            sink.extend(events);
            Ok(())
        },
    )
    .await
    .unwrap();
    assert!(verified);
    assert_eq!(guarded_steps, 3);
    assert_eq!(sink.drain().events, [Event::Started, Event::Verified]);

    drop(stored);
    let tape = qa.finish();
    assert_eq!(tape.replay().unwrap(), Save::Finished(true));
    assert!(sink.drain().events.is_empty());
    println!(
        "verified {} steps, 2 live metrics, 0 replay metrics",
        tape.steps()
    );
}
