//! The host owns one buffer. Only its authenticated release endpoint receives
//! this Engine handle. A message cannot choose which endpoint completed it.
use rust_state::{Admission, Context, Disposition, Engine, Feature, Input, TaskId, TaskRef};
use std::num::NonZeroUsize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Release {
    generation: u64,
    lease: u64,
}

#[derive(Default)]
enum Buffer {
    #[default]
    Held,
    Releasing,
    Released,
}

impl Feature for Buffer {
    const SCHEMA: &'static str = "buffer/v1";
    type Intent = Release;
    type Work = Release;
    type ExpectedReply = Release;
    type Reply = Release;
    type View = bool;
    type Fact = ();
    type Metric = ();

    fn expected(work: &Release) -> Release {
        *work
    }
    fn accepts(&self, _: TaskId, expected: &Release, reply: &Release) -> bool {
        matches!(self, Self::Releasing) && reply == expected
    }
    fn view(&self) -> bool {
        matches!(self, Self::Released)
    }
    fn reduce(&mut self, input: &Input<Release, Release>, cx: &mut Context<Release, ()>) {
        match input {
            Input::Send(release) if matches!(self, Self::Held) => {
                *self = Self::Releasing;
                cx.run(*release);
            }
            Input::Receive { .. } => *self = Self::Released,
            _ => {}
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut buffer = Some(vec![0_u8; 32]);
    let engine = Engine::builder(Buffer::default())
        .external(
            91,
            |job| Some(job.generation),
            NonZeroUsize::new(1).unwrap(),
        )
        .start(|_, _, _| async { unreachable!("release belongs to the host") })
        .unwrap();
    let release = Release {
        generation: 3,
        lease: 17,
    };
    engine.dispatch(release).await.unwrap();
    let pending = engine.pending();
    let task = *pending.tasks.values().next().unwrap();
    assert_eq!(pending.work[&task.id], release);
    for old in [
        TaskRef {
            session: 90,
            ..task
        },
        TaskRef {
            generation: 2,
            ..task
        },
    ] {
        assert_eq!(
            engine.complete(old, release).await.unwrap().disposition,
            Some(Disposition::WrongSource)
        );
    }
    let wrong = Release {
        lease: 18,
        ..release
    };
    assert_eq!(
        engine.complete(task, wrong).await.unwrap().disposition,
        Some(Disposition::Rejected(Admission::InvalidReply))
    );
    assert_eq!(engine.disposition(task), Disposition::Outstanding);
    assert!(!engine.snapshot().unwrap().view);

    // Freeze new requests. Finish the one real release and deliver the
    // retained receipt again if the host missed the first response.
    let closing = engine.begin_close();
    drop(buffer.take().unwrap());
    assert_eq!(
        engine.complete(task, release).await.unwrap().disposition,
        Some(Disposition::Accepted)
    );
    assert_eq!(
        engine.complete(task, release).await.unwrap().disposition,
        Some(Disposition::Duplicate)
    );
    assert_eq!(engine.unacknowledged(), [task]);
    assert!(engine.acknowledge(task));
    assert!(!engine.acknowledge(task));
    assert!(buffer.is_none() && engine.snapshot().unwrap().view);
    assert!(closing.wait().await.is_clean());
}
