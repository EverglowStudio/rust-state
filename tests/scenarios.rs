#![cfg(feature = "testing-explore")]
use rust_state::{
    Admission, Context, Feature, Input, Recorder, Scenario, Step, Store, TaskId, TaskSnapshot,
    TestStore, explore,
};
use std::{num::NonZeroUsize, panic::catch_unwind};

#[derive(Default, Clone, PartialEq)]
struct Job {
    pending: Option<TaskId>,
    closing: Option<TaskId>,
    accepted: u64,
    headless: bool,
}

#[derive(Clone)]
enum Command {
    Start,
    Withdraw,
    Drained(TaskId),
    Note,
}

impl Feature for Job {
    const SCHEMA: &'static str = "synthetic.jobs/v3";
    type Intent = Command;
    type Work = bool;
    type Reply = bool;
    type ExpectedReply = bool;
    type Fact = bool;
    type Metric = ();
    type View = bool;

    fn view(&self) -> bool {
        assert!(!self.headless);
        self.pending.is_some()
    }
    fn expected(work: &bool) -> bool {
        *work
    }
    fn accepts(&self, _: TaskId, expected: &bool, reply: &bool) -> bool {
        expected == reply
    }
    fn reduce(&mut self, input: &Input<Command, bool>, cx: &mut Context<bool, bool>) {
        match input {
            Input::Send(Command::Start) => {
                cx.run_latest(&mut self.pending, true);
            }
            Input::Send(Command::Withdraw) if self.closing.is_none() => {
                if let Some(id) = self.pending.take() {
                    cx.drain(id);
                    self.closing = Some(id);
                }
            }
            Input::Send(Command::Drained(id)) if cx.drained(*id) => self.closing = None,
            Input::Send(Command::Note) => cx.notify(false),
            Input::Receive { .. } => {
                self.accepted += 1;
                self.pending = None;
                cx.fact(true);
            }
            _ => {}
        }
    }
}

fn valid(
    job: &Job,
    tasks: TaskSnapshot<'_, Job>,
    _: &Step<bool, bool>,
) -> Result<(), &'static str> {
    if tasks.active.iter().ne(job.pending.iter())
        || tasks.expected.values().any(|expected| !*expected)
    {
        return Err("pending");
    }
    if tasks.draining.iter().ne(job.closing.iter()) {
        return Err("closing");
    }
    Ok(())
}

fn rejects_completion(
    job: &Job,
    tasks: TaskSnapshot<'_, Job>,
    step: &Step<bool, bool>,
) -> Result<(), &'static str> {
    valid(job, tasks, step)?;
    if job.accepted > 0 {
        return Err("accepted");
    }
    Ok(())
}

#[test]
fn withdraw_is_distinct_from_completed_cleanup() {
    let mut s = TestStore::new(Job::default(), false).with_check(valid);
    let id = s.send(Command::Start, |e| {
        *e.view = true;
        e.run_latest(|job| &mut job.pending, true)
    });
    s.invalid_reply(id, false);
    s.withdraw(id, Command::Withdraw, |e| {
        e.state.pending = None;
        e.state.closing = Some(id);
        *e.view = false;
    });
    s.late(id, true);
    s.drained(id, Command::Drained(id), |e| e.state.closing = None);
    s.send(Command::Drained(id), |_| {});
    s.finish();
}

#[test]
fn prefix_requires_exact_active_and_draining_sets_even_with_duplicates() {
    fn script() -> TestStore<Job> {
        let mut s = TestStore::new(Job::default(), false);
        let id = s.send(Command::Start, |e| {
            *e.view = true;
            e.run_latest(|job| &mut job.pending, true)
        });
        s.withdraw(id, Command::Withdraw, |e| {
            e.state.pending = None;
            e.state.closing = Some(id);
            *e.view = false;
        });
        s.send(Command::Start, |e| {
            *e.view = true;
            e.run_latest(|job| &mut job.pending, true)
        });
        s
    }
    script().finish_prefix(&[2], &[1]);
    for (active, draining) in [
        (&[1][..], &[2][..]),
        (&[2], &[]),
        (&[2, 2], &[1]),
        (&[], &[1]),
    ] {
        assert!(catch_unwind(|| script().finish_prefix(active, draining)).is_err());
    }
}

#[test]
fn named_omissions_do_not_weaken_admission_or_task_accounting() {
    let mut s = Scenario::new(Job::default(), &["pending", "closing"], &["busy"]).with_check(valid);
    let id = s.step(5, Input::Send(Command::Start), Admission::Applied, |e| {
        let id = e.run(true);
        e.state.field("pending", |job| job.pending, Some(id));
        e.state.omit("closing");
        e.view.field("busy", |v| *v, true);
        id
    });
    for (time, reply, admission) in [
        (4, true, Admission::TimeWentBack),
        (6, false, Admission::InvalidReply),
    ] {
        s.step(time, Input::Receive { id, reply }, admission, |e| {
            e.state.field("pending", |job| job.pending, Some(id));
            e.state.omit("closing");
            e.view.omit("busy");
        });
    }
    s.finish_prefix(&[id], &[]);

    let mut headless = Scenario::headless(
        Job {
            headless: true,
            ..Default::default()
        },
        &["pending"],
    );
    headless.step(2, Input::Send(Command::Note), Admission::Applied, |e| {
        e.notify(false);
        e.state.field("pending", |job| job.pending, None);
    });
    headless.finish();
}

#[test]
fn omissions_are_explicit_and_cannot_hide_unexpected_work_or_a_bad_projection() {
    for defect in 0..5 {
        let failure = catch_unwind(|| {
            let mut s = Scenario::new(Job::default(), &["pending", "closing"], &["busy"]);
            s.step(0, Input::Send(Command::Start), Admission::Applied, |e| {
                if defect != 0 {
                    e.run(true);
                }
                if defect != 1 {
                    e.state.omit("pending");
                }
                if defect == 2 {
                    e.state.omit("pending");
                }
                e.state.omit(if defect == 3 { "typo" } else { "closing" });
                e.view.field("busy", |v| *v, defect != 4);
            });
            s.finish_prefix(&[1], &[]);
        });
        assert!(failure.is_err());
    }
}

#[test]
fn same_property_runs_in_strict_scenario_replay_and_seeded_shrinking() {
    let input = |choice: u64, s: &Store<Job>| {
        let at = s.sequence() + 10;
        (
            at,
            match s.sequence() {
                2 => Input::Send(Command::Start),
                5 => Input::Receive { id: 1, reply: true },
                _ if choice & 1 == 0 => Input::Send(Command::Drained(0)),
                _ => Input::Send(Command::Note),
            },
        )
    };
    let failure = explore(Job::default(), 42, 10, input, rejects_completion).unwrap_err();
    let again = explore(Job::default(), 42, 10, input, rejects_completion).unwrap_err();
    assert!(
        again
            .steps
            .iter()
            .map(|step| step.choice)
            .eq(failure.steps.iter().map(|step| step.choice))
    );
    assert_eq!(failure.property, "accepted");
    assert_eq!(failure.steps.len(), 2);
    assert_eq!(
        (failure.steps[0].time_ms, failure.steps[1].time_ms),
        (12, 15)
    );
    assert_ne!(failure.steps[0].choice, failure.steps[1].choice);
    assert!(matches!(
        failure.steps[0].input,
        Input::Send(Command::Start)
    ));
    assert!(matches!(
        failure.steps[1].input,
        Input::Receive { id: 1, reply: true }
    ));
    failure.assert_reproduces(Job::default(), rejects_completion);
    failure.assert_fixed(Job::default(), valid);
    assert!(catch_unwind(|| failure.assert_reproduces(Job::default(), valid)).is_err());
    assert!(catch_unwind(|| failure.assert_fixed(Job::default(), rejects_completion)).is_err());

    let mut r = Recorder::new(Job::default(), NonZeroUsize::new(2).unwrap());
    for event in failure.steps {
        let _ = r.dispatch_at(event.time_ms, event.input);
    }
    let tape = r.finish();
    let divergence = tape
        .replay_with(&[], &[], Some(rejects_completion))
        .err()
        .unwrap();
    assert_eq!(
        (divergence.seq, divergence.path.as_str()),
        (2, "after.accepted")
    );
    assert_eq!(tape.replay_with(&[], &[], Some(valid)).unwrap().accepted, 1);

    assert!(
        catch_unwind(|| {
            let mut s = TestStore::new(Job::default(), false).with_check(rejects_completion);
            let id = s.send(Command::Start, |e| {
                *e.view = true;
                e.run_latest(|job| &mut job.pending, true)
            });
            s.receive(id, true, |e| {
                e.state.pending = None;
                e.state.accepted = 1;
                *e.view = false;
                e.fact(true);
            });
            s.finish();
        })
        .is_err()
    );
    assert!(
        catch_unwind(|| {
            let mut s =
                Scenario::headless(Job::default(), &["accepted"]).with_check(rejects_completion);
            let id = s.step(12, Input::Send(Command::Start), Admission::Applied, |e| {
                e.state.field("accepted", |job| job.accepted, 0);
                e.run(true)
            });
            s.step(
                15,
                Input::Receive { id, reply: true },
                Admission::Applied,
                |e| {
                    e.state.field("accepted", |job| job.accepted, 1);
                    e.fact(true);
                },
            );
            s.finish();
        })
        .is_err()
    );
}
