//! A shared call has one admission decision. Its terminal rule cannot request
//! further work. Keep the same pure rules for direct Store dispatch and replay.
use crate::{Context, Feature, Input, TaskId};

/// A new job or one business decision, never both. Invalid denotes an input
/// outside the shared-call protocol, including unsupported fixture commands.
pub enum CallStart<W, F> {
    Run(W),
    Decide(F),
    Invalid,
}

pub trait CallFeature: Feature {
    /// Only retain the proposed task ID when returning Run.
    fn start(
        &mut self,
        intent: &Self::Intent,
        next: TaskId,
        at_ms: u64,
    ) -> CallStart<Self::Work, Self::Fact>;

    /// Recognize a withdrawal, checking any extra scope evidence.
    fn withdrawal(&self, intent: &Self::Intent) -> Option<TaskId>;

    /// Called for an accepted reply or withdrawal of an active task. No
    /// executor or effect buffer is exposed to the terminal rule.
    fn end(&mut self, input: &Input<Self::Intent, Self::Reply>, at_ms: u64) -> Option<Self::Fact>;
}

/// Delegate Feature::reduce here for deterministic Store dispatch and replay.
/// The live registry invokes this same restricted interpreter directly.
pub fn reduce_call<S: CallFeature>(
    state: &mut S,
    input: &Input<S::Intent, S::Reply>,
    cx: &mut Context<S::Work, S::Fact>,
) {
    if let Input::Send(intent) = input {
        if let Some(id) = state.withdrawal(intent) {
            if !cx.tasks.active.contains(&id) {
                return;
            }
            cx.cancel(id);
        } else {
            let next = cx.tasks.last.checked_add(1).expect("task ID exhausted");
            match state.start(intent, next, cx.now_ms()) {
                CallStart::Run(work) => {
                    cx.run(work);
                }
                CallStart::Decide(fact) => cx.fact(fact),
                CallStart::Invalid => {}
            }
            return;
        }
    }
    if let Some(fact) = state.end(input, cx.now_ms()) {
        cx.fact(fact);
    }
}
