use super::{Check, Location, check};
use crate::{Feature, Input, Store};
use std::fmt;

/// A synthetic script event. The choice records which scheduling decision
/// selected this input, even when other events are removed by shrinking.
#[derive(Clone)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Scheduled<I, R> {
    pub choice: u64,
    pub time_ms: u64,
    pub input: Input<I, R>,
}

/// Raw, synthetic-only reproducer. Debug output never contains its inputs.
#[derive(Clone)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct FailureScript<I, R> {
    pub seed: u64,
    pub schema: String,
    pub property: String,
    pub steps: Vec<Scheduled<I, R>>,
}

impl<I, R> fmt::Debug for FailureScript<I, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FailureScript")
            .field("seed", &self.seed)
            .field("steps", &self.steps.len())
            .finish_non_exhaustive()
    }
}

fn failure<S: Feature>(
    initial: S,
    steps: &[Scheduled<S::Intent, S::Reply>],
    property: Check<S>,
) -> Option<(Location, &'static str)> {
    let mut store = Store::new(initial);
    for event in steps {
        let step = store.step_at(event.time_ms, &event.input);
        if let Err(path) = check(&store, &step, Some(property)) {
            return Some((Location::of(&store), path));
        }
    }
    None
}

impl<I, R> FailureScript<I, R> {
    /// Assert the first failing property, rather than just successful execution.
    #[track_caller]
    pub fn assert_reproduces<S: Feature<Intent = I, Reply = R>>(
        &self,
        initial: S,
        property: Check<S>,
    ) {
        assert!(self.schema == S::SCHEMA, "script schema mismatch");
        assert!(
            failure(initial, &self.steps, property).map(|(_, path)| path)
                == Some(self.property.as_str()),
            "schema {} failure was not reproduced",
            S::SCHEMA
        );
    }

    /// Require the entire saved schedule to satisfy every invariant after a fix.
    #[track_caller]
    pub fn assert_fixed<S: Feature<Intent = I, Reply = R>>(&self, initial: S, property: Check<S>) {
        assert!(self.schema == S::SCHEMA, "script schema mismatch");
        if let Some((at, path)) = failure(initial, &self.steps, property) {
            panic!("{at} {path}: invariant")
        }
    }
}

/// Generate a deterministic sequence using SplitMix64. The generator selects
/// the synthetic time and input from each choice. Deletion shrinking reruns
/// from the original state without calling the generator, stopping at a
/// 1-minimal reproducer of the same first failing property.
pub fn explore<S: Feature + Clone>(
    initial: S,
    seed: u64,
    max_steps: usize,
    mut generate: impl FnMut(u64, &Store<S>) -> (u64, Input<S::Intent, S::Reply>),
    property: Check<S>,
) -> Result<(), FailureScript<S::Intent, S::Reply>> {
    let mut store = Store::new(initial.clone());
    let mut steps = Vec::new();
    let mut rng = seed;
    for _ in 0..max_steps {
        rng = rng.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        let choice = z ^ (z >> 31);
        let (time_ms, input) = generate(choice, &store);
        let step = store.step_at(time_ms, &input);
        steps.push(Scheduled {
            choice,
            time_ms,
            input,
        });
        if let Err(path) = check(&store, &step, Some(property)) {
            let mut size = steps.len() / 2;
            while size > 0 {
                let mut i = 0;
                while i + size <= steps.len() {
                    let removed = steps.drain(i..i + size).collect::<Vec<_>>();
                    if failure(initial.clone(), &steps, property).map(|(_, name)| name)
                        == Some(path)
                    {
                        i = 0;
                    } else {
                        steps.splice(i..i, removed);
                        i += 1;
                    }
                }
                size /= 2;
            }
            return Err(FailureScript {
                seed,
                schema: S::SCHEMA.to_owned(),
                property: path.to_owned(),
                steps,
            });
        }
    }
    Ok(())
}
