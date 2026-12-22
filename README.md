# rust-state

Write a synchronous Rust rule, return work to the caller and feed the result
back into the same store. The default crate has no normal dependencies.

## Try a draft autosave

Run this from the checkout with the pinned Rust toolchain installed.

```sh
cargo run --locked --offline --manifest-path consumers/autosave/Cargo.toml
```

The [draft rule](consumers/autosave/src/lib.rs) starts a timer for each edit.
This [caller](consumers/autosave/src/main.rs) advances a manual clock, returns
the timer's ID and checks the revision visible to the UI.

```rust
use autosave_consumer::{Draft, WaitMs};
use rust_state::{Effect, Input, Store};

let mut store = Store::new(Draft::default());
let edit = store.send(8);
let [Effect::Run { id, work }] = edit.step.effects.as_slice() else {
    panic!("expected one timer");
};
let WaitMs(delay) = *work;
let now = edit.step.time_ms + u64::from(delay);
let done = store.dispatch_at(now, Input::Receive { id: *id, reply: () });
assert_eq!(done.view, 8);
assert!(store.pending().is_empty());
```

The program prints `save requested for revision 8 after 300 ms`. A second edit
replaces the first timer. [TestStore](consumers/autosave/src/lib.rs) checks
that even a late reply from the first timer cannot trigger a save.

## Run the same rule with a driver

[Two panes](tests/parallel.rs) exercises the same rule twice. The pure test controls
the clock and replies. The live test starts two loads, cancels one, observes the
other from two subscriptions and drains one metric. Replay runs without a driver.
The example records synthetic inputs only.

Metrics start **disabled**. In the example, `Loaded` carries a pane and a
timestamp. `Feature::metrics` reads `step.facts` and exports only the pane.
Choose one writer after consent.

- With `Engine`, call `engine.enable_metrics(true)`. The engine records each
  transition once, even with two subscribers. Read `engine.drain_metrics()`.
- With your own `Store` driver, enable a `Metrics` buffer and call
  `buffer.record_all(tx.metrics)` once after dispatch, before publishing the
  view. Choose `SharedMetrics` when a separate exporter calls `drain()`.

Both buffers keep the latest 64 events by default and count evictions.
Disabling metrics clears the buffer and loss counter. Replaying a recording
lets tests inspect the derived events without exporting any of them again.
Recordings retain inputs and full state checkpoints. Use synthetic data.

```sh
cargo test --locked --test parallel --features runtime,qa
```

For an application, start with [the session example](demo/examples/session.rs).
Use `Engine::start` for live work. Enable `runtime,qa` for trusted synthetic
fixtures. Both `Engine::record` and `Calls::record` take `QaMode` (Full or Compact)
and `QaLimits` (frame count, encoded bytes and checkpoint interval). They return
the same v3 `QaTape` on finish. A checkpoint or frame that cannot fit interrupts
capture and reports an error without interrupting the business operation.
A fact is an output of one step. Use it to derive an allowlisted metric or route
a command to a parent. Keep durable receipts in state or storage. A slow stream
reader can skip views.

## Choose a driver by ownership

Use a [Hub](src/hub.rs) inside an existing owner or an [Engine](src/runtime/engine.rs)
for an asynchronous session. An intent produces a decision even if the view is unchanged.
Use `observe().await` for one snapshot and its event cursor, then consume the returned streams.
On a gap, observe again. Durable writes need a product-owned command ID and a receipt.

| Run with `cargo run --locked --features runtime --example NAME` | Contract |
| --- | --- |
| [serial_write](examples/serial_write.rs) | A lost receipt blocks another write until reconciliation. |
| [shared_request](examples/shared_request.rs) | Join one request, detach one caller, and release it after the final withdrawal. |
| [host_lease](examples/host_lease.rs) | Correct a rejected receipt and acknowledge a transferred resource once. |
| [lagging_reader](examples/lagging_reader.rs) | Apply ordered edits and recover an independent slow reader. |

[Driver contracts](tests/driver_contracts.rs) cover failures and cancellation.
[Cross-driver fixtures](tests/conformance.rs) compare the same steps through five owners.
The [guide](docs/guide.md) describes explicit shutdown, typed replies and opt-in recording.

## Use it in your project

From your Cargo project, pin the current public commit.

```sh
url=https://github.com/EverglowStudio/rust-state.git
rev=$(git ls-remote "$url" refs/heads/main | cut -f1)
cargo add rust-state --git "$url" --rev "$rev"
```

Implement [Feature](src/lib.rs) for your own state. `Draft` and `WaitMs`
belong to the example. `send` and `receive` leave the clock unchanged.
Use `dispatch_at` to advance time. See the [lookup test](tests/lookup.rs)
for replacing work with `run_latest` and clearing it with `cancel_slot`.
The feature can clear an empty slot. In `TestStore`, `e.cancel_slot(…)`
asserts an actual cancellation. Expect no effects with `|_| {}` for a second
clear. Deliver a superseded task ID with `s.late(…)` to check that the old
result cannot change the view.

| Need | Start here |
| --- | --- |
| Two independent tasks, late replies and replay | [TestStore::record](tests/parallel.rs) checks every output and returns every step. Choose a generous step limit. Each input counts, including ignored replies. A clock advance alone consumes no step. |
| A serial operation on your own executor | [run_operation](consumers/autosave/tests/operation.rs) |
| Typed tests | `Recorder` and `TestStore::record` are in-memory oracles with a step limit. Enable `serde` for field-level fault injection. |
| Persistent QA recordings | Enable `qa` for `QaRecorder` and the binary `QaTape` format. [Verify a replay](demo/examples/replay.rs) using synthetic inputs only. |
| Shared requests or subscriptions | Enable `runtime` for [Calls](tests/in_flight.rs) and [Engine](src/runtime/mod.rs). |
| Swift, Kotlin, Web, Electron or HarmonyOS | The [search demo](demo/Cargo.toml) has its own workspace and lockfile. Only the demo uses UniFFI. |

Run [tools/check.sh](tools/check.sh) for the feature matrix, consumer and demo.
[中文指南](docs/guide.md) · [设计](docs/design.md) · [五端示例](docs/platforms.md) · [参考实现](docs/evidence.md)

Licensed under [MPL-2.0](LICENSE). Dependencies retain their own licenses.
