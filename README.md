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

Metrics start **disabled**. Call `set_enabled(true)` on your `Metrics` buffer
after consent. Choose `SharedMetrics::default()` for a writer and a separate
exporter. Move `tx.metrics` to `record_all` once in the live writer, before
notifying views. One exporter calls `drain()`. Both defaults keep the latest
64 events and count evictions. `set_enabled(false)` clears both. No replay
writes to this buffer. Recording limits count steps, not bytes. Each recorded
step includes a full state checkpoint. Keep traces small and synthetic.

```sh
cargo test --locked --test parallel --features runtime
```

For an application, start with [the session example](demo/examples/session.rs).
Use `Engine::start` for live work and `Engine::record` only for trusted fixtures.
A fact is an output of one step. Use it to derive an allowlisted metric or route
a command to a parent. Keep durable receipts in state or storage. A slow stream
reader can skip views.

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

| Need | Start here |
| --- | --- |
| Two independent tasks, late replies and replay | [TestStore::record](tests/parallel.rs) checks every output and returns every step. The test fails if it exceeds the limit. Use synthetic data only. |
| A serial operation on your own executor | [run_operation](consumers/autosave/tests/operation.rs) |
| Serializable transitions and recordings | Enable `serde`. [Verify a replay](demo/examples/replay.rs) using synthetic inputs only. |
| Shared requests or subscriptions | Enable `runtime` for [Calls](tests/in_flight.rs) and [Engine](src/runtime/mod.rs). |
| Swift, Kotlin, Web, Electron or HarmonyOS | The [search demo](demo/Cargo.toml) has its own workspace and lockfile. Only the demo uses UniFFI. |

Run [tools/check.sh](tools/check.sh) for the feature matrix, consumer and demo.
[中文指南](docs/guide.md) · [设计](docs/design.md) · [五端示例](docs/platforms.md) · [参考实现](docs/evidence.md)

Licensed under [MPL-2.0](LICENSE). Dependencies retain their own licenses.
