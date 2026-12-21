# Executable runtime examples

Run these native examples from the repository root. Each exits silently on
success and uses assertions to check both normal and interrupted delivery.
Only the `runtime` feature is required.

```sh
cargo run --locked --features runtime --example host_lease
cargo run --locked --features runtime --example shared_request
cargo run --locked --features runtime --example serial_write
cargo run --locked --features runtime --example lagging_reader
```

* [Host lease](host_lease.rs). The host owns the buffer. The engine
  retains an outstanding release across a wrong session, stale generation
  and incorrect lease. A matching receipt settles the request. Resending
  that receipt after a lost response returns `Duplicate`. The host then
  acknowledges it and waits for a clean close. The example uses one trusted
  endpoint, one release type and fixed identities. Real sessions need fresh
  identities and an authenticated adapter.
* [Shared request](shared_request.rs). Two tickets share a single receiver.
  Its sender sees cancellation only when the final unfinished ticket drops.
  A fresh request then completes for both readers. The registry is idle at
  the end of each path. Never poll or drop tickets under its lock.
* [Serial write](serial_write.rs). The driver consumes a move-only permit
  and looks up a private payload. The first simulated server commit loses
  its receipt. A new write, blind resend and unrelated lookup are blocked.
  An explicit check of the original ID confirms the commit and unlocks
  the next write. The in-memory ledger is a test double. Production recovery
  requires durable command IDs and receipts. Live execution here needs no
  `Clone` on work. Recording or exporting work has additional bounds.
* [Lagging reader](lagging_reader.rs). The writer owns a bounded event log
  and the full list. A fast reader applies patches. A slow reader receives
  a gap and restarts at the cursor of an authoritative reset. Closing the
  writer still lets readers consume the final queued patch before EOF.
  In a concurrent adapter, acquire the reset rows and cursor in one commit.
