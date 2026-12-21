# Native paired cost study

This fixture exercises the released APIs on the same synthetic schedules in
two committed rust-state snapshots. Run from the repository root on a quiet
macOS or Linux machine with Python 3.9+, Git, tar, rustup and the locked Cargo
dependencies cached. Use a dedicated local target and a fresh output directory.

```sh
base="$(mktemp -d)"
python3 tools/cost/run.py --old dae24971 --new HEAD \
  --target "$base/target" --out "$base/check" --check-only
python3 tools/cost/run.py --old dae24971 --new HEAD \
  --target "$base/target" --out "$base/paired"
```

The first command only runs Cargo checks. The second builds and executes
release binaries. Both commands resolve refs to commits and unpack separate
temporary Git archives under the target. Uncommitted product edits are excluded.
The harness comes from the invoking checkout and is fingerprinted separately.
Only the disposable archives receive the benchmark example and a JSON
dev dependency drawn from each revision's demo lock. Every existing locked
version remains pinned. Both sides use the invoking checkout's active Rust
toolchain, two build jobs, incremental compilation disabled, separate Cargo
targets and `--offline --locked`. Builds finish before sampling begins.
No command installs a toolchain or writes into a source checkout.

The baseline adapter targets `dae24971923b2d07ae0fee51c8db68290ca32522`.
The candidate adapter requires the typed expected reply, draining, Calls
ticket and QA APIs. The matching cfg flag and enabled features are recorded.
Only use refs implementing the indicated side's contract.

## Protocol

A sample runs 12 consecutive cycles on one owner, then finishes the recording,
serializes, reads back, strictly replays and drops it where applicable. The
default cap is 64 frames. The v3 encoded modes also use a 32 MiB cap and
eight frames per checkpoint. Raw Full has only a frame cap. All modes must
publish the expected effects and facts and retire every obligation. The
Rust fixture checks intermediate behavior. Python independently checks
business totals, resource peaks and live-state cleanup for every sample.
Any divergence aborts the run and preserves the raw output and error log.

Every process discards four warm-up samples before writing 21 observations.
Each paired workload runs in three adjacent process pairs, first old/new,
then new/old, then old/new. Sample sizes, warm-ups, cycle counts, row counts,
frame limits and clock inputs match across the pair. A timing quantile triggers
an extra pass if every signed delta points the same way and the median delta
exceeds the old quantile's max-minus-min range. The extra pass starts in the
opposite order. Compare the original and repeated results and inspect phase
timings before drawing conclusions. This signal alone cannot establish cause.

Use `--pairs`, `--samples`, `--warmup`, `--cycles`, `--frames`, `--bytes`,
`--interval`, `--rows` and `--cases` to reproduce a smaller investigation.
At least three pairs are required. For longer ownership and eviction checks,
keep the cap small while increasing cycles.

```sh
python3 tools/cost/run.py --old dae24971 --new HEAD \
  --target "$base/target" --out "$base/retention" \
  --cases scroll close shared calls --cycles 256 --samples 9 --frames 32
```

## Comparisons

| Mode | Coverage |
|---|---|
| live | Both sides use Store dispatch or real Calls with recording disabled. The harness requires zero private state clones and no tape. |
| full | Both sides use the in-memory Recorder or Calls recording API. Full v2 and Full v3 preserve the same number of steps. JSON uses the same serializer and includes the checkpoint, inputs, outputs and state. |
| qa-full | Candidate-only byte-bounded Full with canonical CBOR and fixed digests. |
| compact | Candidate-only byte-bounded input and digest frames with periodic checkpoints. |

The two encoded modes are reported separately with alternating process order.
Raw and encoded modes have different wire representations and eviction rules.
Check retained frame counts and start sequences before comparing replay cost.
A raw suffix can be longer than a segment-evicted suffix. A QA interruption
is a failed run. Calls exposes only its native Live and raw Full APIs.
The shared Store script supplies the equivalent input sequence for encoded QA.

| Case | One cycle and independent acceptance conditions |
|---|---|
| search | Supersede a query, deliver its late answer, reject a wrong reply, then accept and inspect all 20, 1,000 or 10,000 ordered row IDs. |
| shared | Two pairs of same-key callers produce one shared success and one final withdrawal. Only two jobs run. |
| calls | Exercise actual Calls admission, two tickets, reversed polling, first withdrawal and last withdrawal. Check registry idleness and source/owner reference counts. Both use logical time zero. |
| scroll | Hold a four-item viewport, move four times, then clear. Eight synthetic 256-byte leases must be acquired and released exactly once. |
| close | Open, issue four reads, close, reject late work, acknowledge four cleanups out of order and close again. Only the last acknowledgement publishes Closed. The old feature keeps the external drain ledger. The candidate also checks framework draining against it. |
| retry | R03-shaped inputs generate a missing command number before dispatch, lose a result after committing it, retry with that number and save under another explicit number. The synthetic host records two writes for three attempts. |
| expiry | R04-shaped inputs supply a preview identity and absolute deadline. Observe deadline minus one millisecond, the boundary, one millisecond after, resume, rejected confirmation, replacement and an old timer. |

## Evidence and limits

* `environment.json` identifies the refs, source and lock hashes, binary
  hashes, active toolchain, flags, platform and full invocation parameters.
* `raw/*.jsonl` contains one row per measured sample. The matching log retains
  stderr. No private inputs or raw recordings are persisted.
* `processes.jsonl` includes per-process sample counts, nearest-rank P50/P95,
  extrema, the verified outcome and peak RSS from `wait4`. RSS is normalized
  to bytes and includes warm-up and replay. It is a process high-water mark.
* `paired.json` retains original and repeated old/new values, signed paired
  deltas, baseline spread and investigation flags. `summary.md` lists all runs.

All durations are measured with a monotonic clock. Dispatch includes owner
setup, assertions, input handling, synchronous projections, synthetic host work
and recorder finalization. Drain time is the sum of the close-to-last-ack
intervals within that sample. Encode, decode, strict replay and total lifecycle
are separate. In the encoded modes dispatch includes canonicalization, decode
checks framing and typed decoding continues during replay. Per-frame figures
in the process summary divide replay time by the retained window length.
The Live Store path explicitly requests a projected transition. Candidate Live
Calls also verifies zero metric projections with consent disabled.

Queue peaks refer to the fixture's outstanding host work. Calls uses no
external queue. State counts track actual Feature instances during dispatch,
in retained raw frames, across replay and after teardown. Encoded tapes hold
bytes, so read those counts alongside serialized sizes. Repeated setup and
teardown must return the tracked objects to zero. This is a native synthetic
workload with one synchronous observer and two shared waiters. It excludes
app storage, remote services, UI rendering, FFI, real media leases and native
scheduler contention. R03 and R04 here supplement the product-level regressions.
