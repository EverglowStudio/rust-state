#!/usr/bin/env python3
"""Build two isolated git snapshots, then collect alternating process pairs."""

import argparse
import hashlib
import json
import math
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CASES = ("search", "shared", "calls", "scroll", "close", "retry", "expiry")


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def revision(ref):
    return output("git", "rev-parse", "--verify", "--end-of-options", ref + "^{commit}")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def add_codec(source):
    # Only the disposable benchmark package gains a JSON dev dependency.
    # Keep each original lock intact apart from adding the pinned codec graph.
    manifest = source / "Cargo.toml"
    lock = source / "Cargo.lock"
    original = manifest.read_text()
    marker = "[dev-dependencies]\n"
    text = lock.read_text()
    if original.count(marker) != 1:
        raise ValueError("expected one dev dependency table")
    if '\nserde_json =' not in original:
        manifest.write_text(original.replace(marker, marker + 'serde_json = "1"\n'))
    sections = text.split("[[package]]")
    own = next(block for block in sections if '\nname = "rust-state"\n' in block)
    if '"serde_json"' in own:
        return
    text = text.replace(own, own.replace(' "serde",\n', ' "serde",\n "serde_json",\n'))
    packages = (source / "demo/Cargo.lock").read_text().split("[[package]]")
    for name in ("itoa", "memchr", "serde_json", "zmij"):
        if f'\nname = "{name}"\n' not in text:
            entry = next(p for p in packages if f'\nname = "{name}"\n' in p)
            text = text.rstrip() + "\n\n[[package]]" + entry
    lock.write_text(text)


def build(args, side, rev, temp):
    source = temp / side
    source.mkdir()
    archive = temp / (side + ".tar")
    subprocess.run(["git", "archive", "--format=tar", "-o", archive, rev],
                   cwd=ROOT, check=True)
    subprocess.run(["tar", "-xf", archive, "-C", source], check=True)
    archive.unlink()
    meta = {"commit": rev, "lock": sha(source / "Cargo.lock"),
            "demo_lock": sha(source / "demo/Cargo.lock")}
    add_codec(source)
    meta["fixture_lock"] = sha(source / "Cargo.lock")
    shutil.copytree(HERE / "src", source / "examples/state_cost")
    flags = "--check-cfg=cfg(candidate)"
    features = "runtime,serde"
    if side == "new":
        flags += " --cfg=candidate"
        features = "runtime,qa"
    target = args.target / side
    env = dict(os.environ, RUSTUP_TOOLCHAIN=output("rustup", "show", "active-toolchain").split()[0],
               CARGO_TARGET_DIR=str(target), CARGO_INCREMENTAL="0",
               CARGO_BUILD_JOBS="2", RUSTFLAGS=flags)
    env.pop("CARGO_ENCODED_RUSTFLAGS", None)
    cmd = ["cargo", "check" if args.check_only else "build", "--release",
           "--locked", "--offline", "--features", features, "--example", "state_cost",
           "--message-format=json-render-diagnostics"]
    print(f"{side} {rev} {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, cwd=source, env=env, text=True, stdout=subprocess.PIPE, check=True)
    meta.update(features=features, rustflags=flags, command=cmd, toolchain=env["RUSTUP_TOOLCHAIN"])
    if args.check_only:
        return None, meta
    artifacts = [json.loads(line) for line in proc.stdout.splitlines()]
    binary = next(Path(item["executable"]) for item in artifacts
                  if item["reason"] == "compiler-artifact" and item["target"]["name"] == "state_cost")
    meta["executable_sha256"] = sha(binary)
    return binary, meta


def positive(value):
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return n


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    for option in ("old", "new"):
        p.add_argument("--" + option, required=True, help="git commit or ref")
    for option in ("target", "out"):
        p.add_argument("--" + option, required=True, type=Path)
    p.add_argument("--check-only", action="store_true", help="compile checks only, no execution")
    for key, default in (("pairs", 3), ("samples", 21), ("warmup", 4), ("cycles", 12),
                         ("frames", 64), ("bytes", 32 * 1024 * 1024), ("interval", 8)):
        p.add_argument("--" + key, type=positive, default=default)
    p.add_argument("--rows", type=positive, nargs="+", default=[20, 1000, 10000])
    p.add_argument("--cases", choices=CASES, nargs="+", default=list(CASES))
    args = p.parse_args()
    if args.pairs < 3 or args.samples < 3:
        p.error("at least three pairs and three samples per process are required")
    if len(set(args.cases)) != len(args.cases) or len(set(args.rows)) != len(args.rows):
        p.error("duplicate cases or row counts")
    args.target = args.target.resolve()
    args.out = args.out.resolve()
    if args.out.exists():
        p.error("use a new output directory to preserve prior evidence")
    if args.target == args.out or args.target.is_relative_to(args.out):
        p.error("the target directory must be outside the output directory")
    return args


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")


def expected(case, rows, cycles):
    # Independent of Rust feature and driver counters. Tuple order is stable
    # and checked for every measured sample, including candidate-only modes.
    fields = ("steps", "runs", "cancels", "facts", "rejected", "completed",
              "closed", "expired", "writes", "acquired", "released")
    counts = {
        "search": (6, 2, 1, 1, 2, 1, 0, 0, 0, 0, 0),
        "shared": (6, 2, 1, 3, 0, 1, 0, 0, 0, 0, 0),
        "calls": (6, 2, 1, 3, 0, 1, 0, 0, 0, 0, 0),
        "scroll": (32, 16, 0, 16, 0, 16, 0, 0, 0, 8, 8),
        "close": (12, 4, 4, 1, 1, 0, 1, 0, 0, 0, 0),
        "retry": (7, 3, 1, 2, 1, 2, 0, 0, 2, 0, 0),
        "expiry": (8, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0),
    }[case]
    peak = 4 if case in ("close", "scroll") else int(case != "expiry")
    result = {key: cycles * count for key, count in zip(fields, counts)}
    result.update(rows=cycles * rows, checksum=cycles * rows * (rows - 1) // 2,
                  peak_active=peak, peak_queue=0 if case == "calls" else peak,
                  peak_draining=4 if case == "close" else 0,
                  peak_leases=4 if case == "scroll" else 0,
                  peak_waiters=2 if case in ("shared", "calls") else 0)
    return result


def distribution(values):
    ordered = sorted(values)
    return {"n": len(values), "min": ordered[0], "max": ordered[-1],
            "p50": ordered[math.ceil(.50 * len(values)) - 1],
            "p95": ordered[math.ceil(.95 * len(values)) - 1]}


def process(args, exe, key, prefix):
    case, rows, mode, side = key
    values = (case, mode, rows, args.cycles, args.frames, args.bytes, args.interval,
              args.warmup, args.samples)
    path = args.out / "raw" / (prefix + ".jsonl")
    with path.open("xb") as data, path.with_suffix(".log").open("xb") as errors:
        child = subprocess.Popen([exe, *map(str, values)], stdout=data, stderr=errors, cwd=args.out)
        _, status, usage = os.wait4(child.pid, 0)
        child.returncode = os.waitstatus_to_exitcode(status)
    if child.returncode:
        raise RuntimeError(f"{prefix} failed ({child.returncode}), see {path.with_suffix('.log')}")
    samples = [json.loads(line) for line in path.read_text().splitlines()]
    if len(samples) != args.samples:
        raise ValueError(f"truncated process output at {path}")
    oracle = expected(case, rows, args.cycles)
    for i, sample in enumerate(samples):
        if sample["outcome"] != oracle or sample["live_after_drop"]:
            raise ValueError(f"business divergence at {path} sample {i}: {sample} expected {oracle}")
        if mode == "live":
            if sample["bytes"] or sample["frames"] or sample["state_clones"]:
                raise ValueError(f"unexpected live recording at {path} sample {i}")
        elif side == "old" and mode == "full" and sample["frames"] != min(oracle["steps"], args.frames):
            raise ValueError(f"unexpected Full suffix at {path} sample {i}")
        if side == "new" and mode != "live":
            if (sample["state_clones"] or sample["retained_states"]
                    or not 0 < sample["bytes"] <= args.bytes
                    or not 0 < sample["frames"] <= args.frames
                    or sample["start_seq"] + sample["frames"] != oracle["steps"]):
                raise ValueError(f"unexpected bounded QA window at {path} sample {i}: {sample}")
        if sample["frames"]:
            sample["ns_per_replayed_frame"] = sample["replay_ns"] / sample["frames"]
        sample["ns_per_step"] = sample["dispatch_ns"] / oracle["steps"]
    stats = {k: distribution([sample[k] for sample in samples])
             for k, v in samples[0].items() if isinstance(v, (int, float))}
    rss = usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    return {"raw": str(path.relative_to(args.out)), "side": side, "case": case,
            "rows": rows, "mode": mode, "peak_rss_bytes": rss,
            "outcome": oracle, "stats": stats}


def compare(groups):
    # Preserve signed per-pair deltas. Report an investigation signal only
    # when all directions agree and the median exceeds baseline run spread.
    comparisons = {}
    for metric in ("dispatch_ns", "drain_ns", "encode_ns", "decode_ns", "replay_ns", "lifecycle_ns"):
        if metric not in groups[0]["old"]["stats"]:
            continue
        for quantile in ("p50", "p95"):
            old = [pair["old"]["stats"][metric][quantile] for pair in groups]
            new = [pair["new"]["stats"][metric][quantile] for pair in groups]
            deltas = [b - a for a, b in zip(old, new)]
            spread = max(old) - min(old)
            median = statistics.median(deltas)
            consistent = min(deltas) > 0 or max(deltas) < 0
            comparisons[f"{metric}.{quantile}"] = {
                "old": old, "new": new, "paired_deltas": deltas, "old_spread": spread,
                "median_delta": median, "investigate": consistent and abs(median) > spread,
            }
    return comparisons


def collect(args, binaries):
    (args.out / "raw").mkdir()
    results = []
    table = ["# Native rust-state cost", "",
             "All times are nanoseconds per sample. RSS is the process high-water mark in bytes.",
             "A dash denotes unavailable data. QA-only modes have no baseline comparator.", "",
             "| Case | Rows | Mode | Side | Pass | Pair | N | Dispatch P50 / P95 | Replay P50 / P95 | Frames | Bytes | Retained states | RSS |",
             "|---|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]

    def run(case, rows, mode, side, stage, pair):
        tag = f"{case}-{rows}-{mode}-{side}-{stage}-{pair}"
        print(tag, flush=True)
        group = process(args, binaries[side], (case, rows, mode, side), tag)
        group.update(stage=stage, pair=pair)
        stats = group["stats"]

        def times(key):
            return f"{stats[key]['p50']} / {stats[key]['p95']}" if key in stats else "-"

        table.append(f"| {case} | {rows} | {mode} | {side} | {stage} | {pair} | {args.samples} | "
                     f"{times('dispatch_ns')} | {times('replay_ns')} | {stats['frames']['p50']} | "
                     f"{stats['bytes']['p50']} | {stats['retained_states']['p50']} | {group['peak_rss_bytes']} |")
        with (args.out / "processes.jsonl").open("a") as stream:
            print(json.dumps(group), file=stream)
        return group

    def paired(case, rows, mode, stage):
        pairs = []
        for pair in range(1, args.pairs + 1):
            sides = ["old", "new"]
            if (pair % 2 == 0) != (stage == "repeat"):
                sides.reverse()
            pairs.append({s: run(case, rows, mode, s, stage, pair) for s in sides})
        return compare(pairs)

    for case in args.cases:
        for rows in (args.rows if case == "search" else [0]):
            for mode in ("live", "full"):
                comparisons = paired(case, rows, mode, "initial")
                record = dict(case=case, rows=rows, mode=mode, initial=comparisons)
                if any(item["investigate"] for item in comparisons.values()):
                    record["repeat"] = paired(case, rows, mode, "repeat")
                results.append(record)
            for pair in range(1, args.pairs + 1):
                run(case, rows, "compact", "new", "absolute", pair)
            save(args.out / "paired.json", results)
            (args.out / "summary.md").write_text("\n".join(table) + "\n")


def main():
    args = parse_args()
    if sys.platform not in ("darwin", "linux"):
        raise SystemExit("RSS normalization requires macOS or Linux")
    args.target.mkdir(parents=True, exist_ok=True)
    args.out.mkdir(parents=True)
    revisions = {"old": revision(args.old), "new": revision(args.new)}
    meta = {"options": vars(args), "rustc": output("rustc", "-vV"), "cargo": output("cargo", "-V"),
            "platform": platform.platform(), "cpu": platform.processor(), "machine": platform.machine(),
            "fixture": {path.name: sha(path) for path in [Path(__file__), *sorted((HERE / "src").glob("*.rs"))]},
            "revisions": revisions}
    binaries = {}
    with tempfile.TemporaryDirectory(dir=args.target, prefix="cost-source-") as directory:
        for side, rev in revisions.items():
            binaries[side], meta[side] = build(args, side, rev, Path(directory))
    save(args.out / "environment.json", meta)
    if not args.check_only:
        collect(args, binaries)


if __name__ == "__main__":
    main()
