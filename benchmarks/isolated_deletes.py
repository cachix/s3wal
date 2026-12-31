"""Summarize an isolated_receipt_deletes log and optional RustFS sync traces."""

import argparse
import csv
import json
import os
import re
import subprocess
import sys
from pathlib import Path


def measure(log, trace, paths=False):
    """Run on a fresh local server, keeping the build outside CPU accounting."""
    import compare

    build = compare.output(
        "cargo", "test", "--release", "--locked", "--lib", "--features", "receipt-profile",
        "--no-run", "--message-format=json-render-diagnostics",
    )
    (binary,) = (
        item["executable"] for item in map(json.loads, build.splitlines())
        if item.get("executable") and item["target"]["name"] == "s3wal"
    )
    env = dict(os.environ, S3WAL_BENCH_RTT_MS="0")
    env.pop("S3WAL_RUSTFS_SYNC_TRACE", None)
    env.pop("S3WAL_RUSTFS_SYNC_PATHS", None)
    if trace is not None:
        env["S3WAL_RUSTFS_SYNC_TRACE"] = str(trace)
        if paths:
            env["S3WAL_RUSTFS_SYNC_PATHS"] = "1"
    cpus = sorted(os.sched_getaffinity(0))
    with log.open("x") as stream:
        before = compare.sample(cpus)
        subprocess.run(
            ["bash", "benchmarks/rustfs.sh", binary, "isolated_receipt_deletes",
             "--ignored", "--nocapture"],
            env=env,
            stdout=stream,
            stderr=subprocess.STDOUT,
            check=True,
        )
        after = compare.sample(cpus)
        outside = compare.accounting(before, after, cpus, [])["outside"]
        print(f"outside_cpu_pct={outside * 100:.2f}", file=stream)
    print(f"Outside CPU use over the run was {outside:.1%}", file=sys.stderr)
    if outside > compare.MAX_OUTSIDE:
        print("Busy host. Repeat on a quieter machine for idle timings.", file=sys.stderr)


def sync_calls(directory, changes=None):
    # strace -ff keeps each thread's syscalls on complete lines. Both
    # timestamps and durations are seconds with six fractional digits.
    pattern = re.compile(r"(\d+\.\d{6}) (fsync|fdatasync)\(\d+(?:<(.+)>)?\)\s+= 0 <(\d+\.\d{6})>")
    for path in directory.glob("sync.*"):
        for line in path.read_text().splitlines():
            if "fsync(" not in line and "fdatasync(" not in line:
                if changes is not None and " = 0 <" in line:
                    changes.append(line)
                continue
            match = pattern.fullmatch(line)
            if not match:
                raise ValueError(f"failed or incomplete sync call in {path}")
            stamp, op, name, duration = match.groups()
            if changes is not None and name is None:
                raise ValueError("path attribution requires a trace recorded with --paths")
            start = int(stamp.replace(".", ""))
            yield start, start + int(duration.replace(".", "")), op, name or ""


def overlap(calls, start, end):
    """Count intersecting calls and measure their union within one request."""
    counts = dict(fsync=0, fdatasync=0, sync_active_us=0)
    covered = start
    for a, b, op, _ in calls:
        if a >= end:
            break
        if b <= start:
            continue
        counts[op] += 1
        counts["sync_active_us"] += max(0, min(b, end) - max(a, covered))
        covered = max(covered, b)
    return counts


def parse(log, trace=None, paths=False):
    if "test result: ok. 1 passed; 0 failed;" not in log or "test result: FAILED" in log:
        raise ValueError("expected one successful benchmark")
    if paths and trace is None:
        raise ValueError("--paths requires --trace")
    changes = [] if paths else None
    calls = sorted(sync_calls(trace, changes)) if trace is not None else None
    if paths:
        from rustfs_sync import attribute, recovery_events

        events = list(recovery_events(changes))
    outside = re.search(r"^outside_cpu_pct=([\d.]+)$", log, re.M)
    pattern = (
        r"^isolated trial=(\d+) keys=(\d+) present=(true|false) "
        r"start_us=(\d+) end_us=(\d+) elapsed_us=(\d+)$"
    )
    rows = []
    previous_end = 0
    for trial, keys, present, a, b, duration in re.findall(pattern, log, re.M):
        start, end, elapsed = map(int, (a, b, duration))
        if start < previous_end or end <= start or elapsed <= 0:
            raise ValueError(f"invalid or overlapping request interval in trial {trial}")
        if abs(end - start - elapsed) > 1000:
            raise ValueError(
                f"trial {trial} present={present} measured {end - start} us on the wall "
                f"clock and {elapsed} us on the monotonic clock. The limit is 1000 us "
                "difference. Retry on a quieter host with fresh output paths."
            )
        previous_end = end
        row = dict(trial=int(trial), keys=int(keys), present=present, elapsed_us=elapsed)
        if outside:
            row["outside_cpu_pct"] = float(outside[1])
        if calls is not None:
            row.update(overlap(calls, start, end))
        if paths:
            expected_keys = int(keys) if present == "true" else 0
            phases = attribute(calls, events, start, end, expected_keys)
            for name, group in phases.items():
                row[name + "_syncs"] = len(group)
                row[name + "_active_us"] = overlap(group, start, end)["sync_active_us"]
            receipt = sorted(call for group in phases.values() for call in group)
            row["receipt_active_us"] = overlap(receipt, start, end)["sync_active_us"]
            row["other_syncs"] = row["fsync"] + row["fdatasync"] - len(receipt)
        rows.append(row)
    expected = [
        (i, n, present)
        for i, n in enumerate((256, 1000, 1000, 256))
        for present in ("true", "false")
    ]
    if [(r["trial"], r["keys"], r["present"]) for r in rows] != expected:
        raise ValueError("expected four complete pairs of present and absent deletes")
    if calls is not None and not any(r["sync_active_us"] for r in rows):
        raise ValueError("no sync calls overlap the benchmark")
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path, help="test log to read, or to create with --run")
    parser.add_argument("--run", action="store_true", help="start a fresh local RustFS on Linux")
    parser.add_argument("--trace", type=Path, help="directory from S3WAL_RUSTFS_SYNC_TRACE")
    parser.add_argument("--paths", action="store_true", help="verify the RustFS 1.0.6 delete sequence by pathname")
    args = parser.parse_args()
    if args.paths and not args.trace:
        parser.error("--paths requires --trace")
    if args.run:
        measure(args.log, args.trace, args.paths)
    rows = parse(args.log.read_text(), args.trace, args.paths)
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
