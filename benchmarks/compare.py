"""Run a paired s3wal pressure benchmark from the repository root on Linux."""

import argparse
import csv
import json
import os
import platform
import re
import resource
import shutil
import socket
import subprocess
import tempfile
import time
from pathlib import Path

# Repeat each delay in reverse order to expose warmup and drift.
ORDER = [(side, ms) for ms in (5, 30) for side in ("base", "head", "head", "base")]
MAX_OUTSIDE = 0.10
SHM = Path("/dev/shm")


def output(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def revision(name):
    return output("git", "rev-parse", "--verify", "--end-of-options", name + "^{commit}")


def build(work, revisions):
    # Test each library with the same S3 harness. Never switch the user's checkout.
    for side, commit in revisions.items():
        src = work / side
        src.mkdir()
        archive = subprocess.check_output(["git", "archive", "--format=tar", commit])
        subprocess.run(["tar", "-xm", "-C", src], input=archive, check=True)
    shutil.copytree(work / "head/tests/s3", work / "base/tests/s3", dirs_exist_ok=True)
    binaries = {}
    env = dict(os.environ, CARGO_TARGET_DIR=str(work / "target"), CARGO_PROFILE_DEV_DEBUG="0")
    for side in revisions:
        src = work / side
        if binaries:
            # Reuse dependencies, never the first revision's crate or test binary.
            subprocess.run(
                ["cargo", "clean", "--locked", "-p", "s3wal"], cwd=src, env=env, check=True
            )
        messages = output(
            "cargo",
            "test",
            "--locked",
            "--features",
            "test-support",
            "--test",
            "s3",
            "--no-run",
            "--message-format=json-render-diagnostics",
            cwd=src,
            env=env,
        )
        (binary,) = (
            m["executable"]
            for m in map(json.loads, messages.splitlines())
            if m.get("executable") and m["target"]["name"] == "s3"
        )
        binaries[side] = shutil.copy(binary, work / (side + "-s3"))
    return binaries


def cpu_pair(allowed, cores):
    cpus = sorted(allowed)
    if len(cpus) < 2:
        raise ValueError("need two allowed CPUs")
    # Keep the pressure runner's first/middle pair if they are distinct cores.
    middle = len(cpus) // 2
    for other in cpus[middle:] + cpus[:middle]:
        pair = [cpus[0], other]
        selected = {cores[c] for c in pair}
        if len(selected) == 2:
            siblings = [c for c in cores if cores[c] in selected and c not in pair]
            return pair, sorted(siblings)
    raise ValueError("need two physical cores in the allowed CPU set")


def topology():
    cores = {}
    for path in Path("/sys/devices/system/cpu").glob("cpu[0-9]*/topology"):
        cpu = int(path.parent.name[3:])
        cores[cpu] = (path / "thread_siblings_list").read_text().strip()
    return cpu_pair(os.sched_getaffinity(0), cores)


def sample(cpus):
    # /proc/stat guest time is already included in user/nice. Idle and
    # iowait are not CPU work. Include stolen VM time as interference.
    busy = {}
    for line in Path("/proc/stat").read_text().splitlines():
        if re.match(r"cpu\d+ ", line):
            name, *ticks = line.split()
            busy[int(name[3:])] = sum(int(ticks[i]) for i in (0, 1, 2, 5, 6, 7))
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {
        "time": time.monotonic(),
        "load1": os.getloadavg()[0],
        "busy": {c: busy[c] / os.sysconf("SC_CLK_TCK") for c in cpus},
        "children": children.ru_utime + children.ru_stime,
    }


def accounting(before, after, pair, siblings):
    def elapsed(cpus):
        return sum(after["busy"][c] - before["busy"][c] for c in cpus)

    own = after["children"] - before["children"]
    duration = after["time"] - before["time"]
    busy = elapsed(pair)
    adjacent = elapsed(siblings)
    # Charge sibling activity separately so a noisy sibling cannot be
    # hidden by rounding in the accounting of the benchmark processes.
    return {
        "elapsed_s": duration,
        "pair_cpu_s": busy,
        "child_cpu_s": own,
        "sibling_cpu_s": adjacent,
        "outside": (max(0, busy - own) + adjacent) / (len(pair) * duration),
    }


def parse(log, ms, seconds):
    def rows(prefix):
        return [
            {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
            for line in log.splitlines()
            if line.startswith(prefix)
        ]

    if "test result: ok. 1 passed; 0 failed;" not in log:
        raise ValueError("expected one successful audited soak")
    (total,) = rows("soak_writers=")
    (pressure,) = rows("soak_pressure ")
    writers = rows("soak_writer=")
    if (total["soak_writers"], total["rtt_ms"], total["seconds"]) != (32, ms, seconds):
        raise ValueError("unexpected workload")
    if sorted(w["soak_writer"] for w in writers) != list(range(32)):
        raise ValueError("incomplete per-writer results")
    if (pressure["readers"], pressure["get_kib"]) != (2, 256) or not pressure["reads"]:
        raise ValueError("missing background traffic")
    if pressure["elapsed_ms"] != 1000 * seconds + total["drain_ms"]:
        raise ValueError("reader and writer durations disagree")
    if (
        sum(w["completed"] for w in writers) != total["completed"]
        or sum(w["completed"] + w["drained"] for w in writers) != total["batches"]
    ):
        raise ValueError("writer counts disagree with totals")
    return {
        "completed": total["completed"],
        "drain_ms": total["drain_ms"],
        "batches_s": total["completed"] / seconds,
        "fewest": min(w["completed"] for w in writers),
        "gap_ms": max(w["gap_ms"] for w in writers),
        "retries": sum(w["retries"] for w in writers),
        "http_key": total["http"] / total["keys"],
        "read_mib_s": pressure["reads"] * 250 / pressure["elapsed_ms"],
    }


def measure(work, binary, log, pair, ms, seconds):
    env = dict(
        os.environ,
        TMPDIR=str(SHM),
        S3WAL_SOAK_PRESSURE="1",
        S3WAL_SOAK_WRITERS="32",
        S3WAL_SOAK_SECONDS=str(seconds),
        S3WAL_BENCH_RTT_MS=str(ms),
    )
    with log.open("w") as stream:
        subprocess.run(
            [
                "taskset",
                "--cpu-list",
                ",".join(map(str, pair)),
                "bash",
                "benchmarks/rustfs.sh",
                binary,
                "keyed_writer_soak",
                "--ignored",
                "--nocapture",
            ],
            cwd=work / "head",
            env=env,
            stdout=stream,
            stderr=subprocess.STDOUT,
            check=True,
        )
    return parse(log.read_text(), ms, seconds)


def summarize(revisions, rows):
    lines = [
        "## RustFS writer comparison",
        "",
        f"Base `{revisions['base']}` and head `{revisions['head']}`",
        "",
        "| Run | Revision | RTT ms | Batches/s | Fewest | Gap ms | Retries | HTTP/key | Read MiB/s | Outside CPU |",
        "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in rows:
        lines.append(
            "| {run} | {side} | {ms} | {batches_s:.2f} | {fewest} | {gap_ms} | {retries} | "
            "{http_key:.1f} | {read_mib_s:.1f} | {outside:.1%} |".format(**row)
        )
    lines.append("")
    noisy = any(row["outside"] > MAX_OUTSIDE for row in rows)
    if noisy:
        lines.append(
            "**Inconclusive.** Outside CPU use exceeded 10%. Retain the logs and rerun on an idle host."
        )
    else:
        for ms in (5, 30):
            for side in revisions:
                group = [r for r in rows if r["side"] == side and r["ms"] == ms]
                rate = sum(r["batches_s"] for r in group) / len(group)
                gap = max(r["gap_ms"] for r in group)
                lines.append(
                    f"- {ms} ms {side} averaged {rate:.2f} batches/s with a worst gap of {gap} ms."
                )
    return "\n".join(lines) + "\n", noisy


def compare(work, binaries, revisions, results, seconds):
    pair, siblings = topology()
    metadata = {
        "revisions": revisions,
        "seconds": seconds,
        "cpus": pair,
        "siblings": siblings,
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "rustc": output("rustc", "-Vv"),
        "cargo": output("cargo", "-V"),
        "rustfs": output("rustfs", "--version"),
        "cpu_model": next(
            (
                line.split(":", 1)[1].strip()
                for line in Path("/proc/cpuinfo").read_text().splitlines()
                if line.startswith("model name")
            ),
            "unknown",
        ),
        "kernel": platform.release(),
        "cpu_count": os.cpu_count(),
        "order": ORDER,
    }
    (results / "environment.json").write_text(json.dumps(metadata, indent=2) + "\n")
    rows = []
    with (results / "runs.csv").open("w", newline="") as stream:
        for index, (side, ms) in enumerate(ORDER, 1):
            log = results / f"{index}-{side}-{ms}.log"
            print(f"Running {log.name} on CPUs {pair}", flush=True)
            before = sample(pair + siblings)
            stats = measure(work, binaries[side], log, pair, ms, seconds)
            after = sample(pair + siblings)
            row = dict(
                run=index,
                side=side,
                ms=ms,
                **stats,
                **accounting(before, after, pair, siblings),
                load_start=before["load1"],
                load_end=after["load1"],
            )
            if index == 1:
                table = csv.DictWriter(stream, row.keys())
                table.writeheader()
            table.writerow(row)
            stream.flush()
            rows.append(row)
            print(
                f"{stats['batches_s']:.2f} batches/s, {row['outside']:.1%} outside CPU", flush=True
            )
    summary, noisy = summarize(revisions, rows)
    (results / "summary.md").write_text(summary)
    print(summary)
    return int(noisy)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", help="trusted local Git revision to compare with HEAD")
    parser.add_argument("--output", type=Path, help="new directory for logs and results")
    args = parser.parse_args()
    duration = os.environ.get("S3WAL_SOAK_SECONDS", "120")
    if not duration.isdecimal() or int(duration) < 1:
        parser.error("S3WAL_SOAK_SECONDS must be positive")
    if output("stat", "-fc", "%T", SHM) != "tmpfs" or not os.access(SHM, os.W_OK):
        parser.error("need writable tmpfs at /dev/shm")
    revisions = {"base": revision(args.baseline), "head": revision("HEAD")}
    if revisions["base"] == revisions["head"]:
        parser.error("choose a baseline other than HEAD")
    results = args.output or Path("target") / time.strftime("comparison-%Y%m%d-%H%M%S")
    with socket.socket(socket.AF_UNIX) as lock:
        # Abstract sockets disappear automatically, including after a crash.
        try:
            lock.bind("\0s3wal-pressure")
        except OSError as err:
            parser.error(f"cannot reserve the comparison runner ({err})")
        results.mkdir(parents=True)
        print(f"Results in {results.resolve()}", flush=True)
        with tempfile.TemporaryDirectory(prefix="s3wal-compare-") as directory:
            work = Path(directory)
            binaries = build(work, revisions)
            return compare(work, binaries, revisions, results, int(duration))


if __name__ == "__main__":
    raise SystemExit(main())
