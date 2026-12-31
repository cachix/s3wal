"""Summarize compaction stall or delete batch profiles, one CSV row per trial."""

import argparse
import csv
import json
import re
import sys
from pathlib import Path


def union(requests):
    """Merge overlapping HTTP intervals so parallel work counts once."""
    spans = []
    for start, end in sorted((r["start_ns"], r["end_ns"]) for r in requests):
        if spans and start <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(end, spans[-1][1]))
        else:
            spans.append((start, end))
    return spans


def retry_time(puts):
    """Time from the first 412 response to the next successful PUT response."""
    start = None
    elapsed = 0
    for put in puts:
        if put["status"] == 412 and start is None:
            start = put["end_ns"]
        elif 200 <= put["status"] < 300 and start is not None:
            elapsed += put["end_ns"] - start
            start = None
    if start is not None:
        raise ValueError("unresolved manifest conflict")
    return elapsed // 1000


BATCH_CASES = {(1000, "client"), (1000, 2)} | {
    (size, limit) for size in (128, 256, 512) for limit in (2, 4)
}
PAIR_CASES = {(1000, "client"), (256, 2)}


def batch_metrics(settings, keys, deletes, peak):
    size = settings["size"]
    limit = settings["limit"]
    if (size, "client" if limit is None else limit) not in BATCH_CASES:
        raise ValueError("unexpected delete batch configuration")
    if limit is not None and peak > limit:
        raise ValueError("delete concurrency exceeded its limit")
    # One request retires the obsolete root before individual receipts.
    expected = 1 + (keys + size - 1) // size
    if sum(200 <= r["status"] < 300 for r in deletes) != expected:
        raise ValueError("unexpected number of successful bulk requests")
    metrics = dict(
        batch_size=size,
        delete_limit="client" if limit is None else limit,
        delete_window_us=(max(r["end_ns"] for r in deletes) - deletes[0]["start_ns"]) // 1000,
        longest_delete_us=max(r["end_ns"] - r["start_ns"] for r in deletes) // 1000,
    )
    if settings.get("paired"):
        timeout = settings.get("timeout_secs")
        metrics["timeout_secs"] = "client" if timeout is None else timeout
    return metrics


def summarize(trace, stats):
    calls = trace["calls_ns"]
    attempts = trace["attempts"]
    deletes = [r for r in attempts if r["op"] == "delete"]
    if not calls or not deletes:
        raise ValueError("missing appends or DeleteObjects attempts")
    if len(calls) != stats["appends"] or len(deletes) != stats["deletes"]:
        raise ValueError("incomplete trace")
    spans = union(deletes)
    peak = max(
        sum(a["start_ns"] <= b["start_ns"] < a["end_ns"] for a in deletes)
        for b in deletes
    )
    mode = trace["mode"]
    batch = {}
    if isinstance(mode, dict):
        batch = batch_metrics(mode["batches"], stats["keys"], deletes, peak)
        mode = "batches"
    if mode.endswith("serial") and peak > 1:
        raise ValueError("overlapping serial deletes")
    if mode.startswith("separated"):
        release = trace["release_at"]
        if not release or not 2 <= release <= len(calls) or calls[release - 1][1] > spans[0][0]:
            raise ValueError("early delete")

    def conflicts(role):
        puts = [r for r in attempts if r["op"] == role + "_put"]
        return {
            role + "_412": sum(r["status"] == 412 for r in puts),
            role + "_retry_us": retry_time(puts),
        }

    # There is only one foreground call in progress at any given time.
    writer = [r for r in attempts if r["op"] in ("writer_put", "writer_get", "fragment")]
    rejected = [
        r["start_ns"] for r in writer if r["op"] == "writer_put" and r["status"] == 412
    ]
    retry_calls = [(a, b) for a, b in calls if any(a <= t < b for t in rejected)]
    if mode.startswith("separated") and any(b > spans[0][0] for _, b in retry_calls):
        raise ValueError("writer conflict did not finish before deletion")
    slowest = max(range(len(calls)), key=lambda i: calls[i][1] - calls[i][0])
    start, end = calls[slowest]
    if (end - start) // 1000 != stats["max_us"]:
        raise ValueError("append times differ from trial summary")
    requests = [r for r in writer if start <= r["start_ns"] < end]
    overlap = sum(max(0, min(b, end) - max(a, start)) for a, b in spans)
    if not {"fragment", "writer_put"} <= {r["op"] for r in requests}:
        raise ValueError("missing foreground PUT")
    if any(r["end_ns"] > end for r in requests):
        raise ValueError("foreground request outlived its append")
    fragment = sum(r["end_ns"] - r["start_ns"] for r in requests if r["op"] == "fragment")
    manifest = sum(r["end_ns"] - r["start_ns"] for r in requests if r["op"] != "fragment")
    # Use the start time to avoid preferentially selecting longer calls
    # that merely crossed a phase boundary. Retain the last partial overlap.
    publish = next(r["start_ns"] for r in attempts if r["op"] == "compact_get")
    phases = {"loading": [], "deleting": [], "other": []}
    for a, b in calls:
        if a < publish:
            phase = "loading"
        elif any(x <= a < y for x, y in spans):
            phase = "deleting"
        else:
            phase = "other"
        phases[phase].append((b - a) // 1000)
    return dict(
        mode=mode,
        **batch,
        **stats,
        **conflicts("compact"),
        **conflicts("writer"),
        retry_append_us=max((b - a for a, b in retry_calls), default=0) // 1000,
        peak_deletes=peak,
        delete_active_us=sum(b - a for a, b in spans) // 1000,
        max_index=slowest,
        max_start_us=start // 1000,
        max_conflict=int((start, end) in retry_calls),
        max_requests=len(requests),
        max_failed_requests=sum(not 200 <= r["status"] < 300 for r in requests),
        max_delete_overlap_us=overlap // 1000,
        max_fragment_us=fragment // 1000,
        max_manifest_us=manifest // 1000,
        max_other_us=(end - start - fragment - manifest) // 1000,
        **{k + "_appends_us": " ".join(map(str, v)) for k, v in phases.items()},
    )


def workload(row):
    return row["keys"], row["reads"], row["rtt_ms"], row.get("timeout_secs")


def check_rounds(rows, cases):
    def case(row):
        if row["mode"] != "batches":
            return row["mode"]
        limit = row["delete_limit"]
        return int(row["batch_size"]), "client" if limit == "client" else int(limit)

    seen = {(int(r["trial"]), case(r)) for r in rows}
    if len(rows) != 4 * len(cases) or seen != {(i, c) for i in range(4) for c in cases}:
        raise ValueError("expected four complete rounds of the same schedules")


def parse(log):
    if "test result: ok." not in log or "test result: FAILED" in log:
        raise ValueError("benchmark did not pass")
    traces = [json.loads(line) for line in re.findall(r"stalls (\{.*\})", log)]
    summaries = re.findall(r"foreground (trial=.*)", log)
    rows = []
    for trace, line in zip(traces, summaries, strict=True):
        stats = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
        if trace["trial"] != stats["trial"]:
            raise ValueError("mismatched trial")
        rows.append(summarize(trace, stats))
    if any(r["mode"] == "batches" for r in rows):
        paired = "timeout_secs" in rows[0]
        if any(("timeout_secs" in r) != paired for r in rows):
            raise ValueError("mixed paired and full batch comparisons")
        cases = PAIR_CASES if paired else BATCH_CASES
        if len({workload(r) for r in rows}) != 1:
            raise ValueError("workload changed within the batch comparison")
        if paired and rows[0]["rtt_ms"]:
            raise ValueError("paired comparison must have zero simulated delay")
    else:
        cases = {"normal", "separated", "serial", "separated_serial"}
    check_rounds(rows, cases)
    return rows


def batch_summary(rows):
    """Pool append samples and divide total work by total time for each case."""
    if not rows or any(r["mode"] != "batches" for r in rows):
        raise ValueError("expected delete batch trials")
    if len({workload(r) for r in rows}) != 1:
        raise ValueError("cannot pool different workloads")
    if "timeout_secs" in rows[0]:
        # A truncated CSV can still contain complete append samples for each
        # surviving trial. Require both settings in every round before pooling.
        runs = {}
        for row in rows:
            runs.setdefault(row.get("run"), []).append(row)
        for trials in runs.values():
            check_rounds(trials, PAIR_CASES)
    groups = {}
    for row in rows:
        key = (row["batch_size"], row["delete_limit"])
        groups.setdefault(key, []).append(row)
    for (size, limit), group in groups.items():
        samples = sorted(
            int(t)
            for r in group
            for phase in ("loading", "deleting", "other")
            for t in r[phase + "_appends_us"].split()
        )
        n = len(samples)
        if not n or n != sum(int(r["appends"]) for r in group):
            raise ValueError("incomplete append samples")
        keys = sum(int(r["keys"]) for r in group)
        result = dict(
            batch_size=size,
            delete_limit=limit,
            trials=len(group),
            appends=n,
            deletes_per_trial=sum(int(r["deletes"]) for r in group) / len(group),
            p95_ms=samples[(n * 95 + 99) // 100 - 1] / 1000,
            p99_ms=samples[(n * 99 + 99) // 100 - 1] / 1000,
            max_ms=samples[-1] / 1000,
            over_250_ms=sum(t > 250_000 for t in samples),
            over_500_ms=sum(t > 500_000 for t in samples),
            receipts_per_s=round(keys * 1_000_000 / sum(int(r["compact_us"]) for r in group), 2),
        )
        if "timeout_secs" in group[0]:
            result.update(
                keys=group[0]["keys"],
                timeout_secs=group[0]["timeout_secs"],
                longest_delete_ms=max(int(r["longest_delete_us"]) for r in group) / 1000,
            )
        yield result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summary", type=Path, help="pool samples from a delete batch CSV")
    parser.add_argument("logs", nargs="*", type=Path)
    args = parser.parse_args()
    if bool(args.summary) == bool(args.logs):
        parser.error("provide benchmark logs or --summary CSV")
    if args.summary:
        with args.summary.open(newline="") as source:
            rows = list(batch_summary(list(csv.DictReader(source))))
    else:
        rows = [
            dict(run=i, **r)
            for i, path in enumerate(args.logs, 1)
            for r in parse(path.read_text())
        ]
        if len({("batch_size" in r, "timeout_secs" in r) for r in rows}) != 1:
            sys.exit("summarize the profiles separately")
    out = csv.DictWriter(sys.stdout, fieldnames=rows[0], lineterminator="\n")
    out.writeheader()
    out.writerows(rows)
