"""Validate the rotated publication sweep and pool timings by case and interval."""

import json
import sys
from collections import Counter, defaultdict
from math import ceil


def percentile(values, p):
    return sorted(values)[ceil(len(values) * p / 100) - 1] / 1e6


def summarize(lines):
    timings = defaultdict(list)
    counts = defaultdict(Counter)
    elapsed = Counter()
    roots = None
    cases = {"burst": 18, "serial": 18, "reuse": 18, "grouped": 3, "race": 8}
    intervals = [500, 5000, 20000, 100000]
    for line in lines:
        expected = {(c, interval) for c in cases for interval in intervals}
        for sample in json.loads(line)["samples"]:
            case = sample["case"]
            key = case, int(sample["engine"])
            expected.remove(key)
            http = Counter()
            if case == "race":
                # Disjoint publications only. Shared keys and GC are correctness gates.
                result = sample["disjoint"]
                durations = result["durations_ns"]
                http.update(result["http"])
                if len(sample["shared"]) != 2 or sample["pruned"] < 1:
                    raise ValueError(f"{key} missing conditional race or pruning")
                for row in sample["shared"]:
                    if (
                        min(
                            row[k]
                            for k in (
                                "elapsed_ns",
                                "winner_ns",
                                "mismatch_ns",
                                "retry_ns",
                            )
                        )
                        <= 0
                    ):
                        raise ValueError(f"{key} missing race timing")
                if (
                    min(
                        sample["concurrent"][k]
                        for k in ("elapsed_ns", "ack_ns", "gc_ns")
                    )
                    <= 0
                ):
                    raise ValueError(f"{key} missing collection timing")
            else:
                result = sample
                durations = [row["ack_ns"] for row in result["rows"]]
                if case != "burst":
                    if roots is None:
                        roots = result["roots"]
                    if (
                        roots != result["roots"]
                        or len(roots) != 18
                        or len(set(roots)) != 18
                    ):
                        raise ValueError(f"{key} published different roots")
                if result.get("batch", 1) != (6 if case == "grouped" else 1):
                    raise ValueError(f"{key} wrong batch size")
                for i, row in enumerate(result["rows"], 1):
                    if row["tail"] != i % 9 or bool(row["shard_puts"]) != (i % 9 == 0):
                        raise ValueError(f"{key} unexpected checkpoint at {i}")
                    if (
                        row["elapsed_ns"] < row["ack_ns"]
                        or row["http"]["requests"] < row["http"]["puts"]
                    ):
                        raise ValueError(f"{key} invalid timing or HTTP counts")
                    if case != "burst" and not row["http"].get("pin_puts"):
                        raise ValueError(f"{key} missing pins")
                    http.update(row["http"])
                http.update(result.get("cleanup", {}))
            if len(durations) != cases[case] or http["fragment_puts"] != cases[case]:
                raise ValueError(f"{key} unexpected record count {http}")
            if (
                min(durations) <= 0
                or result["elapsed_ns"] <= 0
                or http["manifest_puts"] < cases[case]
            ):
                raise ValueError(f"{key} incomplete measurement")
            timings[key].extend(durations)
            counts[key].update(http)
            elapsed[key] += result["elapsed_ns"]
        if expected:
            raise ValueError(f"Missing samples for {expected}")
    if not timings:
        raise ValueError("No complete rounds")
    print(
        "case      gap_us    n   p50_ms   p95_ms  WAL/rec pins/rec  HTTP/rec  HTTP/unit   units/s"
    )
    for case in cases:
        for interval in intervals:
            key = case, interval
            times = timings[key]
            http = counts[key]
            records = len(times)
            units = records * (6 if case == "grouped" else 1)
            wal = http["fragment_requests"] + http["manifest_requests"]
            pins = http["pin_gets"] + http["pin_puts"]
            print(
                f"{case:8} {interval:7} {records:4} {percentile(times, 50):8.2f}"
                f" {percentile(times, 95):8.2f} {wal / records:8.2f}"
                f" {pins / records:8.2f}"
                f" {http['requests'] / records:9.2f} {http['requests'] / units:10.2f}"
                f" {units * 1e9 / elapsed[key]:9.1f}"
            )


if __name__ == "__main__":
    summarize(sys.stdin)
