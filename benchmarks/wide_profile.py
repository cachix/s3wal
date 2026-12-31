"""Split one profiled wide-batch run into non-overlapping wall-clock intervals."""

import argparse
import csv
import re
import sys
from bisect import bisect_left
from collections import defaultdict, deque
from pathlib import Path
from typing import NamedTuple


class Request(NamedTuple):
    start: int
    end: int
    op: str


def turns(requests):
    """Find each publication on one writer task, including its ticket release."""
    pending = []
    deletes = deque(r for r in requests if r.op.startswith("ticket_delete"))
    for r in requests:
        pending.append(r)
        if r.op != "manifest_put":
            continue
        pages = [p for p in pending if p.op.startswith("page_")]
        tickets = [p for p in pending if p.op == "ticket_put"]
        if not pages or len(tickets) > 1:
            raise ValueError("expected one wide claim per publication")
        first = pages[0].start
        last = max(p.end for p in pages)
        reads = [p for p in pending if p.op == "manifest_get" and p.start < first]
        # A failed idle check reads the tail before taking a ticket. Use the
        # subsequent read for the start of the admitted writer's work.
        probe = not tickets or any(p.start < tickets[0].start for p in reads)
        if len(reads) != int(probe) + len(tickets) or reads[-1].end > first or last > r.start:
            raise ValueError("unexpected manifest reads or overlapping publication")
        delete = None
        if tickets:
            if not deletes or deletes[0].start < r.end:
                raise ValueError("missing ticket release")
            delete = deletes.popleft()
        yield reads[-1].start, first, last, r.end, delete, probe
        pending.clear()
    if deletes:
        raise ValueError("unmatched ticket release")


def summarize(log):
    headings = re.findall(r"wide writers=.*", log)
    if len(headings) != 1 or log.count("test result: ok. 1 passed;") != 1:
        raise ValueError("expected one successful wide writer test")
    meta = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)(?= |$)", headings[0])}
    if meta["rtt_ms"] or meta["groups"] != meta["batches"]:
        raise ValueError("expected shared completion with no injected delay")
    tasks = defaultdict(list)
    heads = []
    for op, task, start, end in re.findall(
        r"wide_http op=(\w+) task=(\d+) begin_us=(\d+) end_us=(\d+)", log
    ):
        request = Request(int(start), int(end), op)
        tasks[task].append(request)
        if op == "ticket_head":
            heads.append(request.start)
    if len(tasks) != meta["writers"] or sum(map(len, tasks.values())) != meta["http"]:
        raise ValueError("incomplete HTTP profile")
    heads.sort()
    batches = [turn for work in tasks.values() for turn in turns(sorted(work))]
    batches.sort(key=lambda turn: turn[0])
    if len(batches) != meta["batches"]:
        raise ValueError("expected one manifest publication per batch")

    times = dict(
        start_us=batches[0][0], tail_us=0, pages_us=0, publish_us=0,
        delete_us=0, gap_us=0, probes=0, heads_in_pages=0,
    )
    stops = [b[0] for b in batches[1:]] + [meta["elapsed_us"]]
    for (read, first, last, published, delete, probe), stop in zip(batches, stops):
        if not read <= first <= last <= published <= stop:
            raise ValueError("overlapping turns cannot be added as serial work")
        # Only count the part of the delete before the next writer starts
        # its admitted read. Concurrent page operations also count just once.
        covered = max(0, min(stop, delete.end) - delete.start) if delete else 0
        times["tail_us"] += first - read
        times["pages_us"] += last - first
        times["publish_us"] += published - last
        times["delete_us"] += covered
        times["gap_us"] += stop - published - covered
        times["probes"] += probe
        times["heads_in_pages"] += bisect_left(heads, last) - bisect_left(heads, first)
    return times


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    result = summarize(parser.parse_args().log.read_text())
    writer = csv.DictWriter(sys.stdout, fieldnames=result)
    writer.writeheader()
    writer.writerow(result)
