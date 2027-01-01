"""Summarize a profiled keyed writer soak or wide batch run with a RustFS 1.0.6 trace."""

import argparse
import csv
import re
import sys
from pathlib import Path

from isolated_deletes import sync_calls
from rustfs_sync import TICKET, attribute, recovery_events


def check_metadata(changes, events, single):
    """Verify that each ticket's xl.meta left its path before marker publication."""
    if single:
        removal = re.compile(rf'unlink\(".*/({TICKET})/xl.meta"\)')
    else:
        removal = re.compile(
            rf'renameat\(\d+<.*/({TICKET})>, "xl.meta", \d+<.*/\.rustfs\.sys/tmp/\.trash>, '
        )
    removed = {}
    for line in changes:
        stamp, operation = line.split(" ", 1)
        if match := removal.match(operation):
            if match[1] in removed:
                raise ValueError("duplicate ticket metadata removal")
            removed[match[1]] = int(stamp.replace(".", ""))
    activated = {txn: at for at, txn, action, _ in events if action == "activate"}
    for at, txn, action, _ in events:
        if action == "publish":
            key = txn.rsplit("/", 1)[0]
            if not activated.get(txn, at) < removed.pop(key, -1) < at:
                raise ValueError("expected ticket metadata removal before marker publication")
    if removed:
        raise ValueError("unmatched ticket metadata removal")


def wide_requests(log):
    """Count complete ticket requests using only the timed append loop."""
    headings = re.findall(r"wide writers=.*", log)
    if len(headings) != 1:
        raise ValueError("expected one wide batch run")
    meta = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)(?= |$)", headings[0])}
    samples = re.findall(r"wide_http op=(\w+) task=\d+ begin_us=(\d+) end_us=(\d+)", log)
    puts = sum(op == "ticket_put" for op, _, _ in samples)
    if len(samples) != meta["http"] or not puts or puts != meta["ticket_puts"]:
        raise ValueError("incomplete wide HTTP profile")
    modes = {op for op, _, _ in samples} & {"ticket_delete", "ticket_delete_objects"}
    if len(modes) != 1:
        raise ValueError("expected one ticket delete mode")
    mode = modes.pop()
    durations = [int(end) - int(start) for op, start, end in samples if op == mode]
    return mode == "ticket_delete", puts, len(durations), sum(durations)


def soak_requests(log):
    operations = {}
    for line in log.splitlines():
        if line.startswith("soak_operation name=ticket_"):
            name = line.split()[1].split("=")[1]
            if name in operations:
                raise ValueError("expected one writer group")
            operations[name] = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
    modes = operations.keys() & {"ticket_delete", "ticket_delete_objects"}
    if len(modes) != 1 or "ticket_put" not in operations:
        raise ValueError("expected profiled ticket PUTs and one delete mode")
    mode = modes.pop()
    puts, deletes = operations["ticket_put"], operations[mode]
    for op in (puts, deletes):
        if not op["attempts"] or op["cancelled"] or op["errors"] or op["conflicts"]:
            raise ValueError("expected completed, uncontested ticket writes")
    return mode == "ticket_delete", puts["attempts"], deletes["attempts"], deletes["total_us"]


def summarize(log, trace):
    if log.count("test result: ok. 1 passed; 0 failed;") != 1:
        raise ValueError("expected one successful writer test")
    requests = wide_requests if "wide writers=" in log else soak_requests
    single, count, attempts, http_us = requests(log)
    # The owner's delete can race expiry, generating a second HTTP attempt
    # without a second transaction. Each unique ticket was created once.
    if attempts < count:
        raise ValueError("fewer delete attempts than tickets")
    changes = []
    calls = sorted(sync_calls(trace, changes))
    if not calls:
        raise ValueError("empty sync trace")
    events = list(recovery_events(changes, TICKET))
    check_metadata(changes, events, single)
    phases = attribute(calls, events, 0, float("inf"),
                       count, tickets=True, single=single)
    commit = phases["commit"]
    directory = sorted(b - a for a, b, op, _ in commit if op == "fsync")

    def total(group):
        return sum(b - a for a, b, _, _ in group)

    return dict(
        api="DELETE" if single else "DeleteObjects",
        tickets=count, attempts=attempts, http_us=http_us,
        syncs=sum(map(len, phases.values())), prepare_us=total(phases["prepare"]),
        marker_us=total(commit) - sum(directory), directory_us=sum(directory),
        cleanup_us=total(phases["cleanup"]), directory_p50_us=directory[(count - 1) // 2],
        directory_p95_us=directory[(95 * count - 1) // 100], directory_max_us=max(directory),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("trace", type=Path, help="directory from S3WAL_RUSTFS_SYNC_TRACE")
    args = parser.parse_args()
    row = summarize(args.log.read_text(), args.trace)
    writer = csv.DictWriter(sys.stdout, fieldnames=row, lineterminator="\n")
    writer.writeheader()
    writer.writerow(row)
