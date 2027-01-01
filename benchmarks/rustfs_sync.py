"""Verify deletion recovery sequences on local Linux RustFS 1.0.6."""

import re
from collections import defaultdict


# The server uses absolute paths in fd annotations and /proc/self/fd aliases
# in rename and unlink. Retain the bucket-relative name, including the UUID
# prefix. A bulk transaction ID alone is shared by many receipt objects.
UUID = r"[0-9a-f-]{36}"
KEY = rf"s3wal-tests/test-{UUID}/log/idempotency/v1/[0-9a-f]{{64}}"
TICKET = rf"s3wal-tests/test-{UUID}/recovery/admission/[0-9a-f]{{48}}"

# Renames and unlinks establish the ordering, but only count actual syncs.
# The two transaction directory syncs straddle removal of the journal.
PREPARE = (
    ("fdatasync journal", "prepare"),
    ("fsync staging", "prepare"),
    ("activate", None),
    ("fsync object", "prepare"),
)
FINISH = (
    ("fdatasync marker", "commit"),
    ("publish", None),
    ("fsync transaction", "commit"),
    ("remove delete-prepared", None),
    ("fsync transaction", "cleanup"),
    ("remove delete-quorum-committed", None),
)


def recovery_events(changes, key_pattern=KEY):
    txn = rf"{key_pattern}/{UUID}"
    bulk = re.compile(
        r'renameat\(\d+<.*/\.rustfs\.sys/tmp>, "(delete-preparation-\w+)", '
        rf'\d+<.*/({key_pattern})>, "({UUID})"\)'
    )
    single = re.compile(rf'rename\(".*/\.rustfs\.sys/tmp/(delete-prep-\w+)", ".*/({txn})"\)')
    commit = re.compile(rf'rename\(".*/\.rustfs\.sys/tmp/([^/"]+)", ".*/({txn})/delete-quorum-committed"\)')
    remove = re.compile(rf'unlink\(".*/({txn})/(delete-prepared|delete-quorum-committed)"\)')
    for line in changes:
        stamp, operation = line.split(" ", 1)
        at = int(stamp.replace(".", ""))
        if match := bulk.match(operation):
            folder, key, transaction = match.groups()
            yield at, key + "/" + transaction, "activate", folder
        elif match := single.match(operation):
            yield at, match[2], "activate", match[1]
        elif match := commit.match(operation):
            yield at, match[2], "publish", match[1]
        elif match := remove.match(operation):
            yield at, match[1], "remove " + match[2], None


def attribute(calls, events, start, end, expected_keys, *, tickets=False, single=False):
    """Join syncs to successful renames across threads, then verify each key."""
    history = defaultdict(list)
    names = {}
    activated = {}
    for at, txn, action, temp in events:
        if not start <= at < end:
            continue
        history[txn].append((at, action, None))
        if action == "activate":
            activated[txn] = at
            names[temp + "/xl.meta.bkp"] = txn, "backup"
            names[temp + "/delete-prepared"] = txn, "journal"
            names[temp] = txn, "staging"
            names[txn.rsplit("/", 1)[0]] = txn, "object"
            names[txn] = txn, "transaction"
        elif action == "publish":
            names[temp] = txn, "marker"

    keys = {txn.rsplit("/", 1)[0] for txn in history}
    if len(history) != expected_keys or len(keys) != expected_keys:
        raise ValueError("unexpected number of keys in recovery trace")
    for call in calls:
        a, b, op, path = call
        if b <= start or a >= end:
            continue
        name = path.rsplit("/.rustfs.sys/tmp/", 1)[-1]
        if "/s3wal-tests/" in name:
            name = "s3wal-tests/" + name.rsplit("/s3wal-tests/", 1)[-1]
        if name not in names:
            # A writer soak also deletes snapshots, fragments and receipts.
            if re.match(TICKET if tickets else KEY, name) or (
                not tickets and name.startswith("delete-preparation-")
            ):
                raise ValueError("unmatched object sync")
            continue
        txn, role = names[name]
        # Unlike isolated deletes, the soak includes creation of each ticket.
        if tickets and role == "object" and b <= activated[txn]:
            continue
        history[txn].append((a, op + " " + role, call))

    # Single DELETE also syncs the object directory after unlinking xl.meta.
    # DeleteObjects syncs the backup instead, before preparing the journal.
    if single:
        sequence = PREPARE + (("fsync object", "prepare"),) + FINISH
    else:
        sequence = (("fdatasync backup", "prepare"),) + PREPARE + FINISH
    phases = dict(prepare=[], commit=[], cleanup=[])
    for steps in history.values():
        steps.sort()
        if len(steps) != len(sequence):
            raise ValueError("incomplete or unexpected RustFS recovery sequence")
        for (_, action, call), (expected, phase) in zip(steps, sequence):
            if action != expected:
                raise ValueError(f"expected {expected}, found {action} in RustFS recovery trace")
            if phase:
                phases[phase].append(call)
    for group in phases.values():
        group.sort()
    return phases
