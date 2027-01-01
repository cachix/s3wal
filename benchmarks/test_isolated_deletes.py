import tempfile
import unittest
from pathlib import Path

import isolated_deletes as deletes
import rustfs_sync
import ticket_sync


def log():
    lines = []
    for trial, keys in enumerate((256, 1000, 1000, 256)):
        for present in ("true", "false"):
            start = 1_000_000 + 2000 * len(lines)
            lines.append(
                f"isolated trial={trial} keys={keys} present={present} "
                f"start_us={start} end_us={start + 1000} elapsed_us=1000"
            )
    return "\n".join([*lines, "test result: ok. 1 passed; 0 failed;"])


class IsolatedDeletesTest(unittest.TestCase):
    def test_requires_the_full_sequence_and_a_successful_test(self):
        data = log()
        rows = deletes.parse(data)
        self.assertEqual(len(rows), 8)
        self.assertNotIn("sync_active_us", rows[0])
        for invalid in (
            data.split("\n", 1)[1],
            data.replace("true", "false", 1),
            data.replace("end_us=1001000", "end_us=1000000", 1),
            data.replace("ok.", "FAILED."),
        ):
            with self.assertRaises(ValueError):
                deletes.parse(invalid)

    def test_clock_mismatch_identifies_the_request(self):
        data = log().replace("end_us=1011000", "end_us=1013013")
        with self.assertRaisesRegex(ValueError, "trial 2 present=false.*3013 us.*1000 us"):
            deletes.parse(data)

    def test_cross_thread_overlap_counts_once_and_clips_at_both_ends(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "sync.1").write_text(
                "0.999900 fsync(3) = 0 <0.000300>\n"
                "1.000900 fsync(4) = 0 <0.000500>\n"
            )
            (path / "sync.2").write_text("1.000100 fdatasync(5)  = 0 <0.000300>\n")
            first, second, *_ = deletes.parse(log(), path)
            self.assertEqual((first["fsync"], first["fdatasync"]), (2, 1))
            self.assertEqual(first["sync_active_us"], 500)
            self.assertEqual(second["sync_active_us"], 0)

    def test_rejects_empty_unrelated_or_incomplete_traces(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            for text in ("", "2.000000 fsync(7) = 0 <0.000100>\n", "1.000000 fsync(7)"):
                (path / "sync.1").write_text(text)
                with self.assertRaises(ValueError):
                    deletes.parse(log(), path)

    def test_paths_requires_annotated_trace(self):
        with self.assertRaisesRegex(ValueError, "requires --trace"):
            deletes.parse(log(), paths=True)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "sync.1").write_text("1.000010 fsync(7) = 0 <0.000100>\n")
            with self.assertRaisesRegex(ValueError, "recorded with --paths"):
                deletes.parse(log(), path, paths=True)


def recovery(digit):
    # Distinct keys in one bulk transaction share its UUID.
    temp = "/data/.rustfs.sys/tmp"
    stage = "delete-preparation-" + digit
    key = "/data/s3wal-tests/test-" + "a" * 36 + "/log/idempotency/v1/" + digit * 64
    uuid = "b" * 36
    txn = f"{key}/{uuid}"
    marker = f"{temp}/.tmp{digit}"
    return [
        f"fdatasync(5<{temp}/{stage}/xl.meta.bkp>)",
        f"fdatasync(6<{temp}/{stage}/delete-prepared>)",
        f"fsync(5<{temp}/{stage}>)",
        f'renameat(5<{temp}>, "{stage}", 6<{key}>, "{uuid}")',
        f"fsync(5<{key}>)",
        f"fdatasync(5<{marker}>)",
        f'rename("{marker}", "{txn}/delete-quorum-committed")',
        f"fsync(6<{txn}>)",
        f'unlink("{txn}/delete-prepared")',
        f"fsync(6<{txn}>)",
        f'unlink("{txn}/delete-quorum-committed")',
    ]


def analyze(operations, count):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)
        # Alternate threads, including within a single key's sequence.
        for i in range(2):
            (path / f"sync.{i}").write_text("".join(
                f"1.{j * 10:06} {op} = 0 <0.000002>\n"
                for j, op in enumerate(operations) if j % 2 == i
            ))
        changes = []
        calls = sorted(deletes.sync_calls(path, changes))
        events = list(rustfs_sync.recovery_events(changes))
        return rustfs_sync.attribute(calls, events, 1_000_000, 1_001_000, count)


class RustfsRecoveryTest(unittest.TestCase):
    def test_joins_temporary_names_per_key_and_ignores_unrelated_activity(self):
        ops = ["fsync(7</data/other>)"]
        for a, b in zip(recovery("1"), recovery("2")):
            ops.extend([a, b])
        phases = analyze(ops, 2)
        self.assertEqual([len(phases[p]) for p in ("prepare", "commit", "cleanup")], [8, 4, 2])
        self.assertEqual([call[0] for call in phases["cleanup"]], [1_000_190, 1_000_200])
        self.assertFalse(any(analyze(ops[:1], 0).values()))

    def test_missing_or_misordered_calls_and_unexpected_keys_fail(self):
        ops = recovery("1")
        for i in range(len(ops)):
            with self.subTest(missing=i), self.assertRaises(ValueError):
                analyze(ops[:i] + ops[i + 1:], 1)
        with self.assertRaises(ValueError):
            analyze(ops, 0)
        with self.assertRaises(ValueError):
            analyze(ops + [ops[0]], 1)
        ops[7], ops[8] = ops[8], ops[7]
        with self.assertRaises(ValueError):
            analyze(ops, 1)


def ticket_trace(single):
    ticket = "/recovery/admission/" + "1" * 48
    ops = [op.replace("/log/idempotency/v1/" + "1" * 64, ticket) for op in recovery("1")]
    key = "/data/s3wal-tests/test-" + "a" * 36 + ticket
    if single:
        ops.pop(0)
        ops.insert(4, ops[3])
        ops[2] = (
            'rename("/data/.rustfs.sys/tmp/delete-prep-1", '
            f'"{key}/{"b" * 36}")'
        )
        ops = [op.replace("delete-preparation-", "delete-prep-") for op in ops]
        ops.insert(4, f'unlink("{key}/xl.meta")')
    else:
        ops.insert(5, f'renameat(5<{key}>, "xl.meta", 6</data/.rustfs.sys/tmp/.trash>, "xyz")')
    return ops


def ticket_log(single):
    api = "ticket_delete" if single else "ticket_delete_objects"
    stats = "cancelled=0 conflicts=0 errors=0 total_us=128"
    return (
        f"soak_operation name=ticket_put attempts=1 {stats}\n"
        f"soak_operation name={api} attempts=2 {stats}\n"
        "test result: ok. 1 passed; 0 failed;\n"
    )


def analyze_ticket(ops, single=False, log=None):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)
        for i in range(2):
            (path / f"sync.{i}").write_text("".join(
                f"1.{j * 100:06} {op} = 0 <0.{j + 1:06}>\n"
                for j, op in enumerate(ops) if j % 2 == i
            ))
        return ticket_sync.summarize(ticket_log(single) if log is None else log, path)


class TicketRecoveryTest(unittest.TestCase):
    def test_wide_profile_attributes_only_ticket_deletes(self):
        for single in (True, False):
            api = "ticket_delete" if single else "ticket_delete_objects"
            log = (
                "wide writers=2 width=mixed http=3 ticket_puts=1\n"
                "wide_http op=ticket_put task=6 begin_us=1 end_us=11\n"
                "wide_http op=other_delete task=7 begin_us=3 end_us=20\n"
                f"wide_http op={api} task=6 begin_us=12 end_us=40\n"
                "test result: ok. 1 passed; 0 failed;\n"
            )
            row = analyze_ticket(ticket_trace(single), log=log)
            self.assertEqual(row["api"], "DELETE" if single else "DeleteObjects")
            self.assertEqual((row["tickets"], row["attempts"], row["http_us"]), (1, 1, 28))
            for bad in (log.replace("http=3", "http=4"),
                        log.replace("ticket_puts=1", "ticket_puts=2"),
                        log.replace(api, "other_delete")):
                with self.assertRaises(ValueError):
                    ticket_sync.summarize(bad, None)

    def test_require_one_successful_profile_without_cancelled_writes(self):
        log = ticket_log(False)
        for invalid in (
            log.replace("1 passed", "0 passed"),
            log.replace("cancelled=0", "cancelled=1"),
            log.replace("attempts=1", "attempts=3"),
            log.replace("ticket_put", "other_put"),
            log + log.splitlines()[0],
        ):
            with self.subTest(log=invalid), self.assertRaises(ValueError):
                ticket_sync.summarize(invalid, None)

    def test_both_apis_skip_creation_and_unrelated_deletes(self):
        for single in (True, False):
            ops = ticket_trace(single)
            row = analyze_ticket([ops[3 if single else 4]] + recovery("2") + ops, single)
            self.assertEqual(row["api"], "DELETE" if single else "DeleteObjects")
            self.assertEqual((row["tickets"], row["attempts"], row["syncs"]), (1, 2, 7))
            self.assertEqual(row["marker_us"], 19)
            self.assertEqual(row["directory_us"], 21)
            self.assertEqual(row["cleanup_us"], 23)

    def test_unexpected_and_incomplete_sequences_fail(self):
        for single in (True, False):
            ops = ticket_trace(single)
            with self.assertRaises(ValueError):
                analyze_ticket(ops, not single)
            for i in range(len(ops)):
                with self.subTest(single=single, missing=i), self.assertRaises(ValueError):
                    analyze_ticket(ops[:i] + ops[i + 1:], single)
            ops[8], ops[9] = ops[9], ops[8]
            with self.assertRaises(ValueError):
                analyze_ticket(ops, single)
