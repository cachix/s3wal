"""Small deterministic timelines for the foreground stall profile."""

import json
import unittest

import receipt_stalls as stalls


def attempt(op, start, end, status=200):
    return dict(op=op, start_ns=start * 1000, end_ns=end * 1000, status=status)


class StallsTest(unittest.TestCase):
    def test_multiple_rejections_and_independent_retries(self):
        puts = [
            attempt("writer_put", 1, 2, 412),
            attempt("writer_put", 4, 5, 412),
            attempt("writer_put", 7, 9),
            attempt("writer_put", 11, 12, 412),
            attempt("writer_put", 14, 17),
        ]
        self.assertEqual(stalls.retry_time(puts), 12)
        with self.assertRaises(ValueError):
            stalls.retry_time(puts[:-1])

    def test_overlapping_deletes_and_a_late_acknowledgement(self):
        trace = dict(
            mode="separated",
            release_at=2,
            calls_ns=[[0, 9000], [10000, 13000], [14000, 36000]],
            attempts=[
                attempt("compact_get", 0, 1),
                attempt("fragment", 1, 2),
                attempt("compact_put", 1, 2, 412),
                attempt("compact_put", 3, 4),
                attempt("writer_put", 3, 5, 412),
                attempt("writer_get", 6, 7),
                attempt("writer_put", 7, 9),
                attempt("fragment", 10, 11),
                attempt("writer_put", 11, 13),
                attempt("delete", 13, 19),
                attempt("fragment", 15, 17),
                attempt("delete", 16, 23),
                attempt("writer_put", 18, 35),
                attempt("delete", 27, 30),
            ],
        )
        stats = dict(appends=3, deletes=3, max_us=22)
        row = stalls.summarize(trace, stats)
        self.assertEqual(row["writer_retry_us"], 4)
        self.assertEqual(row["compact_retry_us"], 2)
        self.assertEqual(row["retry_append_us"], 9)
        self.assertEqual(row["max_conflict"], 0)
        self.assertEqual(row["peak_deletes"], 2)
        self.assertEqual(row["delete_active_us"], 13)
        self.assertEqual(row["max_delete_overlap_us"], 12)
        self.assertEqual(row["max_manifest_us"], 17)
        self.assertEqual(row["max_fragment_us"], 2)
        self.assertEqual(row["max_other_us"], 3)
        self.assertEqual(row["deleting_appends_us"], "22")
        with self.assertRaisesRegex(ValueError, "overlapping"):
            stalls.summarize(dict(trace, mode="serial"), stats)
        with self.assertRaisesRegex(ValueError, "early delete"):
            stalls.summarize(dict(trace, release_at=3), stats)

    def test_incomplete_or_failed_run(self):
        for log in ("test result: ok.", "test result: FAILED"):
            with self.assertRaises(ValueError):
                stalls.parse(log)

    def test_batch_cap_and_successful_request_count(self):
        settings = {"size": 512, "limit": 2}
        # A failed attempt plus the old root and three batches for 1,025 keys.
        requests = [attempt("delete", 0, 1, 503)]
        requests.extend(attempt("delete", i, i + 2) for i in range(1, 5))
        metrics = stalls.batch_metrics(settings, 1025, requests, 2)
        self.assertEqual(metrics["longest_delete_us"], 2)
        self.assertEqual(metrics["delete_window_us"], 6)
        with self.assertRaisesRegex(ValueError, "concurrency"):
            stalls.batch_metrics(settings, 1025, requests, 3)
        with self.assertRaisesRegex(ValueError, "successful bulk"):
            stalls.batch_metrics(settings, 1025, requests[:-1], 2)

    @staticmethod
    def batch_log(cases, paired=False, delay=5, timeout=None):
        lines = []
        for trial in range(4):
            for size, limit in cases:
                batch = dict(size=size, limit=None if limit == "client" else limit)
                if paired:
                    batch["paired"] = True
                    batch["timeout_secs"] = timeout
                trace = dict(
                    mode={"batches": batch},
                    trial=trial,
                    calls_ns=[[0, 7000]],
                    attempts=[
                        attempt("compact_get", 0, 1),
                        attempt("fragment", 1, 2),
                        attempt("compact_put", 2, 3),
                        attempt("delete", 4, 5),
                        attempt("delete", 5, 6),
                        attempt("writer_put", 6, 7),
                    ],
                )
                lines.append("stalls " + json.dumps(trace))
                lines.append(
                    f"foreground trial={trial} keys=64 reads=16 rtt_ms={delay} "
                    "compact_us=6 appends=1 deletes=2 max_us=7"
                )
        lines.append("test result: ok.")
        return "\n".join(lines)

    def test_complete_batch_sweep_includes_the_unwrapped_client(self):
        log = self.batch_log(stalls.BATCH_CASES)
        rows = stalls.parse(log)
        self.assertEqual(len(rows), 32)
        self.assertEqual(sum(r["delete_limit"] == "client" for r in rows), 4)
        with self.assertRaisesRegex(ValueError, "four complete rounds"):
            stalls.parse("\n".join(log.splitlines()[2:]))

    def test_pair_requires_explicit_complete_trials_and_zero_delay(self):
        log = self.batch_log(stalls.PAIR_CASES, paired=True, delay=0)
        rows = stalls.parse(log)
        self.assertEqual(len(rows), 8)
        self.assertEqual([r["trials"] for r in stalls.batch_summary(rows)], [4, 4])
        with self.assertRaisesRegex(ValueError, "four complete rounds"):
            stalls.parse(self.batch_log(stalls.PAIR_CASES, delay=0))
        with self.assertRaisesRegex(ValueError, "four complete rounds"):
            stalls.parse("\n".join(log.splitlines()[2:]))
        with self.assertRaisesRegex(ValueError, "mixed paired"):
            stalls.parse(log.replace('"paired": true', '"paired": false', 1))
        with self.assertRaisesRegex(ValueError, "zero simulated delay"):
            stalls.parse(self.batch_log(stalls.PAIR_CASES, paired=True))

    def test_pair_keeps_client_and_extended_timeouts_separate(self):
        baseline = stalls.parse(self.batch_log(stalls.PAIR_CASES, paired=True, delay=0))
        log = self.batch_log(stalls.PAIR_CASES, paired=True, delay=0, timeout=120)
        extended = stalls.parse(log)
        self.assertEqual({r["timeout_secs"] for r in baseline}, {"client"})
        extended[0]["longest_delete_us"] = 31_000_000
        summary = list(stalls.batch_summary(extended))
        self.assertEqual({r["timeout_secs"] for r in summary}, {120})
        self.assertEqual({r["longest_delete_ms"] for r in summary}, {31_000, 0.001})
        with self.assertRaisesRegex(ValueError, "workload changed"):
            stalls.parse(log.replace('"timeout_secs": 120', '"timeout_secs": null', 1))
        with self.assertRaisesRegex(ValueError, "different workloads"):
            list(stalls.batch_summary(baseline + extended))

    def test_pair_summary_checks_each_csv_run(self):
        rows = stalls.parse(self.batch_log(stalls.PAIR_CASES, paired=True, delay=0))
        combined = [
            dict(run=run, **{k: str(v) for k, v in row.items()})
            for run in ("1", "2") for row in rows
        ]
        self.assertEqual([r["trials"] for r in stalls.batch_summary(combined)], [8, 8])
        with self.assertRaisesRegex(ValueError, "four complete rounds"):
            list(stalls.batch_summary(combined[:-1]))

    def test_batch_summary_pools_calls_and_weights_rates_by_duration(self):
        row = dict(
            mode="batches", batch_size="256", delete_limit="2", reads="16",
            rtt_ms="5", keys="2048", deletes="9", compact_us="1000000",
            loading_appends_us="1000", deleting_appends_us="600000",
            other_appends_us="", appends="2",
        )
        longer = dict(
            row, compact_us="3000000", appends="18",
            deleting_appends_us=" ".join(["2000"] * 17),
        )
        summary, = stalls.batch_summary([row, longer])
        self.assertEqual(summary["p95_ms"], 2)
        self.assertEqual(summary["p99_ms"], 600)
        self.assertEqual(summary["over_500_ms"], 1)
        self.assertEqual(summary["receipts_per_s"], 1024)
        with self.assertRaisesRegex(ValueError, "incomplete append"):
            list(stalls.batch_summary([dict(row, appends="3")]))
        with self.assertRaisesRegex(ValueError, "different workloads"):
            list(stalls.batch_summary([row, dict(longer, reads="32")]))
