import unittest

from wide_profile import summarize


def profile(events, writers=2):
    rows = [
        f"wide writers={writers} batches=2 groups=2 rtt_ms=0 http={len(events)} elapsed_us=100",
        "test result: ok. 1 passed; 0 failed;",
    ]
    # The transport prints samples grouped by operation, outside the timer.
    for task, op, start, end in sorted(events, key=lambda event: event[1]):
        rows.append(f"wide_http op={op} task={task} begin_us={start} end_us={end}")
    return "\n".join(rows)


FIRST = [
    (1, "ticket_put", 1, 4),
    (1, "manifest_get", 5, 8),
    (1, "page_create", 10, 30),
    (1, "page_update", 12, 25),
    (1, "manifest_put", 32, 40),
    (1, "ticket_delete_objects", 41, 54),
]


class WideProfileTest(unittest.TestCase):
    def test_parallel_pages_and_overlapping_release(self):
        events = FIRST + [
            (2, "ticket_put", 2, 5),
            (2, "ticket_head", 10, 12),
            (2, "ticket_head", 30, 32),
            (2, "manifest_get", 50, 55),
            (2, "page_get", 60, 62),
            (2, "page_update", 65, 75),
            (2, "manifest_get", 76, 80),
            (2, "manifest_put", 81, 87),
            (2, "ticket_delete", 90, 97),
        ]
        self.assertEqual(
            summarize(profile(events)),
            dict(start_us=5, tail_us=15, pages_us=35, publish_us=22,
                 delete_us=16, gap_us=7, probes=0, heads_in_pages=1),
        )
        with self.assertRaisesRegex(ValueError, "overlapping turns"):
            summarize(profile([e if e[2] != 50 else (2, "manifest_get", 38, 55) for e in events]))

    def test_returning_writer_with_and_without_fallback(self):
        entries = FIRST + [
            (1, "manifest_get", 56, 58),
            (1, "page_create", 70, 80),
            (1, "manifest_put", 81, 87),
        ]
        solo = summarize(profile(entries, writers=1))
        self.assertEqual((solo["probes"], solo["tail_us"]), (1, 19))
        fallback = summarize(profile(entries + [
            (1, "ticket_put", 60, 62),
            (1, "manifest_get", 65, 68),
            (1, "ticket_delete", 90, 97),
        ], writers=1))
        self.assertEqual((fallback["probes"], fallback["tail_us"]), (1, 10))

    def test_missing_samples(self):
        with self.assertRaisesRegex(ValueError, "incomplete HTTP profile"):
            summarize(profile(FIRST, writers=1).replace("http=6", "http=7"))
