"""Checks for the Linux pressure comparison. No network or Rust build needed."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import compare


def soak_log():
    writers = "".join(
        f"soak_writer={i} completed=1 drained=1 gap_ms={500 + i} retries=0\n" for i in range(32)
    )
    return writers + (
        "soak_pressure readers=2 get_kib=256 reads=400 elapsed_ms=2000\n"
        "soak_writers=32 seconds=1 rtt_ms=5 completed=32 batches=64 keys=130 http=260 drain_ms=1000\n"
        "pressure_audit=ok\n"
    )


def cargo_messages(binary, cached=None):
    return "\n".join(
        json.dumps({
            "reason": "compiler-artifact",
            "target": {"name": name},
            "executable": str(binary) if name == compare.EXAMPLE and binary else None,
            "fresh": name == cached,
        })
        for name in ("s3wal", compare.EXAMPLE)
    )


class ComparisonTest(unittest.TestCase):
    def test_api_from_cargo_package(self):
        for version in ("0.1.0", "0.2.1-rc.3", "0.10.0"):
            packages = [{"name": "s3wal", "version": version}]
            with self.subTest(version=version), patch(
                "compare.output", return_value=json.dumps({"packages": packages})
            ):
                if version == "0.10.0":
                    with self.assertRaisesRegex(ValueError, "unsupported s3wal"):
                        compare.api_version(Path("."))
                else:
                    self.assertEqual(compare.api_version(Path(".")), version[:3])

    def test_same_driver_for_both_apis(self):
        root = Path(__file__).resolve().parents[1]
        for base, head in [("0.1", "0.2"), ("0.2", "0.2"), ("0.1", "0.1")]:
            with self.subTest(base=base, head=head), tempfile.TemporaryDirectory() as tmp:
                work = Path(tmp)
                apis = {"base": base, "head": head}
                digest = compare.stage_harness(work, apis, root)
                self.assertEqual(len(digest), 64)
                for side, api in apis.items():
                    dest = work / side / "examples" / compare.EXAMPLE
                    for name, path in compare.HARNESS.items():
                        self.assertEqual((dest / name).read_bytes(), (root / path).read_bytes())
                    adapter = (dest / "pressure_api.rs").read_text()
                    method = "next_write_timestamp" if api == "0.1" else "next_position"
                    self.assertIn(f"reader.{method}()", adapter)
                    self.assertFalse((work / side / "tests").exists())

    def test_check_worktree_needs_no_rustfs_or_benchmark_build(self):
        with (
            patch("sys.argv", ["compare.py", "--check", "--worktree", "HEAD"]),
            patch("compare.revision", return_value="abc"),
            patch("compare.snapshot", side_effect=["abc", "worktree-def"]) as snapshot,
            patch("compare.api_version", side_effect=["0.1", "0.2"]),
            patch("compare.stage_harness", return_value="hash"),
            patch("compare.build") as build,
            patch("builtins.print"),
        ):
            self.assertEqual(compare.main(), 0)
        self.assertEqual([c.args[1] for c in snapshot.call_args_list], ["abc", None])
        self.assertTrue(build.call_args.kwargs["check_only"])

    def test_build_preserves_the_first_binary_before_reusing_dependencies(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            binary = work / "driver-binary"

            def artifact(*cmd, cwd, env):
                self.assertEqual(cmd[:3], ("cargo", "build", "--locked"))
                self.assertEqual(env["CARGO_BUILD_BUILD_DIR"], str(work / "target"))
                binary.write_text(cwd.name)
                return cargo_messages(binary)

            with patch("compare.output", side_effect=artifact), patch("compare.os.utime"):
                binaries = compare.build(work, ["base", "head"])
            for side, path in binaries.items():
                self.assertEqual(Path(path).read_text(), side)

    def test_reject_reused_library_or_driver(self):
        for cached in ("s3wal", compare.EXAMPLE):
            with (
                self.subTest(cached=cached),
                patch("compare.output", return_value=cargo_messages(None, cached)) as output,
                patch("compare.os.utime"),
                self.assertRaisesRegex(RuntimeError, "did not rebuild"),
            ):
                compare.build(Path("."), ["head"], check_only=True)
            self.assertEqual(output.call_args.args[:3], ("cargo", "check", "--locked"))

    def test_pressure_ignores_local_experiments(self):
        with (
            patch.dict(os.environ, {"S3WAL_SOAK_RELEASE": "marker", "S3WAL_SOAK_PROFILE": "1"}),
            patch("compare.subprocess.run") as run,
            patch.object(Path, "read_text", return_value=soak_log()),
        ):
            compare.measure(Path("."), "binary", Path("/dev/null"), [0, 8], 5, 1)
        env = run.call_args.kwargs["env"]
        self.assertEqual(env["S3WAL_SOAK_PRESSURE"], "1")
        self.assertNotIn("S3WAL_SOAK_RELEASE", env)
        self.assertNotIn("S3WAL_SOAK_PROFILE", env)

    def test_allowed_cpus_are_on_different_cores(self):
        cores = {0: "0,2", 1: "1,3", 2: "0,2", 3: "1,3"}
        self.assertEqual(compare.cpu_pair({0, 2, 3}, cores), ([0, 3], [1, 2]))
        with self.assertRaises(ValueError):
            compare.cpu_pair({0, 2}, cores)

    def test_charge_outside_work_and_busy_siblings(self):
        before = {"time": 0, "busy": {0: 0, 1: 0, 2: 0}, "children": 5}
        after = {"time": 10, "busy": {0: 10, 1: 10, 2: 2}, "children": 24}
        stats = compare.accounting(before, after, [0, 1], [2])
        self.assertEqual(stats["child_cpu_s"], 19)
        self.assertEqual(stats["sibling_cpu_s"], 2)
        self.assertAlmostEqual(stats["outside"], 0.15)
        after["children"] = 25.01
        self.assertAlmostEqual(compare.accounting(before, after, [0, 1], [2])["outside"], 0.10)

    def test_audited_measurement(self):
        stats = compare.parse(soak_log(), 5, 1)
        self.assertEqual(stats["gap_ms"], 531)
        self.assertEqual(stats["batches_s"], 32)
        self.assertEqual(stats["read_mib_s"], 50)
        self.assertEqual(stats["http_key"], 2)

    def test_reject_incomplete_or_mismatched_trials(self):
        for text, change in (
            ("pressure_audit=ok", "pressure_audit=failed"),
            ("pressure_audit=ok", "pressure_audit=ok\npressure_audit=ok"),
            ("soak_writer=0 ", "soak_writer=1 "),
            ("completed=32", "completed=31"),
            ("readers=2", "readers=0"),
            ("drain_ms=1000", "drain_ms=700"),
            ("rtt_ms=5", "rtt_ms=30"),
        ):
            with self.subTest(field=text), self.assertRaises(ValueError):
                compare.parse(soak_log().replace(text, change), 5, 1)

    def test_order_and_noisy_trial(self):
        revisions = {"head": "b", "base": "a"}
        apis = {"head": "0.2", "base": "0.1"}
        rows = []
        for i, (side, ms) in enumerate(compare.ORDER, 1):
            rows.append(dict(compare.parse(soak_log(), 5, 1), run=i, side=side, ms=ms, outside=0))
        for delay in (5, 30):
            self.assertEqual(
                [r["side"] for r in rows if r["ms"] == delay], ["base", "head", "head", "base"]
            )
        rows[0]["gap_ms"] = 700
        report, noisy = compare.summarize(revisions, rows, apis)
        self.assertFalse(noisy)
        self.assertIn("Base `a` (API 0.1) and head `b` (API 0.2)", report)
        self.assertIn("worst gap of 700 ms", report)
        rows[1]["outside"] = 0.2
        report, noisy = compare.summarize(revisions, rows, apis)
        self.assertTrue(noisy)
        self.assertIn("Inconclusive", report)
        self.assertNotIn("averaged", report)

    def test_pressure_command_fails_closed(self):
        error = subprocess.CalledProcessError(1, ["bash"])
        with (
            patch("compare.subprocess.run", side_effect=error),
            self.assertRaises(subprocess.CalledProcessError),
        ):
            compare.measure(Path("."), "binary", Path("/dev/null"), [0, 8], 5, 1)
