import argparse
import json
from pathlib import Path
import tempfile
import unittest
import sys
from unittest.mock import patch
from subprocess import CompletedProcess

from release_benchmarks import (
    ROOT, RUNNER, SLOT_REQUEST, build, compare, compare_series, main, read_report, redis_address, repo_path,
    resolved_packages, run_in_slot, series_orders, stage_reference,
)


class ReleaseBenchmarksTests(unittest.TestCase):
    def setUp(self):
        self.row = {"Statistics": {"Median": 10},
                    "Measurements": [
                        {"IterationMode": "Workload", "IterationStage": "Warmup", "Nanoseconds": 1000, "Operations": 1},
                        {"IterationMode": "Workload", "IterationStage": "Result", "Nanoseconds": 10, "Operations": 2},
                        {"IterationMode": "Workload", "IterationStage": "Result", "Nanoseconds": 30, "Operations": 2},
                    ],
                    "Memory": {"BytesAllocatedPerOperation": 24}, "Method": "HotRead"}
        self.context = {"framework": "net10.0", "profile": "measure", "host": "test",
                        "environment": "test fixture", "workload_digest": "test"}
        self.baseline = {"context": self.context, "variant": "reference",
                         "revision": "release", "rows": {"HotRead": [10, 24]}}
        self.candidate = {"context": self.context, "variant": "direct",
                          "revision": "candidate", "rows": {"HotRead": [12, 0]}}
        self.plan = {"baseline": "reference", "candidates": ["direct"], "rows": ["HotRead"]}

    def report(self, *rows, minimum_iterations=1):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "fixture-report-full.json"
            report.write_text(json.dumps({"Benchmarks": rows}))
            return read_report(Path(directory), ["HotRead"], minimum_iterations)

    def test_reads_median_and_allocations(self):
        self.assertEqual(self.report(self.row), {"HotRead": [10, 24]})

    def test_rejects_missing_failed_or_duplicate_rows(self):
        for rows in ((), (dict(self.row, Statistics=None),), (self.row, self.row)):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.report(*rows)

    def test_reports_signed_deltas_and_allocation_from_zero(self):
        result = compare(self.baseline, self.candidate, self.plan)
        self.assertEqual(result["HotRead"], [20.0, -24])
        self.assertEqual(compare(self.candidate, self.baseline,
                                 {"baseline": "direct", "candidates": ["reference"],
                                  "rows": ["HotRead"]})["HotRead"][1], 24)

    def test_rejects_dry_profiles_and_mismatched_environment(self):
        for change in ({"profile": "smoke"}, {"host": "other"}, {"framework": "net8.0"}, {"packages": {"StackExchange.Redis": "3.4.29"}}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare(self.baseline, dict(self.candidate, context=self.context | change), self.plan)
        dry = self.context | {"profile": "smoke"}
        with self.assertRaises(ValueError):
            compare(dict(self.baseline, context=dry), dict(self.candidate, context=dry), self.plan)

    def test_router_variants_require_same_revision(self):
        plan = dict(self.plan, same_revision=True)
        with self.assertRaises(ValueError):
            compare(self.baseline, self.candidate, plan)
        self.assertIn("HotRead", compare(self.baseline, dict(self.candidate, revision="release"), plan))

    def test_rejects_too_few_measured_iterations(self):
        with self.assertRaises(ValueError):
            self.report(self.row, minimum_iterations=3)

    def test_records_resolved_redis_and_extensions_versions(self):
        with tempfile.TemporaryDirectory() as directory:
            assembly = Path(directory) / "benchmark.dll"
            assembly.with_suffix(".deps.json").write_text(json.dumps({"libraries": {
                "StackExchange.Redis/3.4.31": {},
                "Microsoft.Extensions.Hosting/10.0.15": {},
                "Unrelated/1.0": {},
            }}))
            self.assertEqual(resolved_packages(assembly), {
                "StackExchange.Redis": "3.4.31",
                "Microsoft.Extensions.Hosting": "10.0.15",
            })

    def test_rounds_balance_the_order_for_each_pair(self):
        orders = list(series_orders())
        self.assertEqual(len(orders), 4)
        for left, right in (("reference", "direct"), ("direct", "router-on"), ("direct", "router-off")):
            self.assertEqual(sum(row.index(left) < row.index(right) for row in orders), 2)

    def test_repeated_comparison_reports_paired_spread(self):
        rounds = [(self.baseline, dict(self.candidate, rows={"HotRead": [value, 20]}))
                  for value in (8, 10, 12, 14)]
        self.assertEqual(compare_series(rounds, self.plan)["HotRead"], (10, -20, 40, -4))
        with self.assertRaises(ValueError):
            compare_series(rounds[:2], self.plan)

    @patch("release_benchmarks.subprocess.run")
    def test_build_rejects_crafted_framework_and_source(self, run):
        for source, framework in (
            (ROOT, "net10.0 -p:CustomAfterMicrosoftCommonTargets=evil"),
            (ROOT / "../outside", "net10.0"),
        ):
            with self.subTest(source=source, framework=framework), self.assertRaises(ValueError):
                build(source, framework)
        run.assert_not_called()

    @patch("release_benchmarks.subprocess.run")
    @patch("release_benchmarks.subprocess.check_output")
    def test_reference_rejects_option_like_inputs_and_unicode_digits(self, check_output, run):
        revision = "a" * 40
        for tag, pin in (("--output=/tmp/payload", revision), ("v3.1.2", "--format=zip"), ("v٣.1.2", revision)):
            with self.subTest(tag=tag, pin=pin), self.assertRaises(ValueError):
                stage_reference(ROOT, {"tag": tag, "revision": pin})
        check_output.assert_not_called()
        run.assert_not_called()

    @patch("release_benchmarks.subprocess.call")
    @patch("release_benchmarks.subprocess.run")
    def test_cli_rejects_escaping_output_and_redis_options_before_launch(self, run, call):
        for output, redis in (
            ("../outside", "127.0.0.1:6379"),
            ("BenchmarkDotNet.Artifacts/socket", "127.0.0.1:6379,ssl=true"),
        ):
            with self.subTest(output=output, redis=redis), patch(
                "sys.argv", ["release_benchmarks.py", "capture", "direct", output, "--redis", redis]
            ), patch("sys.stderr"):
                self.assertEqual(main(), 1)
        run.assert_not_called()
        call.assert_not_called()

    def test_redis_port_rejects_unicode_digits(self):
        with self.assertRaises(ValueError):
            redis_address("127.0.0.1:６３７９")

    def test_repo_path_accepts_spaces_and_rejects_an_escaping_symlink(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as directory, tempfile.TemporaryDirectory() as outside:
            folder = Path(directory)
            self.assertEqual(repo_path(folder / "output with spaces"), folder / "output with spaces")
            link = folder / "linked"
            link.symlink_to(outside, target_is_directory=True)
            with self.assertRaises(ValueError):
                repo_path(link / "new-output")

    @patch("release_benchmarks.subprocess.run", return_value=CompletedProcess([], 0))
    def test_slot_wrapper_receives_only_fixed_arguments(self, run):
        wrapper = Path("/opt/fsrun")
        output = ROOT / "BenchmarkDotNet.Artifacts/output with spaces"
        args = argparse.Namespace(command="capture", framework="net10.0", redis="127.0.0.1:6379",
                                  variant="direct", profile="smoke", output=output)
        self.assertEqual(run_in_slot(wrapper, args), 0)
        self.assertEqual(run.call_args.args[0],
                         [str(wrapper), "--exclusive", sys.executable, "--", str(RUNNER), SLOT_REQUEST])
        self.assertEqual(json.loads(run.call_args.kwargs["input"]),
                         ["capture", "--framework", "net10.0", "--redis", "127.0.0.1:6379",
                          "--profile", "smoke", "--", "direct", str(output)])


if __name__ == "__main__":
    unittest.main()
