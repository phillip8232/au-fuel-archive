#!/usr/bin/env python3
"""E2E test runner for au-fuel-archive across Tiers 1-4 and --self-test mode."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import unittest
from pathlib import Path
from typing import Any

E2E_DIR = Path(__file__).resolve().parent
DEFAULT_REPO_ROOT = E2E_DIR.parent


class TrackingTestResult(unittest.TextTestResult):
    def __init__(self, stream: Any, descriptions: bool, verbosity: int) -> None:
        super().__init__(stream, descriptions, verbosity)
        self.outcomes: list[dict[str, Any]] = []
        self._started: dict[str, float] = {}

    def startTest(self, test: unittest.TestCase) -> None:
        self._started[test.id()] = time.monotonic()
        super().startTest(test)

    def _elapsed(self, test: unittest.TestCase) -> float:
        return round(time.monotonic() - self._started.get(test.id(), time.monotonic()), 4)

    def addSuccess(self, test: unittest.TestCase) -> None:
        super().addSuccess(test)
        self.outcomes.append({"id": test.id(), "status": "pass", "duration_s": self._elapsed(test)})

    def addFailure(self, test: unittest.TestCase, err: Any) -> None:
        super().addFailure(test, err)
        self.outcomes.append({"id": test.id(), "status": "fail", "duration_s": self._elapsed(test)})

    def addError(self, test: unittest.TestCase, err: Any) -> None:
        super().addError(test, err)
        self.outcomes.append({"id": test.id(), "status": "error", "duration_s": self._elapsed(test)})

    def addSkip(self, test: unittest.TestCase, reason: str) -> None:
        super().addSkip(test, reason)
        self.outcomes.append(
            {"id": test.id(), "status": "skip", "reason": reason, "duration_s": self._elapsed(test)}
        )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run au-fuel-archive E2E tests.")
    parser.add_argument(
        "--tier",
        choices=("1", "2", "3", "4", "all"),
        default="all",
        help="Test tier to run (default: all)",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run against mock_collector.py and built-in infrastructure self-tests",
    )
    parser.add_argument(
        "--bin",
        default=None,
        help="Path to collector binary (defaults to target/release/au-fuel-collector or mock_collector.py)",
    )
    parser.add_argument(
        "--repo-root",
        default=str(DEFAULT_REPO_ROOT),
        help="Repository root directory",
    )
    parser.add_argument(
        "--json-report",
        default=None,
        help="Optional path to write JSON test report",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Verbose test output",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo_root = Path(args.repo_root).resolve()

    if args.bin:
        bin_path = Path(args.bin).resolve()
    elif args.self_test:
        bin_path = (E2E_DIR / "lib" / "mock_collector.py").resolve()
    else:
        bin_path = (repo_root / "target" / "release" / "au-fuel-collector").resolve()

    # Export E2E context env vars BEFORE test discovery
    os.environ["AU_FUEL_E2E_SELF_TEST"] = "1" if args.self_test else "0"
    os.environ["AU_FUEL_E2E_BIN"] = str(bin_path)
    os.environ["AU_FUEL_E2E_REPO_ROOT"] = str(repo_root)
    os.environ["AU_FUEL_E2E_VERBOSE"] = "1" if args.verbose else "0"

    if str(repo_root) not in sys.path:
        sys.path.insert(0, str(repo_root))

    if not args.self_test:
        if not bin_path.is_file() or not os.access(bin_path, os.X_OK):
            print(
                f"ERROR: Collector binary not found or not executable: {bin_path}",
                file=sys.stderr,
            )
            return 1

    requested_tiers = ["1", "2", "3", "4"] if args.tier == "all" else [args.tier]
    tests_dir = E2E_DIR / "tests"
    loader = unittest.TestLoader()
    master_suite = unittest.TestSuite()
    tier_counts: dict[str, int] = {}

    if args.self_test:
        from e2e.lib.self_test_suite import InfraSelfTests

        infra_suite = loader.loadTestsFromTestCase(InfraSelfTests)
        master_suite.addTests(infra_suite)
        tier_counts["self_test_infra"] = infra_suite.countTestCases()

    for tier in requested_tiers:
        pattern = f"tier{tier}_*.py"
        if tests_dir.is_dir() and list(tests_dir.glob(pattern)):
            discovered = loader.discover(
                start_dir=str(tests_dir),
                pattern=pattern,
                top_level_dir=str(repo_root),
            )
            count = discovered.countTestCases()
            tier_counts[f"tier{tier}"] = count
            master_suite.addTests(discovered)
        else:
            tier_counts[f"tier{tier}"] = 0
            if args.self_test:
                print(
                    f"[INFO] No {pattern} files in {tests_dir} yet (expected during E2E-M1)."
                )
            else:
                print(
                    f"ERROR: No tests discovered for requested tier {tier} ({tests_dir / pattern}).",
                    file=sys.stderr,
                )

    if not args.self_test:
        missing_tiers = [f"tier{t}" for t in requested_tiers if tier_counts.get(f"tier{t}", 0) == 0]
        if missing_tiers:
            print(
                f"ERROR: Zero tests discovered for tier(s): {', '.join(missing_tiers)}",
                file=sys.stderr,
            )
            return 1

    runner = unittest.TextTestRunner(
        verbosity=2 if args.verbose else 1,
        resultclass=TrackingTestResult,
    )
    result: TrackingTestResult = runner.run(master_suite)  # type: ignore[assignment]

    passed = result.wasSuccessful() and result.testsRun > 0
    if not args.self_test and any(tier_counts.get(f"tier{t}", 0) == 0 for t in requested_tiers):
        passed = False

    if args.json_report:
        report_path = Path(args.json_report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_obj = {
            "self_test": args.self_test,
            "tier": args.tier,
            "collector_bin": str(bin_path),
            "repo_root": str(repo_root),
            "tier_counts": tier_counts,
            "tests_run": result.testsRun,
            "failures": len(result.failures),
            "errors": len(result.errors),
            "skipped": len(result.skipped),
            "success": passed,
            "outcomes": result.outcomes,
        }
        report_path.write_text(json.dumps(report_obj, indent=2) + "\n", encoding="utf-8")

    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
