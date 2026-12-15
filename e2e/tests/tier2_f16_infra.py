"""Tier 2 Boundary & Negative E2E Tests for Feature 16: E2E Runner, Mock Infrastructure & Self-Test."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF16InfraTier2(E2ETestCase):
    def test_f16_t2_parquet_inspect_rejects_invalid_and_truncated_parquet(self) -> None:
        work = self.make_workdir()
        bad_bin = work / "corrupt_not_parquet.bin"
        trunc_pq = work / "corrupt_truncated.parquet"
        bad_bin.write_bytes((h.TIER12_FIXTURES_DIR / "corrupt_not_parquet.bin").read_bytes())
        trunc_pq.write_bytes((h.TIER12_FIXTURES_DIR / "corrupt_truncated.parquet").read_bytes())

        for target in (bad_bin, trunc_pq):
            with self.subTest(target=target.name):
                with self.assertRaises((RuntimeError, ValueError)):
                    parquet_helper.inspect_parquet(target, self_test=self.ctx.self_test)

        with self.assertRaises(FileNotFoundError):
            parquet_helper.inspect_parquet(work / "missing.parquet", self_test=self.ctx.self_test)

        if parquet_helper.is_cargo_available():
            bin_path = parquet_helper.ensure_parquet_inspector_built()
            p = subprocess.run([str(bin_path), str(bad_bin)], capture_output=True, text=True, check=False)
            self.assertEqual(p.returncode, 1)

    def test_f16_t2_runner_rejects_missing_bin_and_invalid_tier(self) -> None:
        runner_path = self.ctx.repo_root / "e2e" / "run_e2e.py"
        r_bin = subprocess.run(
            [sys.executable, str(runner_path), "--bin", "/nonexistent/au-fuel-collector", "--tier", "1"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(r_bin.returncode, 1)

        r_tier = subprocess.run(
            [sys.executable, str(runner_path), "--tier", "99"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(r_tier.returncode, 2)

    def test_f16_t2_runner_tier1_vs_tier2_isolation_and_failure_exit(self) -> None:
        work = self.make_workdir()
        fake_e2e = work / "fake_e2e"
        (fake_e2e / "tests").mkdir(parents=True)
        (fake_e2e / "tests" / "__init__.py").write_text("", encoding="utf-8")
        (fake_e2e / "tests" / "tier1_ok.py").write_text(
            "import unittest\nclass T1(unittest.TestCase):\n    def test_pass(self):\n        self.assertEqual(1, 1)\n",
            encoding="utf-8",
        )
        (fake_e2e / "tests" / "tier2_fail.py").write_text(
            "import unittest\nclass T2(unittest.TestCase):\n    def test_fail(self):\n        self.fail('deliberate')\n",
            encoding="utf-8",
        )
        dummy_bin = work / "dummy_bin.sh"
        dummy_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        dummy_bin.chmod(0o755)

        def _invoke(tier: str, rep_name: str):
            rep = work / rep_name
            code = (
                "import sys; from pathlib import Path; "
                f"sys.path.insert(0, {str(self.ctx.repo_root)!r}); "
                "from e2e import run_e2e; "
                f"run_e2e.E2E_DIR = Path({str(fake_e2e)!r}); "
                f"rc = run_e2e.main(['--tier', {tier!r}, '--bin', {str(dummy_bin)!r}, "
                f"'--repo-root', {str(work)!r}, '--json-report', {str(rep)!r}]); "
                "sys.exit(rc)"
            )
            p = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
            return p.returncode, json.loads(rep.read_text(encoding="utf-8"))

        rc1, rep1 = _invoke("1", "rep1.json")
        self.assertEqual(rc1, 0)
        self.assertEqual(rep1["tier_counts"], {"tier1": 1})
        self.assertTrue(rep1["success"])

        rc2, rep2 = _invoke("2", "rep2.json")
        self.assertEqual(rc2, 1)
        self.assertEqual(rep2["tier_counts"], {"tier2": 1})
        self.assertEqual(rep2["failures"], 1)
        self.assertFalse(rep2["success"])

    def test_f16_t2_self_test_fault_injection_hooks_detect_defects(self) -> None:
        env = dict(os.environ)
        env["AU_FUEL_E2E_SELF_TEST"] = "1"
        env["AU_FUEL_E2E_REPO_ROOT"] = str(self.ctx.repo_root)
        env["AU_FUEL_E2E_BIN"] = str(self.ctx.repo_root / "e2e" / "lib" / "mock_collector.py")
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "unittest",
                "e2e.lib.self_test_suite.InfraSelfTests.test_negative_fault_injections_caught_by_assertions",
            ],
            cwd=str(self.ctx.repo_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + "\n" + proc.stderr)

    def test_f16_t2_mock_server_bounded_faults_and_port_reuse(self) -> None:
        with MockFuelEnvironment(require_auth=False) as env:
            env.tgp.inject_fault("*", status=503, count=2)
            for _ in range(2):
                with self.assertRaises(urllib.error.HTTPError) as exc:
                    urllib.request.urlopen(env.env_vars()["AU_FUEL_TGP_URL"])
                self.assertEqual(exc.exception.code, 503)
            with urllib.request.urlopen(env.env_vars()["AU_FUEL_TGP_URL"]) as ok_resp:
                self.assertEqual(ok_resp.status, 200)

        # Sequential start/stop should bind cleanly without EADDRINUSE
        for _ in range(3):
            with MockFuelEnvironment() as env:
                self.assertGreater(env.nsw.port, 0)
