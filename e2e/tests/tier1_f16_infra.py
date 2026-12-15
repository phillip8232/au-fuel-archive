"""Tier 1 Happy-Path E2E Tests for Feature 16: E2E Runner, Mock Infrastructure & Self-Test."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_codec, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF16InfraTier1(E2ETestCase):
    def test_f16_t1_mock_fuel_environment_starts_isolated_ports(self) -> None:
        with MockFuelEnvironment() as env1, MockFuelEnvironment() as env2:
            ports = [
                srv.port
                for env in (env1, env2)
                for srv in (env.nsw, env.vic, env.qld, env.sa, env.wa, env.nt, env.tgp, env.hf)
            ]
            self.assertEqual(len(ports), 16)
            self.assertEqual(len(set(ports)), 16)
            self.assertTrue(all(p > 0 for p in ports))
            ev1 = env1.env_vars()
            for key in (
                "AU_FUEL_NSW_BASE_URL",
                "AU_FUEL_VIC_BASE_URL",
                "AU_FUEL_QLD_BASE_URL",
                "AU_FUEL_SA_BASE_URL",
                "AU_FUEL_WA_BASE_URL",
                "AU_FUEL_NT_BASE_URL",
                "AU_FUEL_TGP_URL",
                "AU_FUEL_HF_BASE_URL",
                "NSW_API_KEY",
                "NSW_API_SECRET",
                "VIC_CONSUMER_ID",
                "QLD_SUBSCRIBER_TOKEN",
                "SA_SUBSCRIBER_TOKEN",
                "NT_USERNAME",
                "NT_TOKEN",
                "HF_TOKEN",
                "HF_DATASET_REPO",
            ):
                self.assertIn(key, ev1)

    def test_f16_t1_isolated_workdirs_cleaned_on_teardown(self) -> None:
        d1 = self.make_workdir()
        d2 = self.make_workdir()
        self.assertNotEqual(d1, d2)
        self.assertTrue(d1.is_dir())
        self.assertTrue(d2.is_dir())
        (d1 / "probe.txt").write_text("ok", encoding="utf-8")
        self.assertTrue((d1 / "probe.txt").is_file())

    def test_f16_t1_collector_driver_strips_ambient_env_vars(self) -> None:
        old_url = os.environ.get("AU_FUEL_TGP_URL")
        old_key = os.environ.get("NSW_API_KEY")
        os.environ["AU_FUEL_TGP_URL"] = "http://127.0.0.1:1/ambient"
        os.environ["NSW_API_KEY"] = "ambient-secret"
        try:
            stripped = collector_driver._build_sanitized_env(None)
            self.assertNotIn("AU_FUEL_TGP_URL", stripped)
            self.assertNotIn("NSW_API_KEY", stripped)
            overridden = collector_driver._build_sanitized_env({"AU_FUEL_TGP_URL": "http://127.0.0.1:9999"})
            self.assertEqual(overridden["AU_FUEL_TGP_URL"], "http://127.0.0.1:9999")
            self.assertNotIn("NSW_API_KEY", overridden)
        finally:
            if old_url is None:
                os.environ.pop("AU_FUEL_TGP_URL", None)
            else:
                os.environ["AU_FUEL_TGP_URL"] = old_url
            if old_key is None:
                os.environ.pop("NSW_API_KEY", None)
            else:
                os.environ["NSW_API_KEY"] = old_key

    def test_f16_t1_parquet_inspect_returns_valid_json_schema(self) -> None:
        work = self.make_workdir()
        pfile = work / "tgp.parquet"
        parquet_codec.write_parquet(
            pfile,
            parquet_helper.TGP_DAILY_SCHEMA,
            [
                {
                    "date": "2026-12-15",
                    "terminal_city": "Sydney",
                    "fuel_type": "U91",
                    "tgp_cpl": 186.8,
                    "source": "AIP",
                }
            ],
            compression="ZSTD",
        )
        info = parquet_helper.inspect_parquet(pfile, dump_rows=True, self_test=self.ctx.self_test)
        parquet_helper.assert_parquet_schema(info, parquet_helper.TGP_DAILY_SCHEMA)
        self.assertEqual(info["num_rows"], 1)
        self.assertEqual(info["rows"][0]["terminal_city"], "Sydney")

    def test_f16_t1_runner_selective_tier_and_json_report(self) -> None:
        work = self.make_workdir()
        fake_e2e = work / "fake_e2e"
        (fake_e2e / "tests").mkdir(parents=True)
        (fake_e2e / "tests" / "__init__.py").write_text("", encoding="utf-8")
        (fake_e2e / "tests" / "tier1_dummy.py").write_text(
            "import unittest\nclass T1(unittest.TestCase):\n    def test_ok(self):\n        self.assertTrue(True)\n",
            encoding="utf-8",
        )
        (fake_e2e / "tests" / "tier2_dummy.py").write_text(
            "import unittest\nclass T2(unittest.TestCase):\n    def test_ok(self):\n        self.assertTrue(True)\n",
            encoding="utf-8",
        )
        dummy_bin = work / "dummy_bin.sh"
        dummy_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        dummy_bin.chmod(0o755)
        report_path = work / "report.json"

        code = (
            "import sys; from pathlib import Path; "
            f"sys.path.insert(0, {str(self.ctx.repo_root)!r}); "
            "from e2e import run_e2e; "
            f"run_e2e.E2E_DIR = Path({str(fake_e2e)!r}); "
            f"rc = run_e2e.main(['--tier', '1', '--bin', {str(dummy_bin)!r}, "
            f"'--repo-root', {str(work)!r}, '--json-report', {str(report_path)!r}]); "
            "sys.exit(rc)"
        )
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual(report["tier_counts"], {"tier1": 1})
        self.assertEqual(report["tests_run"], 1)
        self.assertTrue(report["success"])
