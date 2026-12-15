"""Tier 2 Boundary & Negative E2E Tests for Feature 3: Parallel Runner & Partial-Failure Isolation."""

from __future__ import annotations

import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF03RunnerIsolationTier2(E2ETestCase):
    def test_f03_t2_multi_adapter_partial_failure_still_degraded_and_zero_exit(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.qld.inject_fault("*", status=503)
            env.sa.inject_fault("*", status=401)
            env.wa.inject_fault("*", status=200, malformed="invalid_xml")
            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertTrue(validators.validate_status_json(status_file).ok)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        for err_st in ("QLD", "SA", "WA"):
            self.assertEqual(st["adapters"][err_st]["status"], "error")
        for ok_st in ("NSW", "TAS", "VIC", "NT", "TGP"):
            self.assertEqual(st["adapters"][ok_st]["status"], "ok")

    def test_f03_t2_all_scheduled_adapters_fail_status_error_and_nonzero_exit(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.qld.inject_fault("*", status=503)
            env.sa.inject_fault("*", status=503)
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertNotEqual(res.returncode, 0)
        if status_file.is_file():
            st = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st["overall_status"], "error")
            self.assertEqual(st["adapters"]["QLD"]["status"], "error")
            self.assertEqual(st["adapters"]["SA"]["status"], "error")

    def test_f03_t2_malformed_payload_isolated_to_failing_adapter(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.nsw.inject_fault("/FuelPriceCheck/*", status=200, malformed="truncated_json")
            env.tgp.inject_fault("*", status=200, malformed="invalid_html")
            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        for err_st in ("NSW", "TAS", "TGP"):
            self.assertEqual(st["adapters"][err_st]["status"], "error")
        for ok_st in ("VIC", "QLD", "SA", "WA", "NT"):
            self.assertEqual(st["adapters"][ok_st]["status"], "ok")

    def test_f03_t2_slow_adapter_delay_does_not_block_other_adapters(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            sa_data = h.load_base_json("sa_data.json")
            import time as _t
            def _slow_sites(req):
                _t.sleep(1.2)
                return 200, {"Content-Type": "application/json"}, json.dumps({"S": sa_data["S"]}).encode("utf-8")
            env.sa.set_override("/Subscriber/GetFullSiteDetails", _slow_sites)

            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
                timeout_s=30.0,
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "ok")
        self.assertEqual(st["adapters"]["NSW"]["status"], "ok")
        self.assertEqual(st["adapters"]["SA"]["status"], "ok")

    def test_f03_t2_failed_adapter_preserves_prior_latest_state_rows(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            r1 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            qld_before_ls = [
                r
                for r in parquet_helper.inspect_parquet(
                    work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
                )["rows"]
                if r["state"] == "QLD"
            ]
            qld_before_pe = len(h.read_all_price_events(work / "data", state="QLD", self_test=self.ctx.self_test))

            env.qld.inject_fault("*", status=503)
            for _ in range(2):
                r2 = collector_driver.run_collect(
                    self.ctx,
                    states="LIVE",
                    with_tgp=False,
                    data_dir=work / "data",
                    rollups_dir=work / "rollups",
                    status_file=status_file,
                    env_overrides=env.env_vars(),
                )
                self.assertEqual(r2.returncode, 0, r2.stderr)

        qld_after_ls = [
            r
            for r in parquet_helper.inspect_parquet(
                work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
            )["rows"]
            if r["state"] == "QLD"
        ]
        qld_after_pe = len(h.read_all_price_events(work / "data", state="QLD", self_test=self.ctx.self_test))
        self.assertEqual(len(qld_after_ls), len(qld_before_ls))
        self.assertEqual(qld_after_pe, qld_before_pe)

    def test_f03_t2_fail_threshold_boundary_n_minus_1_vs_n(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"
        status_file.write_text(
            json.dumps(
                {
                    "generated_at_utc": "2026-12-15T07:00:00Z",
                    "overall_status": "degraded",
                    "adapters": {
                        "NSW": {
                            "state": "NSW", "status": "ok", "station_count": 3, "price_count": 10,
                            "changed_events": 0, "consecutive_failures": 0,
                            "last_success_utc": "2026-12-15T07:00:00Z", "last_error": None,
                        },
                        "QLD": {
                            "state": "QLD", "status": "error", "station_count": 0, "price_count": 0,
                            "changed_events": 0, "consecutive_failures": 2,
                            "last_success_utc": "2026-12-15T01:00:00Z", "last_error": "HTTP 503",
                        },
                    },
                }
            ),
            encoding="utf-8",
        )
        r_ok = collector_driver.run_status(self.ctx, status_file=status_file, fail_threshold=3)
        self.assertEqual(r_ok.returncode, 0, r_ok.stderr)
        r_fail = collector_driver.run_status(self.ctx, status_file=status_file, fail_threshold=2)
        self.assertNotEqual(r_fail.returncode, 0)
