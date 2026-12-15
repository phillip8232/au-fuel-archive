"""Tier 1 Happy-Path E2E Tests for Feature 3: Parallel Runner & Partial-Failure Isolation."""

from __future__ import annotations

import json

from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF03RunnerIsolationTier1(E2ETestCase):
    def test_f03_t1_all_adapters_parallel_success_status_ok(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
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
        vs = validators.validate_status_json(status_file)
        self.assertTrue(vs.ok, vs.errors)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "ok")
        for key in ("NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT", "TGP"):
            self.assertEqual(st["adapters"][key]["status"], "ok")
            self.assertEqual(st["adapters"][key]["consecutive_failures"], 0)
            self.assertIsNone(st["adapters"][key]["last_error"])

    def test_f03_t1_single_adapter_http_503_isolated_degraded(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.qld.inject_fault("*", status=503)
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
        self.assertEqual(st["adapters"]["QLD"]["status"], "error")
        self.assertEqual(st["adapters"]["QLD"]["consecutive_failures"], 1)
        for ok_key in ("NSW", "TAS", "VIC", "WA", "SA", "NT", "TGP"):
            self.assertEqual(st["adapters"][ok_key]["status"], "ok")

    def test_f03_t1_consecutive_failures_increment_and_reset_on_recovery(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.qld.inject_fault("*", status=503)
            for expected in (1, 2, 3):
                r = collector_driver.run_collect(
                    self.ctx,
                    states="LIVE",
                    with_tgp=False,
                    data_dir=work / "data",
                    rollups_dir=work / "rollups",
                    status_file=status_file,
                    env_overrides=env.env_vars(),
                )
                self.assertEqual(r.returncode, 0, r.stderr)
                st = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual(st["adapters"]["QLD"]["consecutive_failures"], expected)

            self.assertNotEqual(
                collector_driver.run_status(self.ctx, status_file=status_file, fail_threshold=3).returncode,
                0,
            )

            env.qld.clear_faults()
            r_rec = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r_rec.returncode, 0, r_rec.stderr)
            st_rec = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st_rec["overall_status"], "ok")
            self.assertEqual(st_rec["adapters"]["QLD"]["status"], "ok")
            self.assertEqual(st_rec["adapters"]["QLD"]["consecutive_failures"], 0)
            self.assertIsNone(st_rec["adapters"]["QLD"]["last_error"])
            self.assertEqual(
                collector_driver.run_status(self.ctx, status_file=status_file, fail_threshold=3).returncode,
                0,
            )

    def test_f03_t1_hybrid_schedule_skipped_adapter_preserves_status_and_state(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            r1 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)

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

        st = json.loads(status_file.read_text(encoding="utf-8"))
        for skipped in ("WA", "VIC", "TGP"):
            self.assertEqual(st["adapters"][skipped]["status"], "skipped")
        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        self.assertEqual({r["state"] for r in ls_rows}, {"NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"})

    def test_f03_t1_skipped_adapter_preserves_prior_consecutive_failures(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.qld.inject_fault("*", status=503)
            r1 = collector_driver.run_collect(
                self.ctx,
                states="NSW,QLD",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            st1 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st1["adapters"]["QLD"]["consecutive_failures"], 1)

            r2 = collector_driver.run_collect(
                self.ctx,
                states="WA,VIC",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)

        st2 = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st2["overall_status"], "ok")
        self.assertEqual(st2["adapters"]["QLD"]["status"], "skipped")
        self.assertEqual(st2["adapters"]["QLD"]["consecutive_failures"], 1)
        self.assertEqual(st2["adapters"]["QLD"]["last_error"], st1["adapters"]["QLD"]["last_error"])
        self.assertNotEqual(
            collector_driver.run_status(self.ctx, status_file=status_file, fail_threshold=1).returncode,
            0,
        )

    def test_f03_t1_tgp_failure_isolated_from_state_adapters(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.tgp.inject_fault("*", status=503)
            res = collector_driver.run_collect(
                self.ctx,
                states="WA,VIC",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["TGP"]["status"], "error")
        self.assertEqual(st["adapters"]["WA"]["status"], "ok")
        self.assertEqual(st["adapters"]["VIC"]["status"], "ok")
