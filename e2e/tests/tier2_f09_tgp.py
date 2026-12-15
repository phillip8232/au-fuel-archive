"""Tier 2 Boundary & Negative E2E Tests for Feature 9: AIP Daily Terminal Gate Prices Adapter."""

from __future__ import annotations

import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF09TgpTier2(E2ETestCase):
    def test_f09_t2_http_500_isolated_when_other_adapters_ok(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.tgp.inject_fault("*", status=500)
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW",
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
        self.assertEqual(st["adapters"]["TGP"]["consecutive_failures"], 1)
        self.assertEqual(st["adapters"]["NSW"]["status"], "ok")

    def test_f09_t2_malformed_html_no_tgptable(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.tgp.inject_fault("*", status=200, malformed="invalid_html")
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW",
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
        self.assertEqual(st["adapters"]["NSW"]["status"], "ok")

    def test_f09_t2_weekend_empty_cells_and_missing_city_cells(self) -> None:
        work = self.make_workdir()
        partial_html = h.load_t12_text("tgp_aip_weekend_partial.html")

        with MockFuelEnvironment() as env:
            env.tgp.set_payload("html", partial_html)
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        rows = parquet_helper.inspect_parquet(
            work / "data" / "tgp_daily.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        # 7 cities * 2 non-empty days * 2 fuels minus 1 blank Brisbane U91 cell on 2026-12-14 = 27 rows
        self.assertEqual(len(rows), 27)
        self.assertNotIn("2026-12-12", {r["date"] for r in rows})
        self.assertTrue(all(r["tgp_cpl"] > 0.0 for r in rows))

    def test_f09_t2_no_e10_table_published_by_aip(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        rows = parquet_helper.inspect_parquet(
            work / "data" / "tgp_daily.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        self.assertNotIn("E10", {r["fuel_type"] for r in rows})

    def test_f09_t2_all_only_tgp_failure_returns_nonzero_and_error_status(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.nsw.inject_fault("*", status=503)
            env.tgp.inject_fault("*", status=503)
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertNotEqual(res.returncode, 0)
        if status_file.is_file():
            st = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st["overall_status"], "error")
            self.assertEqual(st["adapters"]["NSW"]["status"], "error")
            self.assertEqual(st["adapters"]["TGP"]["status"], "error")
