"""Tier 1 Happy-Path E2E Tests for Feature 7: WA FuelWatch RSS/XML Adapter."""

from __future__ import annotations

import json
import re

from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF07WaTier1(E2ETestCase):
    def test_f07_t1_wa_fetches_all_seven_known_products(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            requested_products = {
                r.query.get("Product", r.query.get("product", [""]))[0]
                for r in env.wa.requests
            }
            self.assertTrue({"1", "2", "4", "5", "6", "10", "11"}.issubset(requested_products))

        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        self.assertEqual(
            {r["fuel_type"] for r in ls_rows},
            {"U91", "P95", "DL", "LPG", "P98", "E85", "PDL"},
        )

    def test_f07_t1_wa_deterministic_sha256_native_id_stable_across_runs(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            r1 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "d1",
                rollups_dir=work / "r1",
                status_file=work / "s1.json",
                env_overrides=env.env_vars(),
            )
            r2 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "d2",
                rollups_dir=work / "r2",
                status_file=work / "s2.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(r1.returncode, 0, r1.stderr)
        self.assertEqual(r2.returncode, 0, r2.stderr)
        sids1 = {
            r["station_id"]
            for r in parquet_helper.inspect_parquet(
                work / "d1" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
            )["rows"]
        }
        sids2 = {
            r["station_id"]
            for r in parquet_helper.inspect_parquet(
                work / "d2" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
            )["rows"]
        }
        self.assertGreater(len(sids1), 0)
        for sid in sids1:
            self.assertRegex(sid, r"^WA:[0-9a-f]{16}$")
        self.assertEqual(sids1, sids2)

    def test_f07_t1_wa_awst_0600_lock_timestamp_converted_to_utc(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        self.assertGreater(len(ls_rows), 0)
        for r in ls_rows:
            # 2026-12-15 06:00 AWST (+08:00) == 2026-12-14T22:00:00.000000Z
            self.assertEqual(r["source_updated_at_utc"], "2026-12-14T22:00:00.000000Z")

    def test_f07_t1_wa_missing_postcode_stored_as_null(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st_rows = parquet_helper.inspect_parquet(
            work / "data" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        self.assertGreater(len(st_rows), 0)
        for r in st_rows:
            self.assertIsNone(r["postcode"])
            self.assertTrue(r["suburb"])
            self.assertIsNotNone(r["lat"])
            self.assertIsNotNone(r["lng"])

    def test_f07_t1_wa_browser_user_agent_accepted_when_enforced(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment(wa_require_browser_ua=True) as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertGreaterEqual(len(env.wa.requests), 7)
            for req in env.wa.requests:
                self.assertIn("mozilla", req.headers.get("user-agent", "").lower())

    def test_f07_t1_wa_perth_rollup_includes_perth_subiaco_excludes_bunbury(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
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
        perth_path = work / "rollups" / "cities" / "perth.json"
        self.assertTrue(validators.validate_rollup_json(perth_path).ok)
        perth = json.loads(perth_path.read_text(encoding="utf-8"))
        u91 = [d for d in perth["days"] if d["fuel_type"] == "U91"][0]
        # Perth (179.9) & Subiaco (183.5) included; Bunbury (191.9) excluded
        self.assertEqual(u91["station_count"], 2)
        self.assertAlmostEqual(u91["median_cpl"], 181.7, places=2)
