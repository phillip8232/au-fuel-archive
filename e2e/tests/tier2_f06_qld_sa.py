"""Tier 2 Boundary & Negative E2E Tests for Feature 6: QLD & SA FPPDirect Adapters."""

from __future__ import annotations

import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF06QldSaTier2(E2ETestCase):
    def test_f06_t2_qld_sa_9999_sentinel_filtered_out(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA",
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
        keys = {(r["station_id"], r["fuel_type"]) for r in ls_rows}
        self.assertNotIn(("QLD:61002", "P98"), keys)
        self.assertNotIn(("SA:71002", "P95"), keys)
        for r in ls_rows:
            self.assertLess(r["price_cpl"], 900.0)

    def test_f06_t2_qld_sa_ge_9990_and_le_0_sentinels_filtered_out(self) -> None:
        work = self.make_workdir()
        payload = h.load_t12_json("f06_qld_sa_sentinels.json")

        with MockFuelEnvironment() as env:
            env.qld.set_payload("data", payload)
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD",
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
        by_key = {(r["station_id"], r["fuel_type"]): r["price_cpl"] for r in ls_rows}
        self.assertEqual(
            set(by_key.keys()),
            {("QLD:61001", "U91"), ("QLD:61099", "U91")},
            f"Expected sentinel prices >=9990 and <=0 filtered out, got {by_key}",
        )
        self.assertAlmostEqual(by_key[("QLD:61001", "U91")], 189.9, places=2)

    def test_f06_t2_qld_401_bad_subscriber_token_isolated(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            bad_env = env.env_vars()
            bad_env["QLD_SUBSCRIBER_TOKEN"] = "wrong-token"
            bad_env["QLD_FUEL_TOKEN"] = "wrong-token"
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=bad_env,
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["QLD"]["status"], "error")
        self.assertEqual(st["adapters"]["SA"]["status"], "ok")

    def test_f06_t2_sa_403_forbidden_isolated(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.sa.inject_fault("*", status=403)
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["SA"]["status"], "error")
        self.assertEqual(st["adapters"]["QLD"]["status"], "ok")

    def test_f06_t2_fppdirect_missing_g1_region_and_unknown_brand_fallback(self) -> None:
        work = self.make_workdir()
        payload = h.load_t12_json("f06_qld_sa_sentinels.json")

        with MockFuelEnvironment() as env:
            env.qld.set_payload("data", payload)
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD",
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
        by_id = {r["station_id"]: r for r in st_rows}
        self.assertIsNone(by_id["QLD:61099"]["suburb"])
        self.assertEqual(by_id["QLD:61099"]["brand_normalized"], "Independent")

    def test_f06_t2_fppdirect_empty_site_prices_and_truncated_json(self) -> None:
        work = self.make_workdir()
        empty_qld = h.load_base_json("qld_data.json")
        empty_qld["SitePrices"] = []

        with MockFuelEnvironment() as env:
            env.qld.set_payload("data", empty_qld)
            res_empty = collector_driver.run_collect(
                self.ctx,
                states="QLD",
                with_tgp=False,
                data_dir=work / "d1",
                rollups_dir=work / "r1",
                status_file=work / "s1.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res_empty.returncode, 0, res_empty.stderr)
            st1 = json.loads((work / "s1.json").read_text(encoding="utf-8"))
            self.assertEqual(st1["adapters"]["QLD"]["status"], "ok")
            self.assertEqual(st1["adapters"]["QLD"]["price_count"], 0)

            env.sa.inject_fault("/Price/GetSitesPrices", status=200, malformed="truncated_json")
            res_trunc = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA",
                with_tgp=False,
                data_dir=work / "d2",
                rollups_dir=work / "r2",
                status_file=work / "s2.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res_trunc.returncode, 0, res_trunc.stderr)
            st2 = json.loads((work / "s2.json").read_text(encoding="utf-8"))
            self.assertEqual(st2["overall_status"], "degraded")
            self.assertEqual(st2["adapters"]["SA"]["status"], "error")
            self.assertEqual(st2["adapters"]["QLD"]["status"], "ok")
