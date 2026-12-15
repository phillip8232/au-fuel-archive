"""Tier 1 Happy-Path E2E Tests for Feature 9: AIP Daily Terminal Gate Prices Adapter."""

from __future__ import annotations

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF09TgpTier1(E2ETestCase):
    def test_f09_t1_all_7_terminal_cities_parsed(self) -> None:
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
        tgp_info = parquet_helper.inspect_parquet(
            work / "data" / "tgp_daily.parquet", dump_rows=True, self_test=self.ctx.self_test
        )
        parquet_helper.assert_parquet_schema(tgp_info, parquet_helper.TGP_DAILY_SCHEMA)
        cities = {r["terminal_city"] for r in tgp_info["rows"]}
        self.assertEqual(
            cities,
            {"Sydney", "Melbourne", "Brisbane", "Adelaide", "Darwin", "Perth", "Hobart"},
        )

    def test_f09_t1_ulp_and_diesel_mapped_to_u91_and_dl(self) -> None:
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
        rows = parquet_helper.inspect_parquet(
            work / "data" / "tgp_daily.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        self.assertEqual(len(rows), 70)  # 7 cities * 5 weekdays * 2 fuels
        self.assertEqual({r["fuel_type"] for r in rows}, {"U91", "DL"})
        self.assertTrue(all(r["source"] == "AIP" for r in rows))

        by_key = {(r["date"], r["terminal_city"], r["fuel_type"]): r["tgp_cpl"] for r in rows}
        self.assertAlmostEqual(by_key[("2026-12-15", "Sydney", "U91")], 186.8, places=2)
        self.assertAlmostEqual(by_key[("2026-12-15", "Sydney", "DL")], 192.1, places=2)

    def test_f09_t1_ordinal_date_suffixes_parsed(self) -> None:
        work = self.make_workdir()
        ordinals_html = h.load_t12_text("tgp_aip_ordinals.html")

        with MockFuelEnvironment() as env:
            env.tgp.set_payload("html", ordinals_html)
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
        dates = {r["date"] for r in rows}
        self.assertEqual(
            dates,
            {
                "2026-10-31",
                "2026-11-01",
                "2026-11-02",
                "2026-11-03",
                "2026-11-22",
                "2026-12-15",
            },
        )

    def test_f09_t1_upsert_idempotency_across_runs(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            r1 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            r2 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)

            info2 = parquet_helper.inspect_parquet(
                work / "data" / "tgp_daily.parquet", dump_rows=True, self_test=self.ctx.self_test
            )
            self.assertEqual(info2["num_rows"], 70)

            # Update 2026-12-15 Sydney U91 price and verify upsert overwrites in-place
            updated_html = h.load_base_text("tgp_aip.html").replace("186.8", "189.9")
            env.tgp.set_payload("html", updated_html)
            r3 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r3.returncode, 0, r3.stderr)

        info3 = parquet_helper.inspect_parquet(
            work / "data" / "tgp_daily.parquet", dump_rows=True, self_test=self.ctx.self_test
        )
        self.assertEqual(info3["num_rows"], 70)
        syd_u91 = [
            r
            for r in info3["rows"]
            if r["date"] == "2026-12-15" and r["terminal_city"] == "Sydney" and r["fuel_type"] == "U91"
        ][0]
        self.assertAlmostEqual(syd_u91["tgp_cpl"], 189.9, places=2)

    def test_f09_t1_smoke_tgp_unauthenticated_succeeds(self) -> None:
        with MockFuelEnvironment() as env:
            res = collector_driver.run_smoke(
                self.ctx,
                states="TGP",
                env_overrides={"AU_FUEL_TGP_URL": env.env_vars()["AU_FUEL_TGP_URL"]},
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertGreaterEqual(len(env.tgp.requests), 1)
            self.assertEqual(env.tgp.requests[0].method, "GET")
