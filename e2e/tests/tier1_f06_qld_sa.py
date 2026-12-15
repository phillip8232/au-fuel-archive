"""Tier 1 Happy-Path E2E Tests for Feature 6: QLD & SA FPPDirect Adapters."""

from __future__ import annotations

import json

from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF06QldSaTier1(E2ETestCase):
    def test_f06_t1_qld_and_sa_fpdapi_subscriber_token_and_geo_region_id(self) -> None:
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
            self.assertGreaterEqual(len(env.qld.requests), 5)
            self.assertGreaterEqual(len(env.sa.requests), 5)

            for r in env.qld.requests:
                self.assertEqual(
                    r.headers.get("authorization"),
                    f"FPDAPI SubscriberToken={env.secrets['QLD_SUBSCRIBER_TOKEN']}",
                )
                if r.path in ("/Subscriber/GetFullSiteDetails", "/Price/GetSitesPrices"):
                    self.assertEqual(r.query.get("geoRegionId"), ["1"])

            for r in env.sa.requests:
                self.assertEqual(
                    r.headers.get("authorization"),
                    f"FPDAPI SubscriberToken={env.secrets['SA_SUBSCRIBER_TOKEN']}",
                )
                if r.path in ("/Subscriber/GetFullSiteDetails", "/Price/GetSitesPrices"):
                    self.assertEqual(r.query.get("geoRegionId"), ["4"])

    def test_f06_t1_qld_sa_tenths_of_cent_price_scaling(self) -> None:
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
        by_key = {(r["station_id"], r["fuel_type"]): r["price_cpl"] for r in ls_rows}
        self.assertAlmostEqual(by_key[("QLD:61001", "U91")], 199.9, places=2)
        self.assertAlmostEqual(by_key[("QLD:61001", "ADBLUE")], 175.0, places=2)
        self.assertAlmostEqual(by_key[("SA:71002", "U91")], 186.9, places=2)

    def test_f06_t1_qld_sa_g1_suburb_lookup_via_geographic_regions(self) -> None:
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
        st_rows = parquet_helper.inspect_parquet(
            work / "data" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        by_id = {r["station_id"]: r for r in st_rows}
        self.assertEqual(by_id["QLD:61002"]["suburb"], "Fortitude Valley")
        self.assertEqual(by_id["SA:71002"]["suburb"], "Glenelg")

    def test_f06_t1_qld_sa_s_array_fields_mapped_to_stations_parquet(self) -> None:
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
        st_rows = parquet_helper.inspect_parquet(
            work / "data" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        by_id = {r["station_id"]: r for r in st_rows}
        q1 = by_id["QLD:61001"]
        self.assertEqual(q1["name"], "Shell Brisbane City")
        self.assertEqual(q1["address"], "180 Adelaide St")
        self.assertEqual(q1["brand_raw"], "Shell")
        self.assertEqual(q1["postcode"], "4000")
        self.assertAlmostEqual(q1["lat"], -27.4678, places=4)
        self.assertAlmostEqual(q1["lng"], 153.0251, places=4)

        s1 = by_id["SA:71001"]
        self.assertEqual(s1["name"], "OTR Adelaide CBD")
        self.assertEqual(s1["brand_raw"], "OTR")
        self.assertEqual(s1["postcode"], "5000")

    def test_f06_t1_qld_adblue_and_sa_lpg_fuel_mapping(self) -> None:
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
        self.assertIn(("QLD:61001", "ADBLUE"), keys)
        self.assertIn(("SA:71001", "LPG"), keys)

    def test_f06_t1_brisbane_and_adelaide_rollups_generated(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        for slug, expected_cnt in (("brisbane", 2), ("adelaide", 2)):
            cpath = work / "rollups" / "cities" / f"{slug}.json"
            self.assertTrue(validators.validate_rollup_json(cpath).ok)
            cdata = json.loads(cpath.read_text(encoding="utf-8"))
            u91 = [d for d in cdata["days"] if d["fuel_type"] == "U91"][0]
            self.assertEqual(u91["station_count"], expected_cnt)
