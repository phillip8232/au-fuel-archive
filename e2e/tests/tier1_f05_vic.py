"""Tier 1 Happy-Path E2E Tests for Feature 5: VIC Service Victoria Servo Saver Adapter."""

from __future__ import annotations

import json
import uuid

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF05VicTier1(E2ETestCase):
    def test_f05_t1_vic_required_headers_sent(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertGreaterEqual(len(env.vic.requests), 2)
            for req in env.vic.requests:
                self.assertTrue(req.headers.get("user-agent"), "Missing User-Agent")
                self.assertEqual(
                    req.headers.get("x-consumer-id"), env.secrets["VIC_CONSUMER_ID"]
                )
                txid = req.headers.get("x-transactionid", "")
                self.assertTrue(txid, "Missing x-transactionid")
                uuid.UUID(txid)

    def test_f05_t1_vic_dsl_and_pdsl_fuel_normalization(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC",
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
        st1_fuels = {r["fuel_type"]: r["price_cpl"] for r in ls_rows if r["station_id"] == "VIC:vic-st-01"}
        self.assertEqual(st1_fuels["DL"], 194.9)
        self.assertEqual(st1_fuels["PDL"], 201.9)
        self.assertNotIn("DSL", st1_fuels)
        self.assertNotIn("PDSL", st1_fuels)

    def test_f05_t1_vic_single_string_address_suburb_postcode_parsing(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC",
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
        self.assertEqual(by_id["VIC:vic-st-01"]["suburb"], "Melbourne")
        self.assertEqual(by_id["VIC:vic-st-01"]["postcode"], "3000")
        self.assertEqual(by_id["VIC:vic-st-03"]["suburb"], "Richmond")
        self.assertEqual(by_id["VIC:vic-st-03"]["postcode"], "3121")

    def test_f05_t1_vic_24h_lag_source_updated_at_utc_preserved(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        pe_rows = h.read_all_price_events(work / "data", state="VIC", self_test=self.ctx.self_test)
        st1_u91 = [r for r in pe_rows if r["station_id"] == "VIC:vic-st-01" and r["fuel_type"] == "U91"][0]
        self.assertEqual(st1_u91["source_updated_at_utc"], "2026-12-14T07:00:00.000000Z")
        self.assertGreater(st1_u91["recorded_at_utc"], st1_u91["source_updated_at_utc"])

    def test_f05_t1_vic_brand_lookup_from_reference_data(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC",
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
        self.assertEqual(by_id["VIC:vic-st-03"]["brand_raw"], "7-Eleven")
        self.assertEqual(by_id["VIC:vic-st-01"]["brand_raw"], "Shell")

    def test_f05_t1_vic_melbourne_rollup_aggregates_u91_e10_dl(self) -> None:
        work = self.make_workdir()
        vic_prices = h.load_base_json("vic_prices.json")
        # Exclude Geelong (64.63 km edge case) so both implementations count exact 2 Melbourne stations
        vic_prices["fuelPriceDetails"] = [
            d for d in vic_prices["fuelPriceDetails"] if d["fuelStation"]["id"] != "vic-st-02"
        ]

        with MockFuelEnvironment() as env:
            env.vic.set_payload("prices", vic_prices)
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        mel_path = work / "rollups" / "cities" / "melbourne.json"
        self.assertTrue(validators.validate_rollup_json(mel_path).ok)
        mel = json.loads(mel_path.read_text(encoding="utf-8"))
        by_fuel = {d["fuel_type"]: d for d in mel["days"]}
        self.assertEqual(set(by_fuel.keys()), {"U91", "E10", "DL"})
        self.assertEqual(by_fuel["U91"]["station_count"], 2)
        self.assertAlmostEqual(by_fuel["U91"]["min_cpl"], 185.9, places=2)
        self.assertAlmostEqual(by_fuel["U91"]["median_cpl"], 187.4, places=2)
        self.assertAlmostEqual(by_fuel["U91"]["max_cpl"], 188.9, places=2)
