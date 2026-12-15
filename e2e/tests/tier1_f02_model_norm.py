"""Tier 1 Happy-Path E2E Tests for Feature 2: Canonical Data Model & Normalization."""

from __future__ import annotations

import json
import re

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase

CANONICAL_FUELS = {"U91", "E10", "P95", "P98", "DL", "PDL", "LPG", "E85", "ADBLUE"}


class TestF02ModelNormTier1(E2ETestCase):
    def test_f02_t1_all_nine_canonical_fuel_types_emitted(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", cases["nsw_all_fuels"])
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)

        ls_info = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )
        emitted_fuels = {r["fuel_type"] for r in ls_info["rows"]}
        self.assertEqual(emitted_fuels, CANONICAL_FUELS)

        pe_rows = h.read_all_price_events(work / "data", state="NSW", self_test=self.ctx.self_test)
        self.assertEqual({r["fuel_type"] for r in pe_rows}, CANONICAL_FUELS)

    def test_f02_t1_fuel_aliases_normalized_across_states(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", cases["nsw_all_fuels"])
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,VIC,QLD,NT",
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
        by_state_fuels: dict[str, set[str]] = {}
        for r in ls_rows:
            self.assertIn(r["fuel_type"], CANONICAL_FUELS)
            by_state_fuels.setdefault(r["state"], set()).add(r["fuel_type"])

        self.assertTrue({"U91", "P95", "ADBLUE"}.issubset(by_state_fuels["NSW"]))
        self.assertTrue({"DL", "PDL"}.issubset(by_state_fuels["VIC"]))
        self.assertTrue({"U91", "E10", "DL", "ADBLUE"}.issubset(by_state_fuels["QLD"]))
        self.assertIn("ADBLUE", by_state_fuels["NT"])

    def test_f02_t1_station_id_state_native_format_all_states(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)

        tables = h.assert_all_canonical_parquets(work / "data", self_test=self.ctx.self_test)
        station_ids = {r["station_id"] for r in tables["stations"]["rows"]}
        for row in tables["stations"]["rows"]:
            self.assertRegex(row["station_id"], r"^[A-Z]{2,3}:[A-Za-z0-9_-]+$")
            self.assertTrue(row["station_id"].startswith(f"{row['state']}:"))
        for row in tables["latest_state"]["rows"]:
            self.assertIn(row["station_id"], station_ids)
            self.assertTrue(row["station_id"].startswith(f"{row['state']}:"))

    def test_f02_t1_brand_raw_preserved_and_brand_normalized_populated(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")
        payload = h.clone_json(cases["nsw_all_fuels"])
        payload["stations"].append(
            {
                "stationid": "1098",
                "brandid": "7EL",
                "brand": "7 eleven",
                "code": "1098",
                "name": "7-Eleven Newcastle",
                "address": "60 Hunter St, Newcastle NSW 2300",
                "location": {"latitude": -32.9285, "longitude": 151.7819},
                "state": "NSW",
            }
        )
        payload["prices"].append(
            {"stationcode": 1098, "fueltype": "U91", "price": 192.9, "lastupdated": "15/12/2026 14:30:00"}
        )

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", payload)
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW",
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
        self.assertEqual(by_id["NSW:1001"]["brand_raw"], "Ampol")
        self.assertEqual(by_id["NSW:1001"]["brand_normalized"], "Ampol")
        self.assertEqual(by_id["NSW:1098"]["brand_raw"], "7 eleven")
        self.assertEqual(by_id["NSW:1098"]["brand_normalized"], "7-Eleven")
        self.assertIn(by_id["NSW:1099"]["brand_raw"], ("", "Independent"))
        self.assertEqual(by_id["NSW:1099"]["brand_normalized"], "Independent")

    def test_f02_t1_all_seven_capital_cities_matched_in_rollups(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)

        idx_path = work / "rollups" / "index.json"
        self.assertTrue(validators.validate_rollup_json(idx_path).ok)
        idx = json.loads(idx_path.read_text(encoding="utf-8"))
        self.assertEqual(len(idx["cities"]), 7)
        for c in idx["cities"]:
            self.assertGreaterEqual(c["days_count"], 1, c)
            city_data = json.loads((work / "rollups" / c["file"]).read_text(encoding="utf-8"))
            self.assertTrue(any(d["station_count"] >= 1 for d in city_data["days"]))

    def test_f02_t1_regional_centers_excluded_from_capital_rollups(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")
        base_nsw_tas = h.load_base_json("nsw_tas_prices.json")
        nsw_tas_payload = h.clone_json(cases["nsw_all_fuels"])
        nsw_tas_payload["stations"].extend(
            [s for s in base_nsw_tas["stations"] if s["state"] == "TAS"]
        )
        tas_codes = {int(s["code"]) for s in base_nsw_tas["stations"] if s["state"] == "TAS"}
        nsw_tas_payload["prices"].extend(
            [p for p in base_nsw_tas["prices"] if int(p["stationcode"]) in tas_codes]
        )

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", nsw_tas_payload)
            env.vic.set_payload("prices", cases["vic_melbourne_plus_ballarat"])
            env.sa.set_payload("data", cases["sa_adelaide_plus_mt_gambier"])
            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)

        expected_u91_counts = {
            "sydney": 1,      # excludes Newcastle 2300
            "melbourne": 1,   # excludes Ballarat 3350
            "brisbane": 2,    # excludes Townsville 4810
            "perth": 2,       # excludes Bunbury
            "adelaide": 1,    # excludes Mount Gambier 5290
            "hobart": 1,      # excludes Launceston 7250
            "darwin": 12,     # excludes Katherine 0850 & Alice Springs 0870
        }
        for slug, expected_cnt in expected_u91_counts.items():
            city_data = json.loads(
                (work / "rollups" / "cities" / f"{slug}.json").read_text(encoding="utf-8")
            )
            u91_days = [d for d in city_data["days"] if d["fuel_type"] == "U91"]
            self.assertEqual(len(u91_days), 1, f"{slug}: {u91_days}")
            self.assertEqual(
                u91_days[0]["station_count"],
                expected_cnt,
                f"{slug} included regional stations: {u91_days[0]}",
            )
