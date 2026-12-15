"""Tier 2 Boundary & Negative E2E Tests for Feature 2: Canonical Data Model & Normalization."""

from __future__ import annotations

import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF02ModelNormTier2(E2ETestCase):
    def test_f02_t2_unknown_and_non_canonical_fuel_types_dropped(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", cases["nsw_unknown_and_whitespace_fuels"])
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

        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        fuels = {r["fuel_type"] for r in ls_rows}
        self.assertEqual(fuels, {"U91", "DL", "PDL", "ADBLUE"})

    def test_f02_t2_zero_coordinates_excluded_from_capital_classification(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", cases["nsw_coord_edges"])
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
        self.assertIsNone(by_id["NSW:1010"]["lat"], f"Expected zero lat nulled: {by_id['NSW:1010']}")
        self.assertIsNone(by_id["NSW:1010"]["lng"], f"Expected zero lng nulled: {by_id['NSW:1010']}")

        sydney = json.loads((work / "rollups" / "cities" / "sydney.json").read_text(encoding="utf-8"))
        u91 = [d for d in sydney["days"] if d["fuel_type"] == "U91"][0]
        # Only Sydney 1001 (195.9) and Parramatta 1002 (191.5); zero-coord Orange (210.0) excluded
        self.assertEqual(u91["station_count"], 2)
        self.assertLess(u91["max_cpl"], 200.0)

    def test_f02_t2_out_of_australia_bounds_coordinates_handled_safely(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", cases["nsw_coord_edges"])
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
        self.assertEqual(len(st_rows), 7)
        by_id = {r["station_id"]: r for r in st_rows}
        for bad_sid in ("NSW:1010", "NSW:1011", "NSW:1012", "NSW:1013"):
            self.assertIsNone(by_id[bad_sid]["lat"], f"Expected null lat for {bad_sid}: {by_id[bad_sid]}")
            self.assertIsNone(by_id[bad_sid]["lng"], f"Expected null lng for {bad_sid}: {by_id[bad_sid]}")
        for ok_sid in ("NSW:1001", "NSW:1002", "NSW:1014"):
            self.assertIsNotNone(by_id[ok_sid]["lat"], f"Expected valid lat for {ok_sid}")
            self.assertIsNotNone(by_id[ok_sid]["lng"], f"Expected valid lng for {ok_sid}")

        sydney = json.loads((work / "rollups" / "cities" / "sydney.json").read_text(encoding="utf-8"))
        u91 = [d for d in sydney["days"] if d["fuel_type"] == "U91"][0]
        # London (51.5,-0.1 without postcode), northern hem (33.87,151.21), null coords Dubbo all excluded
        self.assertEqual(u91["station_count"], 2)

    def test_f02_t2_whitespace_and_mixed_case_fuel_aliases(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", cases["nsw_unknown_and_whitespace_fuels"])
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

        pe_rows = h.read_all_price_events(work / "data", state="NSW", self_test=self.ctx.self_test)
        by_fuel = {r["fuel_type"]: r["price_cpl"] for r in pe_rows}
        self.assertEqual(by_fuel, {"DL": 199.9, "PDL": 205.9, "U91": 195.9, "ADBLUE": 164.9})

    def test_f02_t2_capital_city_boundary_postcode_and_geo_edge(self) -> None:
        work = self.make_workdir()
        cases = h.load_t12_json("f02_normalization_cases.json")

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", cases["nsw_coord_edges"])
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,NT,WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)

        sydney = json.loads((work / "rollups" / "cities" / "sydney.json").read_text(encoding="utf-8"))
        # Parramatta 2150 included, Nowra 2541 excluded -> count == 2
        self.assertEqual([d for d in sydney["days"] if d["fuel_type"] == "U91"][0]["station_count"], 2)

        darwin = json.loads((work / "rollups" / "cities" / "darwin.json").read_text(encoding="utf-8"))
        # Palmerston 0830..Humpty Doo 0836 included (12), Katherine 0850 & Alice Springs 0870 excluded
        self.assertEqual([d for d in darwin["days"] if d["fuel_type"] == "U91"][0]["station_count"], 12)

        perth = json.loads((work / "rollups" / "cities" / "perth.json").read_text(encoding="utf-8"))
        # Perth & Subiaco included (2), Bunbury excluded
        self.assertEqual([d for d in perth["days"] if d["fuel_type"] == "U91"][0]["station_count"], 2)

    def test_f02_t2_station_id_deduplication_and_no_double_prefix(self) -> None:
        work = self.make_workdir()
        payload = h.load_base_json("nsw_tas_prices.json")
        # Duplicate station 1001 entry in upstream payload
        payload["stations"].append(dict(payload["stations"][0]))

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
        sids = [r["station_id"] for r in st_rows]
        self.assertEqual(len(sids), len(set(sids)), f"Duplicate station_ids: {sids}")
        for sid in sids:
            self.assertNotIn("NSW:NSW:", sid)
