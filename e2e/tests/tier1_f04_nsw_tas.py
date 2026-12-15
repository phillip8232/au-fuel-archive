"""Tier 1 Happy-Path E2E Tests for Feature 4: NSW + TAS FuelCheck V2 Adapter."""

from __future__ import annotations

import base64
import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF04NswTasTier1(E2ETestCase):
    def test_f04_t1_nsw_oauth_basic_auth_and_required_headers(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,TAS",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            oauth_reqs = [r for r in env.nsw.requests if r.path == "/oauth/client_credential/accesstoken"]
            self.assertGreaterEqual(len(oauth_reqs), 1)
            expected_basic = base64.b64encode(
                f"{env.secrets['NSW_API_KEY']}:{env.secrets['NSW_API_SECRET']}".encode("utf-8")
            ).decode("ascii")
            self.assertEqual(oauth_reqs[0].headers.get("authorization"), f"Basic {expected_basic}")

            price_reqs = [r for r in env.nsw.requests if r.path == "/FuelPriceCheck/v2/fuel/prices"]
            self.assertEqual(len(price_reqs), 1)
            hdrs = price_reqs[0].headers
            self.assertTrue(hdrs.get("authorization", "").startswith("Bearer "))
            self.assertEqual(hdrs.get("apikey"), env.secrets["NSW_API_KEY"])
            self.assertTrue(hdrs.get("transactionid"))
            self.assertTrue(hdrs.get("requesttimestamp"))

    def test_f04_t1_nsw_tas_combined_states_query_splits_partitions(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,TAS",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            price_reqs = [r for r in env.nsw.requests if r.path == "/FuelPriceCheck/v2/fuel/prices"]
            self.assertEqual(len(price_reqs), 1)
            states_q = price_reqs[0].query.get("states", [""])[0]
            self.assertIn("NSW", states_q)
            self.assertIn("TAS", states_q)

        nsw_pe = h.find_price_events_files(work / "data", state="NSW")
        tas_pe = h.find_price_events_files(work / "data", state="TAS")
        self.assertEqual(len(nsw_pe), 1)
        self.assertEqual(len(tas_pe), 1)
        self.assertTrue(all(r["state"] == "NSW" for r in h.read_all_price_events(work / "data", "NSW", self.ctx.self_test)))
        self.assertTrue(all(r["state"] == "TAS" for r in h.read_all_price_events(work / "data", "TAS", self.ctx.self_test)))

    def test_f04_t1_int_stationcode_joins_string_station_code(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,TAS",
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
        st_map = {r["station_id"]: r for r in st_rows}
        self.assertEqual(st_map["NSW:1001"]["name"], "Ampol Sydney CBD")
        self.assertEqual(st_map["TAS:2001"]["name"], "Caltex Hobart")

        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        ls_sids = {r["station_id"] for r in ls_rows}
        self.assertIn("NSW:1001", ls_sids)
        self.assertIn("TAS:2001", ls_sids)

    def test_f04_t1_nsw_aedt_and_aest_sydney_local_to_utc_conversion(self) -> None:
        work = self.make_workdir()
        payload = h.load_t12_json("f04_nsw_tas_act_dst.json")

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

        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        by_key = {(r["station_id"], r["fuel_type"]): r for r in ls_rows}
        # 15/12/2026 14:30:00 AEDT (UTC+11) -> 03:30:00 UTC
        self.assertEqual(
            by_key[("NSW:1001", "U91")]["source_updated_at_utc"],
            "2026-12-15T03:30:00.000000Z",
        )
        # 15/07/2026 14:30:00 AEST (UTC+10) -> 04:30:00 UTC
        self.assertEqual(
            by_key[("NSW:1001", "DL")]["source_updated_at_utc"],
            "2026-07-15T04:30:00.000000Z",
        )

    def test_f04_t1_nsw_only_excludes_tas_stations(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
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
        self.assertTrue(any(r["state"] == "NSW" for r in st_rows))
        self.assertFalse(any(r["state"] == "TAS" for r in st_rows))

    def test_f04_t1_tas_only_collects_hobart_into_hobart_rollup(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="TAS",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        hobart = json.loads((work / "rollups" / "cities" / "hobart.json").read_text(encoding="utf-8"))
        u91_days = [d for d in hobart["days"] if d["fuel_type"] == "U91"]
        self.assertEqual(len(u91_days), 1)
        # Only TAS:2001 Hobart (202.9), NOT TAS:2002 Launceston (204.5)
        self.assertEqual(u91_days[0]["station_count"], 1)
        self.assertAlmostEqual(u91_days[0]["median_cpl"], 202.9, places=2)
