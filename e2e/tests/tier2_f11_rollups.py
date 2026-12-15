"""Tier 2 Boundary & Negative E2E Tests for Feature 11: Capital-City Daily Rollups & status.json."""

from __future__ import annotations

import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF11RollupsTier2(E2ETestCase):
    def test_f11_t2_missing_tgp_yields_null_tgp_and_null_margin(self) -> None:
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
        for slug in ("sydney", "melbourne", "brisbane", "perth", "adelaide", "hobart", "darwin"):
            cpath = work / "rollups" / "cities" / f"{slug}.json"
            self.assertTrue(validators.validate_rollup_json(cpath).ok)
            cdata = json.loads(cpath.read_text(encoding="utf-8"))
            self.assertGreater(len(cdata["days"]), 0)
            for day in cdata["days"]:
                self.assertIsNone(day["tgp_cpl"])
                self.assertIsNone(day["margin_median_cpl"])

    def test_f11_t2_single_station_city_median_equals_min_equals_max(self) -> None:
        work = self.make_workdir()
        sa_data = h.load_base_json("sa_data.json")
        sa_data["S"] = sa_data["S"][:1]
        sa_data["SitePrices"] = [sp for sp in sa_data["SitePrices"] if sp["SiteId"] == 71001]

        with MockFuelEnvironment() as env:
            env.sa.set_payload("data", sa_data)
            res = collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        adelaide = json.loads((work / "rollups" / "cities" / "adelaide.json").read_text(encoding="utf-8"))
        for day in adelaide["days"]:
            self.assertEqual(day["station_count"], 1)
            self.assertEqual(day["min_cpl"], day["median_cpl"])
            self.assertEqual(day["median_cpl"], day["max_cpl"])

    def test_f11_t2_regional_stations_excluded_from_capital_station_count(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="QLD,WA,NT,TAS",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        for slug, expected in (("brisbane", 2), ("perth", 2), ("darwin", 12), ("hobart", 1)):
            cdata = json.loads((work / "rollups" / "cities" / f"{slug}.json").read_text(encoding="utf-8"))
            u91 = [d for d in cdata["days"] if d["fuel_type"] == "U91"][0]
            self.assertEqual(u91["station_count"], expected, slug)

    def test_f11_t2_empty_city_data_produces_valid_empty_days_array(self) -> None:
        work = self.make_workdir()
        nt_data = h.load_base_json("nt_data.json")
        # Keep ONLY Alice Springs (0870), zero Darwin stations
        nt_data["Outlets"] = [o for o in nt_data["Outlets"] if o["FuelOutletIdentifier"] == "nt-14"]
        nt_data["OutletPrices"] = {"nt-14": nt_data["OutletPrices"]["nt-14"]}

        with MockFuelEnvironment() as env:
            env.nt.set_payload("data", nt_data)
            res = collector_driver.run_collect(
                self.ctx,
                states="NT",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        idx_path = work / "rollups" / "index.json"
        darwin_path = work / "rollups" / "cities" / "darwin.json"
        self.assertTrue(validators.validate_rollup_json(idx_path).ok)
        self.assertTrue(validators.validate_rollup_json(darwin_path).ok)

        darwin = json.loads(darwin_path.read_text(encoding="utf-8"))
        self.assertEqual(darwin["days"], [])
        idx = json.loads(idx_path.read_text(encoding="utf-8"))
        darwin_meta = [c for c in idx["cities"] if c["slug"] == "darwin"][0]
        self.assertEqual(darwin_meta["days_count"], 0)
        self.assertIsNone(darwin_meta["latest_date"])

    def test_f11_t2_status_transitions_ok_degraded_skipped_error_recovery(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            # 1. ALL ok
            r1 = collector_driver.run_collect(
                self.ctx, states="ALL", with_tgp=True,
                data_dir=work / "data", rollups_dir=work / "rollups",
                status_file=status_file, env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            self.assertTrue(validators.validate_status_json(status_file).ok)
            self.assertEqual(json.loads(status_file.read_text(encoding="utf-8"))["overall_status"], "ok")

            # 2. LIVE with QLD 503 -> degraded, consecutive_failures=1
            env.qld.inject_fault("*", status=503)
            r2 = collector_driver.run_collect(
                self.ctx, states="LIVE", with_tgp=False,
                data_dir=work / "data", rollups_dir=work / "rollups",
                status_file=status_file, env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)
            self.assertTrue(validators.validate_status_json(status_file).ok)
            st2 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st2["overall_status"], "degraded")
            self.assertEqual(st2["adapters"]["QLD"]["consecutive_failures"], 1)

            # 3. DAILY + TGP -> ok, QLD skipped with consecutive_failures=1
            r3 = collector_driver.run_collect(
                self.ctx, states="DAILY", with_tgp=True,
                data_dir=work / "data", rollups_dir=work / "rollups",
                status_file=status_file, env_overrides=env.env_vars(),
            )
            self.assertEqual(r3.returncode, 0, r3.stderr)
            self.assertTrue(validators.validate_status_json(status_file).ok)
            st3 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st3["overall_status"], "ok")
            self.assertEqual(st3["adapters"]["QLD"]["status"], "skipped")
            self.assertEqual(st3["adapters"]["QLD"]["consecutive_failures"], 1)

            # 4. LIVE with all failing -> error, exit != 0
            env.nsw.inject_fault("*", status=503)
            env.sa.inject_fault("*", status=503)
            env.nt.inject_fault("*", status=503)
            r4 = collector_driver.run_collect(
                self.ctx, states="LIVE", with_tgp=False,
                data_dir=work / "data", rollups_dir=work / "rollups",
                status_file=status_file, env_overrides=env.env_vars(),
            )
            self.assertNotEqual(r4.returncode, 0)
            if status_file.is_file():
                self.assertTrue(validators.validate_status_json(status_file).ok)
                self.assertEqual(json.loads(status_file.read_text(encoding="utf-8"))["overall_status"], "error")

            # 5. Recovery -> ok, consecutive_failures=0
            for srv in (env.nsw, env.qld, env.sa, env.nt):
                srv.clear_faults()
            r5 = collector_driver.run_collect(
                self.ctx, states="LIVE", with_tgp=False,
                data_dir=work / "data", rollups_dir=work / "rollups",
                status_file=status_file, env_overrides=env.env_vars(),
            )
            self.assertEqual(r5.returncode, 0, r5.stderr)
            self.assertTrue(validators.validate_status_json(status_file).ok)
            st5 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st5["overall_status"], "ok")
            self.assertEqual(st5["adapters"]["QLD"]["consecutive_failures"], 0)
