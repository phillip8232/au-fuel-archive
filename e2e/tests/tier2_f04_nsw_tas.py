"""Tier 2 Boundary & Negative E2E Tests for Feature 4: NSW + TAS FuelCheck V2 Adapter."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF04NswTasTier2(E2ETestCase):
    def test_f04_t2_act_in_nsw_leakage_vs_queanbeyan_nsw_2620(self) -> None:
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

        st_rows = parquet_helper.inspect_parquet(
            work / "data" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        by_id = {r["station_id"]: r for r in st_rows}
        self.assertEqual(by_id["NSW:1003"]["suburb"], "Braddon")
        self.assertEqual(by_id["NSW:1003"]["postcode"], "2612")
        self.assertEqual(by_id["NSW:1004"]["suburb"], "Fyshwick")
        self.assertEqual(by_id["NSW:1004"]["postcode"], "2609")
        self.assertEqual(by_id["NSW:1005"]["suburb"], "Queanbeyan")
        self.assertEqual(by_id["NSW:1005"]["postcode"], "2620")

        sydney = json.loads((work / "rollups" / "cities" / "sydney.json").read_text(encoding="utf-8"))
        u91 = [d for d in sydney["days"] if d["fuel_type"] == "U91"][0]
        # Only Sydney 1001; ACT 1003/1004 and Queanbeyan 1005 excluded from Sydney rollup
        self.assertEqual(u91["station_count"], 1)

    def test_f04_t2_nsw_oauth_401_invalid_credentials_isolated(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            bad_env = env.env_vars()
            bad_env["NSW_API_SECRET"] = "wrong-secret"
            bad_env["NSW_FUEL_API_SECRET"] = "wrong-secret"
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,VIC",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=bad_env,
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["NSW"]["status"], "error")
        self.assertEqual(st["adapters"]["VIC"]["status"], "ok")

    def test_f04_t2_nsw_prices_401_expired_token_handled(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.nsw.inject_fault("/FuelPriceCheck/*", status=401)
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,TAS,VIC",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["NSW"]["status"], "error")
        self.assertEqual(st["adapters"]["TAS"]["status"], "error")
        self.assertEqual(st["adapters"]["VIC"]["status"], "ok")

    def test_f04_t2_nsw_orphan_price_stationcode_skipped_safely(self) -> None:
        work = self.make_workdir()
        payload = h.load_base_json("nsw_tas_prices.json")
        payload["prices"].append(
            {"stationcode": 99999, "fueltype": "U91", "price": 199.9, "lastupdated": "15/12/2026 14:30:00"}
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
        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        self.assertNotIn("NSW:99999", {r["station_id"] for r in ls_rows})

    def test_f04_t2_nsw_malformed_json_payload_isolated(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.nsw.inject_fault("/FuelPriceCheck/*", status=200, malformed="invalid_json")
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW,SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["NSW"]["status"], "error")
        self.assertEqual(st["adapters"]["SA"]["status"], "ok")

    def test_f04_t2_nsw_lovs_if_modified_since_304_mock_contract(self) -> None:
        with MockFuelEnvironment(require_auth=False) as env:
            env.nsw.set_not_modified_since(True)
            req = urllib.request.Request(
                f"{env.nsw.url}/FuelCheckRefData/v2/fuel/lovs",
                headers={"If-Modified-Since": "Tue, 15 Dec 2026 03:00:00 GMT"},
            )
            with self.assertRaises(urllib.error.HTTPError) as exc:
                urllib.request.urlopen(req)
            self.assertEqual(exc.exception.code, 304)
