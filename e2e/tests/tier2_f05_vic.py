"""Tier 2 Boundary & Negative E2E Tests for Feature 5: VIC Service Victoria Servo Saver Adapter."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF05VicTier2(E2ETestCase):
    def test_f05_t2_vic_is_available_false_filtered_out(self) -> None:
        work = self.make_workdir()
        payload = h.load_t12_json("f05_vic_edge_cases.json")

        with MockFuelEnvironment() as env:
            env.vic.set_payload("prices", payload)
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
        st1_fuels = {r["fuel_type"] for r in ls_rows if r["station_id"] == "VIC:vic-edge-01"}
        self.assertNotIn("E10", st1_fuels)
        self.assertNotIn("P98", st1_fuels)
        self.assertIn("U91", st1_fuels)

    def test_f05_t2_vic_price_null_even_if_available_true_filtered_out(self) -> None:
        work = self.make_workdir()
        payload = h.load_t12_json("f05_vic_edge_cases.json")

        with MockFuelEnvironment() as env:
            env.vic.set_payload("prices", payload)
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
        st1_fuels = {r["fuel_type"] for r in ls_rows if r["station_id"] == "VIC:vic-edge-01"}
        self.assertNotIn("P95", st1_fuels)

    def test_f05_t2_vic_price_zero_or_negative_filtered_out(self) -> None:
        work = self.make_workdir()
        payload = h.load_t12_json("f05_vic_edge_cases.json")

        with MockFuelEnvironment() as env:
            env.vic.set_payload("prices", payload)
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
        for r in ls_rows:
            self.assertGreater(r["price_cpl"], 0.0, f"Non-positive VIC price emitted: {r}")

    def test_f05_t2_vic_429_rate_limit_isolated_with_short_backoff(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.vic.enable_rate_limit(max_reqs=1, window_s=60.0)
            ev = env.env_vars()
            ev["AU_FUEL_RATE_LIMIT_BACKOFF_SECS"] = "1"
            ev["AU_FUEL_ADAPTER_TIMEOUT_SECS"] = "5"
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC,WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=ev,
                timeout_s=25.0,
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["VIC"]["status"], "error")
        self.assertEqual(st["adapters"]["WA"]["status"], "ok")

    def test_f05_t2_vic_403_invalid_consumer_id_and_400_missing_txid(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            bad_env = env.env_vars()
            bad_env["VIC_CONSUMER_ID"] = "invalid-consumer-id"
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC,SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=bad_env,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            st = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st["overall_status"], "degraded")
            self.assertEqual(st["adapters"]["VIC"]["status"], "error")
            self.assertEqual(st["adapters"]["SA"]["status"], "ok")

            # Verify mock server enforces x-transactionid 400 contract
            req = urllib.request.Request(
                f"{env.vic.url}/open-data/v1/fuel/prices",
                headers={
                    "User-Agent": "au-fuel-test/1.0",
                    "x-consumer-id": env.secrets["VIC_CONSUMER_ID"],
                },
            )
            with self.assertRaises(urllib.error.HTTPError) as exc:
                urllib.request.urlopen(req)
            self.assertEqual(exc.exception.code, 400)
            self.assertIn("ERROR_TRANSACTION_ID_MISSING", exc.exception.read().decode("utf-8"))

    def test_f05_t2_vic_unparseable_address_yields_null_suburb_postcode(self) -> None:
        work = self.make_workdir()
        payload = h.load_t12_json("f05_vic_edge_cases.json")

        with MockFuelEnvironment() as env:
            env.vic.set_payload("prices", payload)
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
        self.assertIsNone(by_id["VIC:vic-edge-02"]["suburb"])
        self.assertIsNone(by_id["VIC:vic-edge-02"]["postcode"])
