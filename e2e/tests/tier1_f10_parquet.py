"""Tier 1 Happy-Path E2E Tests for Feature 10: Arrow/Parquet Zstd I/O & Delta Pipeline."""

from __future__ import annotations

import json
import time

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF10ParquetTier1(E2ETestCase):
    def test_f10_t1_all_four_canonical_schemas_and_zstd(self) -> None:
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
        tables = h.assert_all_canonical_parquets(
            work / "data", require_tgp=True, self_test=self.ctx.self_test
        )
        self.assertGreater(tables["stations"]["num_rows"], 0)
        self.assertGreater(tables["latest_state"]["num_rows"], 0)
        self.assertEqual(tables["tgp_daily"]["num_rows"], 70)

    def test_f10_t1_hive_partitioning_layout_all_7_states(self) -> None:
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
        pe_files = h.find_price_events_files(work / "data")
        self.assertEqual(len(pe_files), 7)
        found_states = set()
        for pf in pe_files:
            self.assertRegex(pf.as_posix(), r"price_events/year=\d{4}/month=\d{2}/state=[A-Z]{2,3}\.parquet$")
            st_code = pf.stem.split("=")[1]
            found_states.add(st_code)
            rows = parquet_helper.inspect_parquet(pf, dump_rows=True, self_test=self.ctx.self_test)["rows"]
            self.assertGreater(len(rows), 0)
            self.assertTrue(all(r["state"] == st_code for r in rows))
        self.assertEqual(found_states, {"NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"})

    def test_f10_t1_initial_collect_populates_events_and_latest_state(self) -> None:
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
        ls_info = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )
        pe_rows = h.read_all_price_events(work / "data", self_test=self.ctx.self_test)
        self.assertEqual(len(pe_rows), ls_info["num_rows"])

        st_rows = parquet_helper.inspect_parquet(
            work / "data" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        for r in st_rows:
            self.assertLessEqual(r["first_seen_utc"], r["last_seen_utc"])

    def test_f10_t1_changed_price_appends_to_price_events(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            r1 = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            pe_before = len(h.read_all_price_events(work / "data", state="NSW", self_test=self.ctx.self_test))

            # Mutate NSW 1001 U91 price by +5.0 cpl
            nsw_payload = h.load_base_json("nsw_tas_prices.json")
            for pr in nsw_payload["prices"]:
                if pr["stationcode"] == 1001 and pr["fueltype"] == "U91":
                    pr["price"] = 200.9
                    break
            env.nsw.set_payload("prices", nsw_payload)

            r2 = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)

        pe_after = len(h.read_all_price_events(work / "data", state="NSW", self_test=self.ctx.self_test))
        self.assertEqual(pe_after, pe_before + 1)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["adapters"]["NSW"]["changed_events"], 1)

        ls_rows = parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        u91_1001 = [r for r in ls_rows if r["station_id"] == "NSW:1001" and r["fuel_type"] == "U91"][0]
        self.assertAlmostEqual(u91_1001["price_cpl"], 200.9, places=2)

    def test_f10_t1_stations_upsert_preserves_first_seen_utc(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            r1 = collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            st1 = {
                r["station_id"]: r
                for r in parquet_helper.inspect_parquet(
                    work / "data" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
                )["rows"]
            }

            time.sleep(0.05)
            r2 = collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)
            st2 = {
                r["station_id"]: r
                for r in parquet_helper.inspect_parquet(
                    work / "data" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
                )["rows"]
            }

        for sid, row1 in st1.items():
            row2 = st2[sid]
            self.assertEqual(row2["first_seen_utc"], row1["first_seen_utc"])
            self.assertGreater(row2["last_seen_utc"], row1["last_seen_utc"])
