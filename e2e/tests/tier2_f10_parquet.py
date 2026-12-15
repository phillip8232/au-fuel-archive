"""Tier 2 Boundary & Negative E2E Tests for Feature 10: Arrow/Parquet Zstd I/O & Delta Pipeline."""

from __future__ import annotations

import json
import time

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF10ParquetTier2(E2ETestCase):
    def test_f10_t2_unchanged_price_within_0_001_not_appended(self) -> None:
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
            ls1 = {
                (r["station_id"], r["fuel_type"]): r
                for r in parquet_helper.inspect_parquet(
                    work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
                )["rows"]
            }

            time.sleep(0.05)
            nsw_payload = h.load_base_json("nsw_tas_prices.json")
            for pr in nsw_payload["prices"]:
                if pr["stationcode"] == 1001 and pr["fueltype"] == "U91":
                    pr["price"] = 195.9005  # delta == 0.0005 <= 0.001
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
        self.assertEqual(pe_after, pe_before)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["adapters"]["NSW"]["changed_events"], 0)
        ls2 = {
            (r["station_id"], r["fuel_type"]): r
            for r in parquet_helper.inspect_parquet(
                work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
            )["rows"]
        }
        self.assertGreater(
            ls2[("NSW:1001", "U91")]["last_seen_utc"],
            ls1[("NSW:1001", "U91")]["last_seen_utc"],
        )

    def test_f10_t2_boundary_price_diff_above_0_001_appended(self) -> None:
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

            nsw_payload = h.load_base_json("nsw_tas_prices.json")
            for pr in nsw_payload["prices"]:
                if pr["stationcode"] == 1001 and pr["fueltype"] == "U91":
                    pr["price"] = 195.902  # delta == 0.002 > 0.001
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

    def test_f10_t2_partial_failure_preserves_latest_state_and_skipped_states(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            r1 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            before_counts = {}
            for r in parquet_helper.inspect_parquet(
                work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
            )["rows"]:
                before_counts[r["state"]] = before_counts.get(r["state"], 0) + 1

            env.qld.inject_fault("*", status=503)
            r2 = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)

        after_counts = {}
        for r in parquet_helper.inspect_parquet(
            work / "data" / "latest_state.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]:
            after_counts[r["state"]] = after_counts.get(r["state"], 0) + 1

        self.assertEqual(after_counts["QLD"], before_counts["QLD"])
        self.assertEqual(after_counts["WA"], before_counts["WA"])
        self.assertEqual(after_counts["VIC"], before_counts["VIC"])

    def test_f10_t2_nullable_fields_and_schema_types_exact(self) -> None:
        work = self.make_workdir()
        vic_edge = h.load_t12_json("f05_vic_edge_cases.json")
        no_coords_xml = h.load_t12_text("f07_wa_products/wa_missing_coords_p1.xml")
        empty_xml = h.load_t12_text("f07_wa_products/wa_empty.xml")

        with MockFuelEnvironment() as env:
            env.vic.set_payload("prices", vic_edge)
            env.wa.set_rss_payload("1", "today", no_coords_xml)
            for prod in ("2", "4", "5", "6", "10", "11"):
                env.wa.set_rss_payload(prod, "today", empty_xml)
            res = collector_driver.run_collect(
                self.ctx,
                states="VIC,WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        tables = h.assert_all_canonical_parquets(work / "data", self_test=self.ctx.self_test)
        st_map = {r["station_id"]: r for r in tables["stations"]["rows"]}
        self.assertIsNone(st_map["VIC:vic-edge-02"]["suburb"])
        self.assertIsNone(st_map["VIC:vic-edge-02"]["postcode"])
        wa_row = next(r for r in tables["stations"]["rows"] if r["state"] == "WA")
        self.assertIsNone(wa_row["postcode"])
        self.assertIsNone(wa_row["lat"])
        self.assertIsNone(wa_row["lng"])

    def test_f10_t2_zstd_verified_on_every_column_chunk_after_append(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            for step in range(3):
                nsw_payload = h.load_base_json("nsw_tas_prices.json")
                for pr in nsw_payload["prices"]:
                    if pr["stationcode"] == 1001 and pr["fueltype"] == "U91":
                        pr["price"] = 195.9 + step * 1.5
                env.nsw.set_payload("prices", nsw_payload)
                r = collector_driver.run_collect(
                    self.ctx,
                    states="NSW",
                    with_tgp=True,
                    data_dir=work / "data",
                    rollups_dir=work / "rollups",
                    status_file=work / "status.json",
                    env_overrides=env.env_vars(),
                )
                self.assertEqual(r.returncode, 0, r.stderr)

        tables = h.assert_all_canonical_parquets(
            work / "data", require_tgp=True, self_test=self.ctx.self_test
        )
        for name, info in tables.items():
            if info["num_rows"] > 0:
                self.assertEqual(info["compression"], "ZSTD", name)
                for col_name, codec in info["column_compressions"].items():
                    self.assertEqual(codec, "ZSTD", f"{name}.{col_name}={codec}")
