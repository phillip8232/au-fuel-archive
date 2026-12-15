"""Tier 2 Boundary & Negative E2E Tests for Feature 7: WA FuelWatch RSS/XML Adapter."""

from __future__ import annotations

import json
import urllib.request

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF07WaTier2(E2ETestCase):
    def test_f07_t2_wa_http_403_waf_rejection_isolated(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.wa.inject_fault("*", status=403)
            res = collector_driver.run_collect(
                self.ctx,
                states="WA,VIC",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["WA"]["status"], "error")
        self.assertEqual(st["adapters"]["VIC"]["status"], "ok")

    def test_f07_t2_wa_malformed_xml_isolated(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            env.wa.inject_fault("*", status=200, malformed="invalid_xml")
            res = collector_driver.run_collect(
                self.ctx,
                states="WA,SA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["WA"]["status"], "error")
        self.assertEqual(st["adapters"]["SA"]["status"], "ok")

    def test_f07_t2_wa_empty_item_list_for_all_products_exits_cleanly(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"
        empty_xml = h.load_t12_text("f07_wa_products/wa_empty.xml")

        with MockFuelEnvironment() as env:
            for prod in ("1", "2", "4", "5", "6", "10", "11"):
                env.wa.set_rss_payload(prod, "today", empty_xml)
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["adapters"]["WA"]["status"], "ok")
        self.assertEqual(st["adapters"]["WA"]["station_count"], 0)
        self.assertEqual(st["adapters"]["WA"]["price_count"], 0)

    def test_f07_t2_wa_day_tomorrow_fixture_and_unknown_product_empty(self) -> None:
        tomorrow_xml = h.load_t12_text("f07_wa_products/wa_tomorrow_p1.xml")
        with MockFuelEnvironment() as env:
            env.wa.set_rss_payload("1", "tomorrow", tomorrow_xml)
            with urllib.request.urlopen(
                f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=1&Day=tomorrow"
            ) as resp_tmrw:
                body_tmrw = resp_tmrw.read().decode("utf-8")
                self.assertIn("2026-12-16", body_tmrw)
                self.assertIn("215.9", body_tmrw)

            with urllib.request.urlopen(
                f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=99&Day=today"
            ) as resp_unk:
                body_unk = resp_unk.read().decode("utf-8")
                self.assertIn("<rss", body_unk)
                self.assertNotIn("<item>", body_unk)

            if not self.ctx.self_test:
                work = self.make_workdir()
                ev = env.env_vars()
                ev["WA_DAY"] = "tomorrow"
                res = collector_driver.run_collect(
                    self.ctx,
                    states="WA",
                    with_tgp=False,
                    data_dir=work / "data",
                    rollups_dir=work / "rollups",
                    status_file=work / "status.json",
                    env_overrides=ev,
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                ls_rows = parquet_helper.inspect_parquet(
                    work / "data" / "latest_state.parquet", dump_rows=True, self_test=False
                )["rows"]
                self.assertTrue(
                    any(r["source_updated_at_utc"] == "2026-12-15T22:00:00.000000Z" for r in ls_rows)
                )

    def test_f07_t2_wa_case_whitespace_change_in_feed_stability(self) -> None:
        work = self.make_workdir()
        ws_xml = h.load_t12_text("f07_wa_products/wa_whitespace_p1.xml")
        empty_xml = h.load_t12_text("f07_wa_products/wa_empty.xml")

        with MockFuelEnvironment() as env:
            for prod in ("2", "4", "5", "6", "10", "11"):
                env.wa.set_rss_payload(prod, "today", empty_xml)
            r1 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "d1",
                rollups_dir=work / "r1",
                status_file=work / "s1.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            caltex_id_1 = next(
                r["station_id"]
                for r in parquet_helper.inspect_parquet(
                    work / "d1" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
                )["rows"]
                if "St Georges" in r["name"]
            )

            env.wa.set_rss_payload("1", "today", ws_xml)
            r2 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "d2",
                rollups_dir=work / "r2",
                status_file=work / "s2.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)
            caltex_id_2 = parquet_helper.inspect_parquet(
                work / "d2" / "stations.parquet", dump_rows=True, self_test=self.ctx.self_test
            )["rows"][0]["station_id"]
            self.assertEqual(caltex_id_1, caltex_id_2)

    def test_f07_t2_wa_missing_coords_in_rss_item_handled_safely(self) -> None:
        work = self.make_workdir()
        no_coords_xml = h.load_t12_text("f07_wa_products/wa_missing_coords_p1.xml")
        empty_xml = h.load_t12_text("f07_wa_products/wa_empty.xml")

        with MockFuelEnvironment() as env:
            env.wa.set_rss_payload("1", "today", no_coords_xml)
            for prod in ("2", "4", "5", "6", "10", "11"):
                env.wa.set_rss_payload(prod, "today", empty_xml)
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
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
        self.assertEqual(len(st_rows), 1)
        self.assertIsNone(st_rows[0]["lat"])
        self.assertIsNone(st_rows[0]["lng"])
