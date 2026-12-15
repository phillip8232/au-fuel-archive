"""Tier 1 Happy-Path E2E Tests for Feature 11: Capital-City Daily Rollups & status.json."""

from __future__ import annotations

import json

from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF11RollupsTier1(E2ETestCase):
    def test_f11_t1_generates_index_daily_and_all_7_city_files(self) -> None:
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
        for p in (
            work / "rollups" / "index.json",
            work / "rollups" / "daily.json",
            *(
                work / "rollups" / "cities" / f"{slug}.json"
                for slug in ("sydney", "melbourne", "brisbane", "perth", "adelaide", "hobart", "darwin")
            ),
        ):
            vr = validators.validate_rollup_json(p)
            self.assertTrue(vr.ok, f"{p.name}: {vr.errors}")

    def test_f11_t1_exact_median_min_max_and_station_count(self) -> None:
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
        brisbane = json.loads((work / "rollups" / "cities" / "brisbane.json").read_text(encoding="utf-8"))
        u91 = [d for d in brisbane["days"] if d["fuel_type"] == "U91"][0]
        # 61001 (199.9) and 61002 (195.9); Townsville 61003 excluded
        self.assertEqual(u91["station_count"], 2)
        self.assertAlmostEqual(u91["min_cpl"], 195.9, places=2)
        self.assertAlmostEqual(u91["median_cpl"], 197.9, places=2)
        self.assertAlmostEqual(u91["max_cpl"], 199.9, places=2)

    def test_f11_t1_tgp_overlay_and_margin_calculation(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        tgp_rows = parquet_helper.inspect_parquet(
            work / "data" / "tgp_daily.parquet", dump_rows=True, self_test=self.ctx.self_test
        )["rows"]
        syd_tgp = {
            (r["date"], r["fuel_type"]): r["tgp_cpl"]
            for r in tgp_rows
            if r["terminal_city"] == "Sydney"
        }
        latest_tgp_date = max(d for d, _ in syd_tgp)
        u91_tgp = syd_tgp[(latest_tgp_date, "U91")]
        dl_tgp = syd_tgp[(latest_tgp_date, "DL")]

        sydney = json.loads((work / "rollups" / "cities" / "sydney.json").read_text(encoding="utf-8"))
        by_fuel = {d["fuel_type"]: d for d in sydney["days"]}
        self.assertAlmostEqual(by_fuel["U91"]["tgp_cpl"], u91_tgp, places=2)
        self.assertAlmostEqual(
            by_fuel["U91"]["margin_median_cpl"],
            by_fuel["U91"]["median_cpl"] - u91_tgp,
            places=2,
        )
        self.assertAlmostEqual(by_fuel["DL"]["tgp_cpl"], dl_tgp, places=2)
        self.assertAlmostEqual(
            by_fuel["DL"]["margin_median_cpl"],
            by_fuel["DL"]["median_cpl"] - dl_tgp,
            places=2,
        )
        # Dual-mode invariant for E10: either null or U91-proxy
        e10 = by_fuel["E10"]
        self.assertTrue(
            (e10["tgp_cpl"] is None and e10["margin_median_cpl"] is None)
            or (
                abs(e10["tgp_cpl"] - u91_tgp) < 0.05
                and abs(e10["margin_median_cpl"] - (e10["median_cpl"] - e10["tgp_cpl"])) <= 0.05
            )
        )

    def test_f11_t1_status_json_schema_and_all_ok_counts(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        vs = validators.validate_status_json(status_file)
        self.assertTrue(vs.ok, vs.errors)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "ok")
        for st_code in ("NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"):
            ad = st["adapters"][st_code]
            self.assertEqual(ad["status"], "ok")
            self.assertGreater(ad["station_count"], 0)
            self.assertGreater(ad["price_count"], 0)
            self.assertEqual(ad["changed_events"], ad["price_count"])

    def test_f11_t1_dataset_url_reflects_hf_repo(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            ev["HF_DATASET_REPO"] = "org/custom-fuel-repo"
            ev["HF_REPO"] = "org/custom-fuel-repo"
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
        idx = json.loads((work / "rollups" / "index.json").read_text(encoding="utf-8"))
        self.assertEqual(idx["dataset_url"], "https://huggingface.co/datasets/org/custom-fuel-repo")
