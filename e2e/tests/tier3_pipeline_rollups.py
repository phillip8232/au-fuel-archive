"""Tier 3 pairwise tests: TGP x Rollups x Partial-Failure Status x HF Sync."""

from __future__ import annotations

import copy
import json
import shutil
from pathlib import Path

from e2e.lib import collector_driver, parquet_helper, validators, web_harness
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase

FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "tier3_4"
CITY_SLUGS = (
    "sydney",
    "melbourne",
    "brisbane",
    "perth",
    "adelaide",
    "hobart",
    "darwin",
)


class TestTier3PipelineRollups(E2ETestCase):
    """Pairwise cross-feature tests covering TGP, rollups, status, and HF sync."""

    def test_aip_tgp_7_capital_margins_x_e10_null_handling(self) -> None:
        tgp_html = (FIXTURES_DIR / "pairwise_tgp_7cap.html").read_text(encoding="utf-8")
        with MockFuelEnvironment() as env:
            env.tgp.set_payload("html", tgp_html)
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)

            tgp_info = parquet_helper.inspect_parquet(
                data_dir / "tgp_daily.parquet", dump_rows=True
            )
            parquet_helper.assert_parquet_schema(
                tgp_info, parquet_helper.TGP_DAILY_SCHEMA, require_zstd=True
            )
            self.assertEqual(tgp_info["num_rows"], 70)
            self.assertEqual(
                {r["terminal_city"] for r in tgp_info["rows"]},
                {"Sydney", "Melbourne", "Brisbane", "Perth", "Adelaide", "Hobart", "Darwin"},
            )
            self.assertEqual({r["fuel_type"] for r in tgp_info["rows"]}, {"U91", "DL"})
            self.assertEqual({r["source"] for r in tgp_info["rows"]}, {"AIP"})

            self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
            self.assertTrue(validators.validate_rollup_json(rollups_dir / "daily.json").ok)

            for slug in CITY_SLUGS:
                cpath = rollups_dir / "cities" / f"{slug}.json"
                vr = validators.validate_rollup_json(cpath)
                self.assertTrue(vr.ok, f"{slug}: {vr.errors}")
                cdata = json.loads(cpath.read_text(encoding="utf-8"))
                for day in cdata["days"]:
                    fuel = day["fuel_type"]
                    if fuel in ("U91", "DL"):
                        self.assertIsNotNone(day["tgp_cpl"])
                        self.assertIsNotNone(day["margin_median_cpl"])
                        self.assertAlmostEqual(
                            day["margin_median_cpl"],
                            day["median_cpl"] - day["tgp_cpl"],
                            delta=0.05,
                        )
                    elif fuel == "E10":
                        if not self.ctx.self_test:
                            self.assertIsNone(day["tgp_cpl"])
                            self.assertIsNone(day["margin_median_cpl"])
                        else:
                            if day["tgp_cpl"] is None:
                                self.assertIsNone(day["margin_median_cpl"])
                            else:
                                self.assertAlmostEqual(
                                    day["margin_median_cpl"],
                                    day["median_cpl"] - day["tgp_cpl"],
                                    delta=0.05,
                                )

    def test_parallel_runner_partial_failure_x_latest_state_x_status(self) -> None:
        with MockFuelEnvironment() as env:
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            # 1. Baseline full run
            res1 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res1.returncode, 0, res1.stderr)
            ls1 = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            vic_count_1 = sum(1 for r in ls1 if r["state"] == "VIC")
            qld_count_1 = sum(1 for r in ls1 if r["state"] == "QLD")
            self.assertGreater(vic_count_1, 0)
            self.assertGreater(qld_count_1, 0)

            # 2. Degraded run: VIC 429 rate-limit + QLD 500
            env.vic.enable_rate_limit(max_reqs=1, window_s=60.0)
            env.qld.inject_fault("*", status=500)
            res2 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res2.returncode, 0, "Partial failure must exit 0")
            self.assertTrue(validators.validate_status_json(status_file).ok)
            st2 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st2["overall_status"], "degraded")
            self.assertEqual(st2["adapters"]["VIC"]["status"], "error")
            self.assertEqual(st2["adapters"]["QLD"]["status"], "error")
            self.assertEqual(st2["adapters"]["NSW"]["status"], "ok")

            ls2 = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            self.assertEqual(sum(1 for r in ls2 if r["state"] == "VIC"), vic_count_1)
            self.assertEqual(sum(1 for r in ls2 if r["state"] == "QLD"), qld_count_1)

            # 3. Total failure across all scheduled adapters -> non-zero exit & overall_status="error"
            for srv in (env.nsw, env.vic, env.qld, env.sa, env.wa, env.nt, env.tgp):
                srv.inject_fault("*", status=503)
            res3 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertNotEqual(res3.returncode, 0)
            self.assertTrue(validators.validate_status_json(status_file).ok)
            st3 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st3["overall_status"], "error")
            ls3 = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            self.assertEqual(len(ls3), len(ls1))

            # 4. Full recovery resets consecutive_failures to 0
            for srv in (env.nsw, env.vic, env.qld, env.sa, env.wa, env.nt, env.tgp):
                srv.clear_faults()
            env.vic.disable_rate_limit()
            res4 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res4.returncode, 0, res4.stderr)
            st4 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st4["overall_status"], "ok")
            for a in st4["adapters"].values():
                self.assertEqual(a["consecutive_failures"], 0)

    def test_delta_parquet_x_offline_rollup_recompute_x_chromium(self) -> None:
        workdir = self.make_workdir()
        data_dir = workdir / "data"
        rollups_dir = workdir / "rollups"
        status_file = workdir / "status.json"

        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)

        # Mock servers are now stopped; delete rollups and recompute purely offline
        shutil.rmtree(rollups_dir)
        self.assertFalse(rollups_dir.exists())

        rollup_res = collector_driver.run_rollup(
            self.ctx, data_dir=data_dir, rollups_dir=rollups_dir
        )
        self.assertEqual(rollup_res.returncode, 0, rollup_res.stderr)

        self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
        self.assertTrue(validators.validate_rollup_json(rollups_dir / "daily.json").ok)
        for slug in CITY_SLUGS:
            self.assertTrue(
                validators.validate_rollup_json(rollups_dir / "cities" / f"{slug}.json").ok
            )

        web_res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            rollups_dir,
            status_file,
            interactive=True,
        )
        self.assertTrue(web_res.ok, f"Dashboard errors: {web_res.errors}")
        self.assertEqual(len(web_res.extracted_data.get("matrix_checks", [])), 21)

    def test_hf_roundtrip_x_hive_partitioned_price_events_x_latest_state(self) -> None:
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            workdir = self.make_workdir()
            dir_a = workdir / "a"
            dir_b = workdir / "b"

            res_a = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=dir_a / "data",
                rollups_dir=dir_a / "rollups",
                status_file=dir_a / "status.json",
                env_overrides=ev,
            )
            self.assertEqual(res_a.returncode, 0, res_a.stderr)

            push1 = collector_driver.run_hf_push(
                self.ctx,
                data_dir=dir_a / "data",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertEqual(push1.returncode, 0, push1.stderr)
            self.assertGreaterEqual(len(env.hf.commits), 1)
            self.assertIn("stations.parquet", env.hf.files)
            self.assertIn("latest_state.parquet", env.hf.files)
            self.assertIn("tgp_daily.parquet", env.hf.files)
            hf_pe_keys = [k for k in env.hf.files if k.startswith("price_events/year=")]
            self.assertEqual(len(hf_pe_keys), 7)

            pull1 = collector_driver.run_hf_pull(
                self.ctx,
                data_dir=dir_b / "data",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertEqual(pull1.returncode, 0, pull1.stderr)

            nsw_pe_rel = next(k for k in hf_pe_keys if k.endswith("state=NSW.parquet"))
            nsw_pe_before = parquet_helper.inspect_parquet(dir_b / "data" / nsw_pe_rel)["num_rows"]

            # Mutate 1 NSW price and run incremental collect + push
            nsw_payload = copy.deepcopy(env.nsw.get_payload("prices"))
            for pr in nsw_payload["prices"]:
                if str(pr["stationcode"]) == "1001" and pr["fueltype"] == "U91":
                    pr["price"] = float(pr["price"]) + 2.0
                    break
            env.nsw.set_payload("prices", nsw_payload)

            res_b = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=False,
                data_dir=dir_b / "data",
                rollups_dir=dir_b / "rollups",
                status_file=dir_b / "status.json",
                env_overrides=ev,
            )
            self.assertEqual(res_b.returncode, 0, res_b.stderr)
            st_b = json.loads((dir_b / "status.json").read_text(encoding="utf-8"))
            self.assertEqual(st_b["adapters"]["NSW"]["changed_events"], 1)

            push2 = collector_driver.run_hf_push(
                self.ctx,
                data_dir=dir_b / "data",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertEqual(push2.returncode, 0, push2.stderr)
            self.assertGreaterEqual(len(env.hf.commits), 2)

            dir_c = workdir / "c"
            pull2 = collector_driver.run_hf_pull(
                self.ctx,
                data_dir=dir_c / "data",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertEqual(pull2.returncode, 0, pull2.stderr)
            nsw_pe_after = parquet_helper.inspect_parquet(dir_c / "data" / nsw_pe_rel)["num_rows"]
            self.assertEqual(nsw_pe_after, nsw_pe_before + 1)

    def test_hybrid_live_daily_x_skipped_preservation_x_fail_threshold(self) -> None:
        with MockFuelEnvironment() as env:
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"
            ev = env.env_vars()

            # Initial ALL
            self.assertEqual(
                collector_driver.run_collect(
                    self.ctx,
                    states="ALL",
                    with_tgp=True,
                    data_dir=data_dir,
                    rollups_dir=rollups_dir,
                    status_file=status_file,
                    env_overrides=ev,
                ).returncode,
                0,
            )
            ls_all = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            live_states = ("NSW", "TAS", "QLD", "SA", "NT")
            live_counts_before = {
                st_code: sum(1 for r in ls_all if r["state"] == st_code)
                for st_code in live_states
            }
            for st_code, cnt in live_counts_before.items():
                self.assertGreater(cnt, 0, f"Expected initial latest_state rows for {st_code}")

            # 2 LIVE runs with QLD returning 503
            env.qld.inject_fault("*", status=503)
            for _ in range(2):
                r_live = collector_driver.run_collect(
                    self.ctx,
                    states="LIVE",
                    with_tgp=False,
                    data_dir=data_dir,
                    rollups_dir=rollups_dir,
                    status_file=status_file,
                    env_overrides=ev,
                )
                self.assertEqual(r_live.returncode, 0, r_live.stderr)

            # Interleave DAILY --with-tgp: QLD must be "skipped" with consecutive_failures=2 preserved
            r_daily = collector_driver.run_collect(
                self.ctx,
                states="DAILY",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r_daily.returncode, 0, r_daily.stderr)
            st = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st["overall_status"], "ok")
            self.assertEqual(st["adapters"]["WA"]["status"], "ok")
            self.assertEqual(st["adapters"]["VIC"]["status"], "ok")
            self.assertEqual(st["adapters"]["TGP"]["status"], "ok")
            self.assertEqual(st["adapters"]["QLD"]["status"], "skipped")
            self.assertEqual(st["adapters"]["QLD"]["consecutive_failures"], 2)
            self.assertTrue(st["adapters"]["QLD"]["last_error"])

            ls_after_daily = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            for st_code, cnt in live_counts_before.items():
                self.assertEqual(
                    sum(1 for r in ls_after_daily if r["state"] == st_code),
                    cnt,
                    f"Skipped LIVE state {st_code} must be preserved in latest_state.parquet",
                )

            # status --fail-threshold checks skipped adapters too
            res_thresh_2 = collector_driver.run_status(
                self.ctx, status_file=status_file, fail_threshold=2
            )
            self.assertNotEqual(res_thresh_2.returncode, 0)
            res_thresh_3 = collector_driver.run_status(
                self.ctx, status_file=status_file, fail_threshold=3
            )
            self.assertEqual(res_thresh_3.returncode, 0)

    def test_zero_and_regional_coords_x_capital_classifier_x_rollups(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "pairwise_non_canonical_brands.json").read_text(
                encoding="utf-8"
            )
        )
        vic_fixture = json.loads(
            (FIXTURES_DIR / "pairwise_vic_edge.json").read_text(encoding="utf-8")
        )
        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", copy.deepcopy(fixture["nsw_tas"]))
            env.vic.set_payload("ref", copy.deepcopy(vic_fixture["ref"]))
            env.vic.set_payload("prices", copy.deepcopy(vic_fixture["prices"]))
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)

            st_rows = parquet_helper.inspect_parquet(
                data_dir / "stations.parquet", dump_rows=True
            )["rows"]
            st_ids = {r["station_id"] for r in st_rows}
            # Zero coords, null coords, and regional stations must all be preserved in Parquet
            for expected_sid in (
                "NSW:3003",
                "NSW:3004",
                "TAS:2002",
                "VIC:vic-st-02",
                "QLD:61003",
                "NT:nt-13",
                "NT:nt-14",
                "NT:nt-15",
            ):
                self.assertIn(expected_sid, st_ids)

            def _latest_u91_count(slug: str) -> int:
                cdata = json.loads(
                    (rollups_dir / "cities" / f"{slug}.json").read_text(encoding="utf-8")
                )
                u91_days = [d for d in cdata["days"] if d["fuel_type"] == "U91"]
                self.assertTrue(u91_days, f"Expected U91 days for {slug}")
                return int(u91_days[-1]["station_count"])

            self.assertEqual(_latest_u91_count("sydney"), 2)  # excludes 3003 (0,0) & 3004 (null)
            self.assertEqual(_latest_u91_count("hobart"), 1)  # excludes Launceston
            self.assertEqual(_latest_u91_count("melbourne"), 2)  # excludes Ballarat
            self.assertEqual(_latest_u91_count("brisbane"), 2)  # excludes Townsville
            self.assertEqual(_latest_u91_count("perth"), 2)  # excludes Bunbury
            self.assertEqual(_latest_u91_count("darwin"), 12)  # excludes nt-13..15
