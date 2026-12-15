"""Built-in infrastructure positive and negative (fault-injection) self-test suite."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from e2e.lib import collector_driver, parquet_codec, parquet_helper, validators, web_harness
from e2e.lib.mock_servers import MockFuelEnvironment

ASSETS_DIR = Path(__file__).resolve().parent / "self_test_assets"


class InfraSelfTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ctx = collector_driver.E2EContext.from_env()

    def test_mock_servers_protocol_and_bounded_fault_injection(self) -> None:
        with MockFuelEnvironment(require_auth=True, wa_require_browser_ua=True) as env:
            ev = env.env_vars()
            for key in (
                "AU_FUEL_NSW_BASE_URL",
                "AU_FUEL_VIC_BASE_URL",
                "AU_FUEL_QLD_BASE_URL",
                "AU_FUEL_SA_BASE_URL",
                "AU_FUEL_WA_BASE_URL",
                "AU_FUEL_NT_BASE_URL",
                "AU_FUEL_TGP_URL",
                "AU_FUEL_HF_BASE_URL",
                "NSW_API_KEY",
                "NSW_API_SECRET",
                "VIC_CONSUMER_ID",
                "QLD_SUBSCRIBER_TOKEN",
                "SA_SUBSCRIBER_TOKEN",
                "NT_USERNAME",
                "NT_TOKEN",
                "HF_TOKEN",
                "HF_DATASET_REPO",
            ):
                self.assertIn(key, ev)

            # Unauthenticated QLD must return 401
            with self.assertRaises(urllib.error.HTTPError) as ctx_401:
                urllib.request.urlopen(f"{env.qld.url}/Price/GetSitesPrices")
            self.assertEqual(ctx_401.exception.code, 401)

            # WA without browser UA must return 403 when wa_require_browser_ua=True
            req_bad_ua = urllib.request.Request(
                f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=1&Day=today",
                headers={"User-Agent": "curl/8.0"},
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx_403:
                urllib.request.urlopen(req_bad_ua)
            self.assertEqual(ctx_403.exception.code, 403)

            # Count-bounded fault injection: 2 x 503, then 3rd call succeeds
            env.tgp.inject_fault("*", status=503, count=2)
            for _ in range(2):
                with self.assertRaises(urllib.error.HTTPError) as ctx_503:
                    urllib.request.urlopen(ev["AU_FUEL_TGP_URL"])
                self.assertEqual(ctx_503.exception.code, 503)
            with urllib.request.urlopen(ev["AU_FUEL_TGP_URL"]) as ok_resp:
                self.assertEqual(ok_resp.status, 200)
                self.assertIn("tgptable", ok_resp.read().decode("utf-8"))

            # Malformed JSON fault injection
            env.sa.inject_fault("/Subscriber/*", status=200, malformed="truncated_json", count=1)
            req_sa = urllib.request.Request(
                f"{env.sa.url}/Subscriber/GetCountryBrands",
                headers={"Authorization": f"FPDAPI SubscriberToken={ev['SA_SUBSCRIBER_TOKEN']}"},
            )
            with urllib.request.urlopen(req_sa) as r_sa:
                raw_sa = r_sa.read().decode("utf-8")
            with self.assertRaises(json.JSONDecodeError):
                json.loads(raw_sa)

            # VIC rate limiter 429
            env.vic.enable_rate_limit(max_reqs=2, window_s=60.0)
            vic_hdrs = {
                "User-Agent": "test-agent/1.0",
                "x-consumer-id": ev["VIC_CONSUMER_ID"],
                "x-transactionid": "tx-1",
            }
            for _ in range(2):
                with urllib.request.urlopen(
                    urllib.request.Request(f"{env.vic.url}/fuel/prices", headers=vic_hdrs)
                ) as rv:
                    self.assertEqual(rv.status, 200)
            with self.assertRaises(urllib.error.HTTPError) as ctx_429:
                urllib.request.urlopen(
                    urllib.request.Request(f"{env.vic.url}/fuel/prices", headers=vic_hdrs)
                )
            self.assertEqual(ctx_429.exception.code, 429)

    def test_collect_delta_parquet_inspect_and_hf_roundtrip(self) -> None:
        with MockFuelEnvironment() as env, tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            rollups_dir = root / "rollups"
            status_file = root / "status.json"

            # 1. Full collect ALL + TGP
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

            # Verify NT chunking <= 10 (15 outlets -> 2 POSTs)
            nt_price_reqs = [
                r for r in env.nt.requests if r.path.endswith("fuelOutletIdentifier")
            ]
            self.assertEqual(len(nt_price_reqs), 2)
            for r in nt_price_reqs:
                self.assertLessEqual(len(r.body_json["FuelOutletIdentifier"]), 10)

            # Verify NSW requested states=NSW|TAS
            nsw_price_reqs = [
                r for r in env.nsw.requests if r.path == "/FuelPriceCheck/v2/fuel/prices"
            ]
            self.assertEqual(len(nsw_price_reqs), 1)
            self.assertIn("NSW", nsw_price_reqs[0].query["states"][0])
            self.assertIn("TAS", nsw_price_reqs[0].query["states"][0])

            # Inspect all 4 canonical Parquet schemas via Rust parquet_inspect (when cargo available)
            st_info = parquet_helper.inspect_parquet(data_dir / "stations.parquet", dump_rows=True)
            parquet_helper.assert_parquet_schema(st_info, parquet_helper.STATIONS_SCHEMA)
            self.assertGreaterEqual(st_info["num_rows"], 30)
            for row in st_info["rows"]:
                self.assertRegex(row["station_id"], r"^(NSW|TAS|VIC|QLD|WA|SA|NT):")

            ls_info = parquet_helper.inspect_parquet(data_dir / "latest_state.parquet", dump_rows=True)
            parquet_helper.assert_parquet_schema(ls_info, parquet_helper.LATEST_STATE_SCHEMA)
            for row in ls_info["rows"]:
                self.assertLess(row["price_cpl"], 500.0)  # 9999 sentinel filtered

            tgp_info = parquet_helper.inspect_parquet(data_dir / "tgp_daily.parquet", dump_rows=True)
            parquet_helper.assert_parquet_schema(tgp_info, parquet_helper.TGP_DAILY_SCHEMA)
            self.assertEqual(tgp_info["num_rows"], 70)  # 7 cities * 5 days * 2 fuels

            pe_files = sorted((data_dir / "price_events").rglob("*.parquet"))
            self.assertEqual(len(pe_files), 7)
            for pf in pe_files:
                pe_info = parquet_helper.inspect_parquet(pf, dump_rows=True)
                parquet_helper.assert_parquet_schema(pe_info, parquet_helper.PRICE_EVENTS_SCHEMA)

            # Verify rollups & status
            self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
            self.assertTrue(validators.validate_rollup_json(rollups_dir / "daily.json").ok)
            for slug in ("sydney", "melbourne", "brisbane", "perth", "adelaide", "hobart", "darwin"):
                vr = validators.validate_rollup_json(rollups_dir / "cities" / f"{slug}.json")
                self.assertTrue(vr.ok, f"{slug}: {vr.errors}")
            vs = validators.validate_status_json(status_file)
            self.assertTrue(vs.ok, vs.errors)

            # 2. Second identical collect -> 0 changed_events (change-only delta!)
            before_nsw_pe = parquet_helper.inspect_parquet(
                next((data_dir / "price_events").rglob("state=NSW.parquet"))
            )["num_rows"]
            res2 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)
            st2 = json.loads(status_file.read_text(encoding="utf-8"))
            for st_code in ("NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"):
                self.assertEqual(st2["adapters"][st_code]["changed_events"], 0)
            after_nsw_pe = parquet_helper.inspect_parquet(
                next((data_dir / "price_events").rglob("state=NSW.parquet"))
            )["num_rows"]
            self.assertEqual(before_nsw_pe, after_nsw_pe)

            # 3. HF push -> pull into fresh dir
            push_res = collector_driver.run_hf_push(
                self.ctx,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(push_res.returncode, 0, push_res.stderr)
            self.assertGreaterEqual(len(env.hf.commits), 1)
            self.assertIn("latest_state.parquet", env.hf.files)

            pull_dir = root / "pulled"
            pull_res = collector_driver.run_hf_pull(
                self.ctx, data_dir=pull_dir, env_overrides=env.env_vars()
            )
            self.assertEqual(pull_res.returncode, 0, pull_res.stderr)
            pulled_ls = parquet_helper.inspect_parquet(pull_dir / "latest_state.parquet")
            self.assertEqual(pulled_ls["num_rows"], ls_info["num_rows"])

    def test_partial_failure_isolation_and_recovery(self) -> None:
        with MockFuelEnvironment() as env, tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            rollups_dir = root / "rollups"
            status_file = root / "status.json"

            # Seed initial full state
            res0 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res0.returncode, 0)

            # Inject persistent 503 on QLD for 3 live runs
            env.qld.inject_fault("*", status=503)
            for expected_fails in (1, 2, 3):
                r = collector_driver.run_collect(
                    self.ctx,
                    states="LIVE",
                    with_tgp=False,
                    data_dir=data_dir,
                    rollups_dir=rollups_dir,
                    status_file=status_file,
                    env_overrides=env.env_vars(),
                )
                self.assertEqual(r.returncode, 0, "Partial failure must still exit 0")
                st = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual(st["overall_status"], "degraded")
                self.assertEqual(st["adapters"]["QLD"]["consecutive_failures"], expected_fails)
                self.assertEqual(st["adapters"]["NSW"]["status"], "ok")
                # Skipped DAILY states WA & VIC preserved in status.json and latest_state.parquet
                self.assertIn("WA", st["adapters"])
                self.assertIn("VIC", st["adapters"])

            ls_rows = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            states_present = {r["state"] for r in ls_rows}
            self.assertEqual(states_present, {"NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"})

            # Threshold=3 must exit non-zero
            st_fail = collector_driver.run_status(
                self.ctx, status_file=status_file, fail_threshold=3
            )
            self.assertNotEqual(st_fail.returncode, 0)

            # Recover QLD -> consecutive_failures resets to 0
            env.qld.clear_faults()
            r_rec = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r_rec.returncode, 0)
            st_ok = collector_driver.run_status(
                self.ctx, status_file=status_file, fail_threshold=3
            )
            self.assertEqual(st_ok.returncode, 0)

    def test_negative_fault_injections_caught_by_assertions(self) -> None:
        with MockFuelEnvironment() as env, tempfile.TemporaryDirectory() as td:
            root = Path(td)

            # 1. missing_zstd caught by assert_parquet_schema
            d1 = root / "f_zstd"
            r1 = collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=False,
                data_dir=d1 / "data",
                rollups_dir=d1 / "rollups",
                status_file=d1 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="missing_zstd",
            )
            self.assertEqual(r1.returncode, 0)
            info1 = parquet_helper.inspect_parquet(d1 / "data" / "stations.parquet")
            with self.assertRaises(AssertionError):
                parquet_helper.assert_parquet_schema(info1, parquet_helper.STATIONS_SCHEMA)

            # 2. wrong_schema caught by assert_parquet_schema
            d2 = root / "f_schema"
            collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=False,
                data_dir=d2 / "data",
                rollups_dir=d2 / "rollups",
                status_file=d2 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="wrong_schema",
            )
            info2 = parquet_helper.inspect_parquet(d2 / "data" / "stations.parquet")
            with self.assertRaises(AssertionError):
                parquet_helper.assert_parquet_schema(info2, parquet_helper.STATIONS_SCHEMA)

            # 3. wrong_station_id caught
            d3 = root / "f_sid"
            collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=False,
                data_dir=d3 / "data",
                rollups_dir=d3 / "rollups",
                status_file=d3 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="wrong_station_id",
            )
            info3 = parquet_helper.inspect_parquet(d3 / "data" / "stations.parquet", dump_rows=True)
            self.assertFalse(all(r["station_id"].startswith("SA:") for r in info3["rows"]))

            # 4. fail_on_partial caught
            env.qld.inject_fault("*", status=503, count=1)
            d4 = root / "f_partial"
            r4 = collector_driver.run_collect(
                self.ctx,
                states="NSW,QLD",
                with_tgp=False,
                data_dir=d4 / "data",
                rollups_dir=d4 / "rollups",
                status_file=d4 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="fail_on_partial",
            )
            self.assertNotEqual(r4.returncode, 0)

            # 5. nt_over_chunk triggers 400 from NtMockServer -> NT fails
            d5 = root / "f_nt"
            r5 = collector_driver.run_collect(
                self.ctx,
                states="NT",
                with_tgp=False,
                data_dir=d5 / "data",
                rollups_dir=d5 / "rollups",
                status_file=d5 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="nt_over_chunk",
            )
            self.assertNotEqual(r5.returncode, 0)

            # 6. bad_rollup_math caught by validate_rollup_json
            d6 = root / "f_rollup"
            collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=True,
                data_dir=d6 / "data",
                rollups_dir=d6 / "rollups",
                status_file=d6 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="bad_rollup_math",
            )
            self.assertFalse(
                validators.validate_rollup_json(d6 / "rollups" / "cities" / "sydney.json").ok
            )

            # 7. keep_sentinel_9999 caught
            d7 = root / "f_9999"
            collector_driver.run_collect(
                self.ctx,
                states="QLD",
                with_tgp=False,
                data_dir=d7 / "data",
                rollups_dir=d7 / "rollups",
                status_file=d7 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="keep_sentinel_9999",
            )
            ls7 = parquet_helper.inspect_parquet(
                d7 / "data" / "latest_state.parquet", dump_rows=True
            )
            self.assertTrue(any(r["price_cpl"] > 900.0 for r in ls7["rows"]))

            # 8. emit_unchanged_events caught
            d8 = root / "f_unchanged"
            collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=False,
                data_dir=d8 / "data",
                rollups_dir=d8 / "rollups",
                status_file=d8 / "status.json",
                env_overrides=env.env_vars(),
            )
            collector_driver.run_collect(
                self.ctx,
                states="SA",
                with_tgp=False,
                data_dir=d8 / "data",
                rollups_dir=d8 / "rollups",
                status_file=d8 / "status.json",
                env_overrides=env.env_vars(),
                inject_fault="emit_unchanged_events",
            )
            st8 = json.loads((d8 / "status.json").read_text(encoding="utf-8"))
            self.assertGreater(st8["adapters"]["SA"]["changed_events"], 0)

    def test_parquet_codec_empty_file_and_uncompressed_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            empty_p = Path(td) / "empty.parquet"
            parquet_codec.write_parquet(empty_p, parquet_helper.PRICE_EVENTS_SCHEMA, [])
            info_rust = parquet_helper.inspect_parquet(empty_p, dump_rows=True)
            info_py = parquet_codec.read_parquet_metadata_and_rows(empty_p, dump_rows=True)
            self.assertEqual(info_rust["num_rows"], 0)
            self.assertEqual(info_py["num_rows"], 0)
            self.assertEqual(info_rust["compression"], "NONE")
            self.assertEqual(info_rust["schema"], info_py["schema"])

    def test_web_harness_good_and_bad(self) -> None:
        good_res = web_harness.verify_dashboard(
            ASSETS_DIR / "web_good",
            ASSETS_DIR / "rollups",
            ASSETS_DIR / "status.json",
            interactive=True,
        )
        self.assertTrue(good_res.ok, f"web_good failed: {good_res.errors}")
        self.assertEqual(len(good_res.extracted_data["matrix_checks"]), 21)

        bad_res = web_harness.verify_dashboard(
            ASSETS_DIR / "web_bad",
            ASSETS_DIR / "rollups",
            ASSETS_DIR / "status.json",
            interactive=False,
        )
        self.assertFalse(bad_res.ok)
        self.assertGreater(len(bad_res.console_errors), 0)
        self.assertGreater(len(bad_res.page_errors), 0)
        self.assertGreater(len(bad_res.failed_requests), 0)

    def test_validators_good_and_bad(self) -> None:
        wf_good = validators.validate_workflows(ASSETS_DIR / "workflows_good")
        self.assertTrue(wf_good.ok, wf_good.errors)
        wf_bad = validators.validate_workflows(ASSETS_DIR / "workflows_bad")
        self.assertFalse(wf_bad.ok)

        leg_good = validators.validate_legal_docs(ASSETS_DIR / "legal_good")
        self.assertTrue(leg_good.ok, leg_good.errors)
        leg_bad = validators.validate_legal_docs(ASSETS_DIR / "legal_bad")
        self.assertFalse(leg_bad.ok)

        # Partial omission of a single state (SA or NT) from ATTRIBUTION.md must fail
        for omitted_token, expected_label in (("SA Fuel Pricing", "SA Fuel Pricing"), ("NT MyFuel", "NT MyFuel")):
            with tempfile.TemporaryDirectory() as td:
                partial_dir = Path(td) / "legal_partial"
                shutil.copytree(ASSETS_DIR / "legal_good", partial_dir)
                attr_path = partial_dir / "ATTRIBUTION.md"
                lines = [
                    ln
                    for ln in attr_path.read_text(encoding="utf-8").splitlines()
                    if omitted_token not in ln
                ]
                attr_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
                leg_partial = validators.validate_legal_docs(partial_dir)
                self.assertFalse(leg_partial.ok, f"Expected failure when omitting {omitted_token}")
                self.assertTrue(
                    any(expected_label in err for err in leg_partial.errors),
                    leg_partial.errors,
                )

        self.assertTrue(validators.validate_rollup_json(ASSETS_DIR / "rollups" / "index.json").ok)
        self.assertTrue(validators.validate_status_json(ASSETS_DIR / "status.json").ok)

    def test_nsw_if_modified_since_304_and_wa_tomorrow_override(self) -> None:
        with MockFuelEnvironment(require_auth=False) as env:
            env.nsw.set_not_modified_since(True)
            req_304 = urllib.request.Request(
                f"{env.nsw.url}/FuelCheckRefData/v2/fuel/lovs",
                headers={"If-Modified-Since": "Tue, 15 Dec 2026 03:00:00 GMT"},
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx_304:
                urllib.request.urlopen(req_304)
            self.assertEqual(ctx_304.exception.code, 304)

            custom_tomorrow = (
                '<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel>'
                "<title>Tomorrow</title><item><title>215.9: Test</title>"
                "<brand>BP</brand><date>2026-12-16</date><price>215.9</price>"
                "<trading-name>BP Perth</trading-name><location>PERTH</location>"
                "<address>1 St</address></item></channel></rss>"
            )
            env.wa.set_rss_payload("1", "tomorrow", custom_tomorrow)
            with urllib.request.urlopen(
                f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=1&Day=tomorrow"
            ) as resp_tmrw:
                self.assertIn("215.9", resp_tmrw.read().decode("utf-8"))

            with urllib.request.urlopen(
                f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=99&Day=today"
            ) as resp_unk:
                body_unk = resp_unk.read().decode("utf-8")
                self.assertIn("<rss", body_unk)
                self.assertNotIn("<item>", body_unk)

    def test_clobber_skipped_state_and_bad_status_exit_faults(self) -> None:
        with MockFuelEnvironment() as env, tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            rollups_dir = root / "rollups"
            status_file = root / "status.json"

            collector_driver.run_collect(
                self.ctx,
                states="WA,NSW",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            # Clobber skipped WA when running NSW only
            collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
                inject_fault="clobber_skipped_state",
            )
            ls_rows = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            self.assertNotIn("WA", {r["state"] for r in ls_rows})

            # bad_status_exit: healthy status file should fail with bad_status_exit
            bad_st = collector_driver.run_status(
                self.ctx,
                status_file=status_file,
                fail_threshold=3,
                inject_fault="bad_status_exit",
            )
            self.assertNotEqual(bad_st.returncode, 0)

    def test_smoke_and_standalone_rollup_subcommands(self) -> None:
        with MockFuelEnvironment() as env, tempfile.TemporaryDirectory() as td:
            root = Path(td)
            smoke_res = collector_driver.run_smoke(
                self.ctx, states="WA,TGP", env_overrides=env.env_vars()
            )
            self.assertEqual(smoke_res.returncode, 0, smoke_res.stderr)
            self.assertGreaterEqual(len(env.wa.requests), 7)
            self.assertGreaterEqual(len(env.tgp.requests), 1)

            data_dir = root / "data"
            rollups_1 = root / "rollups_1"
            rollups_2 = root / "rollups_2"
            status_file = root / "status.json"
            collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_1,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            ru_res = collector_driver.run_rollup(
                self.ctx, data_dir=data_dir, rollups_dir=rollups_2
            )
            self.assertEqual(ru_res.returncode, 0, ru_res.stderr)
            self.assertTrue(validators.validate_rollup_json(rollups_2 / "index.json").ok)

    def test_validator_negative_rollup_and_status_invariants(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            bad_city = root / "sydney.json"
            bad_city.write_text(
                json.dumps(
                    {
                        "city": "Sydney",
                        "slug": "sydney",
                        "state": "NSW",
                        "generated_at_utc": "2026-12-15T07:00:00Z",
                        "days": [
                            {
                                "date": "2026-12-15",
                                "fuel_type": "U91",
                                "median_cpl": 180.0,
                                "min_cpl": 190.0,
                                "max_cpl": 200.0,
                                "station_count": 5,
                                "tgp_cpl": 175.0,
                                "margin_median_cpl": 5.0,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            self.assertFalse(validators.validate_rollup_json(bad_city).ok)

            bad_status = root / "status.json"
            bad_status.write_text(
                json.dumps(
                    {
                        "generated_at_utc": "2026-12-15T07:00:00Z",
                        "overall_status": "ok",
                        "adapters": {
                            "QLD": {
                                "state": "QLD",
                                "status": "error",
                                "station_count": 0,
                                "price_count": 0,
                                "changed_events": 0,
                                "consecutive_failures": 2,
                                "last_success_utc": None,
                                "last_error": "503",
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            self.assertFalse(validators.validate_status_json(bad_status).ok)

    def test_ambient_env_sanitization_in_collector_driver(self) -> None:
        import os

        old_val = os.environ.get("AU_FUEL_TGP_URL")
        os.environ["AU_FUEL_TGP_URL"] = "http://127.0.0.1:1/should_be_stripped"
        try:
            with MockFuelEnvironment() as env:
                res = collector_driver.run_smoke(
                    self.ctx, states="TGP", env_overrides=env.env_vars()
                )
                self.assertEqual(res.returncode, 0, res.stderr)
                # Ensure without env_overrides, ambient var is stripped too
                res_fail = collector_driver.run_smoke(self.ctx, states="TGP", env_overrides={})
                self.assertNotEqual(res_fail.returncode, 0)
        finally:
            if old_val is None:
                os.environ.pop("AU_FUEL_TGP_URL", None)
            else:
                os.environ["AU_FUEL_TGP_URL"] = old_val

    def test_hybrid_schedule_skipped_status_after_error(self) -> None:
        with MockFuelEnvironment() as env, tempfile.TemporaryDirectory() as td:
            root = Path(td)
            data_dir = root / "data"
            rollups_dir = root / "rollups"
            status_file = root / "status.json"

            # Run 1: LIVE subset (NSW,QLD) with QLD failing -> degraded, QLD error & consecutive_failures=1
            env.qld.inject_fault("*", status=503, count=1)
            r1 = collector_driver.run_collect(
                self.ctx,
                states="NSW,QLD",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            vr1 = validators.validate_status_json(status_file)
            self.assertTrue(vr1.ok, vr1.errors)
            st1 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st1["overall_status"], "degraded")
            self.assertEqual(st1["adapters"]["QLD"]["status"], "error")
            self.assertEqual(st1["adapters"]["QLD"]["consecutive_failures"], 1)
            self.assertIsNotNone(st1["adapters"]["QLD"]["last_error"])

            # Run 2: DAILY subset (WA,VIC) + TGP -> overall_status=ok, QLD skipped with consecutive_failures=1
            r2 = collector_driver.run_collect(
                self.ctx,
                states="WA,VIC",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)
            vr2 = validators.validate_status_json(status_file)
            self.assertTrue(vr2.ok, vr2.errors)
            st2 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st2["overall_status"], "ok")
            self.assertEqual(st2["adapters"]["QLD"]["status"], "skipped")
            self.assertEqual(st2["adapters"]["QLD"]["consecutive_failures"], 1)
            self.assertEqual(st2["adapters"]["QLD"]["last_error"], st1["adapters"]["QLD"]["last_error"])
            self.assertEqual(st2["adapters"]["NSW"]["status"], "skipped")
            self.assertEqual(st2["adapters"]["WA"]["status"], "ok")
            self.assertEqual(st2["adapters"]["VIC"]["status"], "ok")
            self.assertEqual(st2["adapters"]["TGP"]["status"], "ok")

            # Skipped QLD consecutive_failures=1 still triggers status --fail-threshold 1
            st_chk = collector_driver.run_status(
                self.ctx, status_file=status_file, fail_threshold=1
            )
            self.assertNotEqual(st_chk.returncode, 0)

            # Run 3: LIVE subset (NSW,QLD) without TGP -> TGP becomes skipped, QLD recovers
            r3 = collector_driver.run_collect(
                self.ctx,
                states="NSW,QLD",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r3.returncode, 0, r3.stderr)
            vr3 = validators.validate_status_json(status_file)
            self.assertTrue(vr3.ok, vr3.errors)
            st3 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st3["adapters"]["TGP"]["status"], "skipped")
            self.assertEqual(st3["adapters"]["QLD"]["status"], "ok")
            self.assertEqual(st3["adapters"]["QLD"]["consecutive_failures"], 0)

    def test_hf_single_line_ndjson_commit(self) -> None:
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            repo = ev["HF_DATASET_REPO"]
            hdrs = {
                "Authorization": f"Bearer {ev['HF_TOKEN']}",
                "Content-Type": "application/json",
            }
            # Seed status.json via JSON commit first
            seed_payload = json.dumps(
                {
                    "summary": "seed status",
                    "files": [{"path": "status.json", "content": '{"ok": true}'}],
                }
            ).encode("utf-8")
            req_seed = urllib.request.Request(
                f"{env.hf.url}/api/datasets/{repo}/commit/main",
                data=seed_payload,
                headers=hdrs,
                method="POST",
            )
            with urllib.request.urlopen(req_seed) as resp_seed:
                self.assertEqual(resp_seed.status, 200)
            self.assertIn("status.json", env.hf.files)

            # Single-line headerless NDJSON deletedFile commit (sent without application/x-ndjson header)
            del_line = (
                json.dumps({"key": "deletedFile", "value": {"path": "status.json"}}) + "\n"
            ).encode("utf-8")
            req_del = urllib.request.Request(
                f"{env.hf.url}/api/datasets/{repo}/commit/main",
                data=del_line,
                headers=hdrs,
                method="POST",
            )
            with urllib.request.urlopen(req_del) as resp_del:
                self.assertEqual(resp_del.status, 200)
            self.assertEqual(env.hf.commits[-1]["ops"], 1)
            self.assertNotIn("status.json", env.hf.files)

            with self.assertRaises(urllib.error.HTTPError) as ctx_404:
                urllib.request.urlopen(
                    f"{env.hf.url}/datasets/{repo}/resolve/main/status.json"
                )
            self.assertEqual(ctx_404.exception.code, 404)

            # Single-line NDJSON upsert with application/x-ndjson content-type
            put_line = (
                json.dumps(
                    {
                        "key": "file",
                        "value": {"path": "rollups/index.json", "content": "{}"},
                    }
                )
                + "\n"
            ).encode("utf-8")
            req_put = urllib.request.Request(
                f"{env.hf.url}/api/datasets/{repo}/commit/main",
                data=put_line,
                headers={
                    "Authorization": f"Bearer {ev['HF_TOKEN']}",
                    "Content-Type": "application/x-ndjson",
                },
                method="POST",
            )
            with urllib.request.urlopen(req_put) as resp_put:
                self.assertEqual(resp_put.status, 200)
            self.assertEqual(env.hf.commits[-1]["ops"], 1)
            self.assertIn("rollups/index.json", env.hf.files)
