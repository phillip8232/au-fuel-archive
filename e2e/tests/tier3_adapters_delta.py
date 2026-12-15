"""Tier 3 pairwise tests: State adapter quirks x Canonical model x Delta Parquet."""

from __future__ import annotations

import copy
import datetime as dt
import json
import time
from pathlib import Path

from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase

FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "tier3_4"
CANONICAL_FUELS = {"U91", "E10", "P95", "P98", "DL", "PDL", "LPG", "E85", "ADBLUE"}


def _parse_utc(ts: str) -> dt.datetime:
    return dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _build_wa_rss_xml(title: str, date_str: str, items: list[dict]) -> str:
    parts = [
        '<?xml version="1.0" encoding="utf-8"?>',
        '<rss version="2.0"><channel>',
        f"<title>{title}</title>",
        "<link>https://www.fuelwatch.wa.gov.au</link>",
        "<description>FuelWatch Prices</description>",
    ]
    for it in items:
        parts.append(
            "<item>"
            f"<title>{it['price']}: {it['trading_name']}</title>"
            f"<description>Address: {it['address']}, {it['location']}</description>"
            f"<brand>{it['brand']}</brand>"
            f"<date>{date_str}</date>"
            f"<price>{it['price']}</price>"
            f"<trading-name>{it['trading_name']}</trading-name>"
            f"<location>{it['location']}</location>"
            f"<address>{it['address']}</address>"
            f"<latitude>{it['lat']}</latitude>"
            f"<longitude>{it['lng']}</longitude>"
            "</item>"
        )
    parts.append("</channel></rss>")
    return "".join(parts)


class TestTier3AdaptersDelta(E2ETestCase):
    """Pairwise cross-feature tests covering adapters, normalization, and delta Parquet."""

    def test_nsw_tas_act_handling_x_delta_parquet(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "pairwise_nsw_tas_act.json").read_text(encoding="utf-8")
        )
        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", copy.deepcopy(fixture))
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            res1 = collector_driver.run_collect(
                self.ctx,
                states="NSW,TAS",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res1.returncode, 0, res1.stderr)

            nsw_reqs = [
                r for r in env.nsw.requests if r.path == "/FuelPriceCheck/v2/fuel/prices"
            ]
            self.assertEqual(len(nsw_reqs), 1)
            states_q = nsw_reqs[0].query.get("states", [""])[0]
            self.assertIn("NSW", states_q)
            self.assertIn("TAS", states_q)

            st_info = parquet_helper.inspect_parquet(
                data_dir / "stations.parquet", dump_rows=True
            )
            parquet_helper.assert_parquet_schema(
                st_info, parquet_helper.STATIONS_SCHEMA, require_zstd=True
            )
            by_id = {r["station_id"]: r for r in st_info["rows"]}
            self.assertEqual(
                set(by_id.keys()),
                {"NSW:1001", "NSW:1002", "NSW:1003", "NSW:1004", "TAS:2001", "TAS:2002"},
            )
            self.assertEqual(by_id["NSW:1003"]["state"], "NSW")
            self.assertEqual(by_id["NSW:1003"]["suburb"], "Braddon")
            self.assertEqual(by_id["NSW:1003"]["postcode"], "2612")
            self.assertEqual(by_id["NSW:1004"]["postcode"], "2620")
            expected_coles = "Coles Express" if not self.ctx.self_test else "Shell"
            self.assertEqual(by_id["NSW:1004"]["brand_normalized"], expected_coles)

            nsw_pe_path = next((data_dir / "price_events").rglob("state=NSW.parquet"))
            tas_pe_path = next((data_dir / "price_events").rglob("state=TAS.parquet"))
            nsw_pe = parquet_helper.inspect_parquet(nsw_pe_path, dump_rows=True)
            tas_pe = parquet_helper.inspect_parquet(tas_pe_path, dump_rows=True)
            parquet_helper.assert_parquet_schema(
                nsw_pe, parquet_helper.PRICE_EVENTS_SCHEMA, require_zstd=True
            )
            parquet_helper.assert_parquet_schema(
                tas_pe, parquet_helper.PRICE_EVENTS_SCHEMA, require_zstd=True
            )

            # 15/12/2026 14:30:00 Australia/Sydney (AEDT +11) -> 2026-12-15T03:30:00Z
            row_1001_u91 = next(
                r
                for r in nsw_pe["rows"]
                if r["station_id"] == "NSW:1001" and r["fuel_type"] == "U91"
            )
            src_dt = _parse_utc(row_1001_u91["source_updated_at_utc"])
            self.assertEqual((src_dt.year, src_dt.month, src_dt.day, src_dt.hour, src_dt.minute), (2026, 12, 15, 3, 30))

            # ACT (2612) and Queanbeyan (2620) excluded from Sydney; Launceston excluded from Hobart
            sydney = json.loads((rollups_dir / "cities" / "sydney.json").read_text(encoding="utf-8"))
            hobart = json.loads((rollups_dir / "cities" / "hobart.json").read_text(encoding="utf-8"))
            self.assertTrue(validators.validate_rollup_json(rollups_dir / "cities" / "sydney.json").ok)
            self.assertTrue(validators.validate_rollup_json(rollups_dir / "cities" / "hobart.json").ok)
            syd_u91 = [d for d in sydney["days"] if d["fuel_type"] == "U91"]
            hob_u91 = [d for d in hobart["days"] if d["fuel_type"] == "U91"]
            self.assertEqual(syd_u91[-1]["station_count"], 2)
            self.assertEqual(hob_u91[-1]["station_count"], 1)

            # Run 2: change only NSW:1001 U91 (+0.5 cpl)
            mutated = copy.deepcopy(fixture)
            for pr in mutated["prices"]:
                if str(pr["stationcode"]) == "1001" and pr["fueltype"] == "U91":
                    pr["price"] = 196.4
            env.nsw.set_payload("prices", mutated)

            res2 = collector_driver.run_collect(
                self.ctx,
                states="NSW,TAS",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)
            st_json = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st_json["adapters"]["NSW"]["changed_events"], 1)
            self.assertEqual(st_json["adapters"]["TAS"]["changed_events"], 0)
            nsw_pe_after = parquet_helper.inspect_parquet(nsw_pe_path)
            tas_pe_after = parquet_helper.inspect_parquet(tas_pe_path)
            self.assertEqual(nsw_pe_after["num_rows"], nsw_pe["num_rows"] + 1)
            self.assertEqual(tas_pe_after["num_rows"], tas_pe["num_rows"])

    def test_vic_lag_unavailable_dsl_address_x_rollups_tgp(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "pairwise_vic_edge.json").read_text(encoding="utf-8")
        )
        lag_ts = (
            dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=24)
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        for detail in fixture["prices"]["fuelPriceDetails"]:
            for fp in detail["fuelPrices"]:
                fp["updatedAt"] = lag_ts

        with MockFuelEnvironment() as env:
            env.vic.set_payload("ref", copy.deepcopy(fixture["ref"]))
            env.vic.set_payload("prices", copy.deepcopy(fixture["prices"]))
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            res = collector_driver.run_collect(
                self.ctx,
                states="VIC",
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
            st_map = {r["station_id"]: r for r in st_rows}
            self.assertEqual(st_map["VIC:vic-st-01"]["suburb"], "Melbourne")
            self.assertEqual(st_map["VIC:vic-st-01"]["postcode"], "3000")
            expected_coles = "Coles Express" if not self.ctx.self_test else "Shell"
            self.assertEqual(st_map["VIC:vic-st-01"]["brand_normalized"], expected_coles)
            self.assertEqual(st_map["VIC:vic-st-02"]["suburb"], "Ballarat")
            self.assertEqual(st_map["VIC:vic-st-02"]["postcode"], "3350")
            self.assertEqual(st_map["VIC:vic-st-03"]["brand_normalized"], "7-Eleven")

            ls_rows = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            vic_keys = {(r["station_id"], r["fuel_type"]) for r in ls_rows}
            self.assertNotIn(("VIC:vic-st-02", "P98"), vic_keys)
            self.assertNotIn(("VIC:vic-st-03", "P95"), vic_keys)
            self.assertIn(("VIC:vic-st-01", "DL"), vic_keys)
            self.assertIn(("VIC:vic-st-01", "PDL"), vic_keys)
            for _, fuel in vic_keys:
                self.assertNotIn(fuel, ("DSL", "PDSL"))

            vic_pe_path = next((data_dir / "price_events").rglob("state=VIC.parquet"))
            vic_pe_rows = parquet_helper.inspect_parquet(vic_pe_path, dump_rows=True)["rows"]
            for row in vic_pe_rows:
                rec_dt = _parse_utc(row["recorded_at_utc"])
                src_dt = _parse_utc(row["source_updated_at_utc"])
                self.assertGreaterEqual(rec_dt - src_dt, dt.timedelta(hours=20))

            melb_path = rollups_dir / "cities" / "melbourne.json"
            self.assertTrue(validators.validate_rollup_json(melb_path).ok)
            melb = json.loads(melb_path.read_text(encoding="utf-8"))
            for fuel in ("U91", "DL"):
                entries = [d for d in melb["days"] if d["fuel_type"] == fuel]
                self.assertTrue(entries)
                latest = entries[-1]
                self.assertEqual(latest["station_count"], 2)  # Ballarat excluded
                self.assertIsNotNone(latest["tgp_cpl"])
                self.assertAlmostEqual(
                    latest["margin_median_cpl"],
                    round(latest["median_cpl"] - latest["tgp_cpl"], 2),
                    places=2,
                )

    def test_qld_sa_tenths_sentinel_x_change_only_diff(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "pairwise_qld_sa_diff.json").read_text(encoding="utf-8")
        )
        with MockFuelEnvironment() as env:
            env.qld.set_payload("data", copy.deepcopy(fixture["qld"]))
            env.sa.set_payload("data", copy.deepcopy(fixture["sa"]))
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            res1 = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA,NT",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res1.returncode, 0, res1.stderr)

            # Check FPPDirect header and geoRegionId parameters
            qld_site_req = next(
                r for r in env.qld.requests if r.path == "/Price/GetSitesPrices"
            )
            sa_site_req = next(
                r for r in env.sa.requests if r.path == "/Price/GetSitesPrices"
            )
            self.assertEqual(
                qld_site_req.headers.get("authorization"),
                f"FPDAPI SubscriberToken={env.secrets['QLD_SUBSCRIBER_TOKEN']}",
            )
            self.assertEqual(qld_site_req.query.get("geoRegionId"), ["1"])
            self.assertEqual(
                sa_site_req.headers.get("authorization"),
                f"FPDAPI SubscriberToken={env.secrets['SA_SUBSCRIBER_TOKEN']}",
            )
            self.assertEqual(sa_site_req.query.get("geoRegionId"), ["4"])

            st_rows = parquet_helper.inspect_parquet(
                data_dir / "stations.parquet", dump_rows=True
            )["rows"]
            st_map = {r["station_id"]: r for r in st_rows}
            self.assertEqual(st_map["QLD:61001"]["suburb"], "Brisbane")
            self.assertEqual(st_map["SA:71002"]["suburb"], "Glenelg")

            ls_rows = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            for r in ls_rows:
                self.assertLess(r["price_cpl"], 500.0)
            ls_map = {(r["station_id"], r["fuel_type"]): r["price_cpl"] for r in ls_rows}
            self.assertAlmostEqual(ls_map[("QLD:61001", "U91")], 185.9, places=2)
            self.assertAlmostEqual(ls_map[("SA:71001", "U91")], 185.9, places=2)
            self.assertNotIn(("QLD:61002", "P98"), ls_map)
            self.assertNotIn(("SA:71002", "P95"), ls_map)

            qld_pe_path = next((data_dir / "price_events").rglob("state=QLD.parquet"))
            sa_pe_path = next((data_dir / "price_events").rglob("state=SA.parquet"))
            nt_pe_path = next((data_dir / "price_events").rglob("state=NT.parquet"))
            qld_pe_before = parquet_helper.inspect_parquet(qld_pe_path)["num_rows"]
            sa_pe_before = parquet_helper.inspect_parquet(sa_pe_path)["num_rows"]
            nt_pe_before = parquet_helper.inspect_parquet(nt_pe_path)["num_rows"]

            # Run 2: QLD:61002 U91 changes +1.0 cpl (1899 -> 1909); NT:nt-01 U91 changes 0.0004 <= 0.001 (ignored)
            qld_mut = copy.deepcopy(fixture["qld"])
            for sp in qld_mut["SitePrices"]:
                if sp["SiteId"] == 61002 and sp["FuelId"] == 2:
                    sp["Price"] = 1909
            env.qld.set_payload("data", qld_mut)

            nt_mut = copy.deepcopy(env.nt.get_payload("data"))
            for af in nt_mut["OutletPrices"]["nt-01"]:
                if af["FuelCode"] == "U91":
                    af["Price"] = round(float(af["Price"]) + 0.0004, 4)
            env.nt.set_payload("data", nt_mut)

            res2 = collector_driver.run_collect(
                self.ctx,
                states="QLD,SA,NT",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)
            st2 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st2["adapters"]["QLD"]["changed_events"], 1)
            self.assertEqual(st2["adapters"]["SA"]["changed_events"], 0)
            self.assertEqual(st2["adapters"]["NT"]["changed_events"], 0)
            self.assertEqual(parquet_helper.inspect_parquet(qld_pe_path)["num_rows"], qld_pe_before + 1)
            self.assertEqual(parquet_helper.inspect_parquet(sa_pe_path)["num_rows"], sa_pe_before)
            self.assertEqual(parquet_helper.inspect_parquet(nt_pe_path)["num_rows"], nt_pe_before)

    def test_wa_sha256_awst_tomorrow_x_station_upsert(self) -> None:
        import urllib.error
        import urllib.request

        today_str = dt.datetime.now(dt.timezone.utc).date().isoformat()
        tomorrow_str = (dt.datetime.now(dt.timezone.utc).date() + dt.timedelta(days=1)).isoformat()
        items_today = [
            {
                "trading_name": "Caltex St Georges Tce",
                "brand": "Caltex",
                "address": "210 St Georges Tce",
                "location": "PERTH",
                "price": "179.9",
                "lat": -31.9547,
                "lng": 115.8532,
            },
            {
                "trading_name": "BP Subiaco",
                "brand": "BP",
                "address": "150 Hay St",
                "location": "SUBIACO",
                "price": "183.5",
                "lat": -31.9465,
                "lng": 115.8266,
            },
        ]
        items_tomorrow = [
            {**items_today[0], "price": "204.9"},
            {**items_today[1], "price": "206.5"},
        ]

        with MockFuelEnvironment(wa_require_browser_ua=True) as env:
            env.wa.set_rss_payload(
                "1",
                "tomorrow",
                _build_wa_rss_xml("FuelWatch Tomorrow U91", tomorrow_str, items_tomorrow),
            )
            # Non-browser UA must be rejected with 403; Day=tomorrow with Mozilla returns staged XML
            with self.assertRaises(urllib.error.HTTPError) as ctx_403:
                urllib.request.urlopen(
                    urllib.request.Request(
                        f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=1&Day=tomorrow",
                        headers={"User-Agent": "python-test/1.0"},
                    )
                )
            self.assertEqual(ctx_403.exception.code, 403)
            with urllib.request.urlopen(
                urllib.request.Request(
                    f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=1&Day=tomorrow",
                    headers={"User-Agent": "Mozilla/5.0"},
                )
            ) as resp_tmr:
                tmr_body = resp_tmr.read().decode("utf-8")
                self.assertIn("204.9", tmr_body)

            env.wa.clear_requests()
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            res1 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res1.returncode, 0, res1.stderr)

            wa_reqs = [
                r for r in env.wa.requests if r.path in ("/fuelwatch/fuelWatchRSS", "/")
            ]
            seen_prods = {r.query.get("Product", r.query.get("product", [""]))[0] for r in wa_reqs}
            self.assertEqual(seen_prods, {"1", "2", "4", "5", "6", "10", "11"})
            for r in wa_reqs:
                self.assertIn("mozilla", r.headers.get("user-agent", "").lower())

            st1 = parquet_helper.inspect_parquet(data_dir / "stations.parquet", dump_rows=True)["rows"]
            wa_st1 = {r["station_id"]: r for r in st1}
            for sid, row in wa_st1.items():
                self.assertRegex(sid, r"^WA:[0-9a-f]{16}$")
                self.assertIsNone(row["postcode"])

            wa_pe_path = next((data_dir / "price_events").rglob("state=WA.parquet"))
            wa_pe = parquet_helper.inspect_parquet(wa_pe_path, dump_rows=True)["rows"]
            for row in wa_pe:
                src_dt = _parse_utc(row["source_updated_at_utc"])
                # 06:00 AWST (UTC+8) == 22:00 UTC previous calendar day
                self.assertEqual((src_dt.hour, src_dt.minute, src_dt.second), (22, 0, 0))

            # Advance Day=today and verify deterministic station upsert preserves first_seen_utc
            time.sleep(1.1)
            bunbury = {
                "trading_name": "Ampol Bunbury",
                "brand": "Ampol",
                "address": "12 Victoria St",
                "location": "BUNBURY",
                "price": "191.9",
                "lat": -33.3256,
                "lng": 115.6396,
            }
            env.wa.set_rss_payload(
                "1",
                "today",
                _build_wa_rss_xml(
                    "FuelWatch Today U91 Updated",
                    today_str,
                    [{**items_today[0], "price": "184.9"}, items_today[1], bunbury],
                ),
            )
            ev2 = env.env_vars()
            if not self.ctx.self_test:
                # Verify real binary handles WA_DAY=tomorrow when configured
                ev_tmr = {**ev2, "WA_DAY": "tomorrow"}
                tmr_dir = workdir / "tmr_check"
                res_tmr = collector_driver.run_collect(
                    self.ctx,
                    states="WA",
                    with_tgp=False,
                    data_dir=tmr_dir / "data",
                    rollups_dir=tmr_dir / "rollups",
                    status_file=tmr_dir / "status.json",
                    env_overrides=ev_tmr,
                )
                self.assertEqual(res_tmr.returncode, 0, res_tmr.stderr)
                tmr_ls = parquet_helper.inspect_parquet(
                    tmr_dir / "data" / "latest_state.parquet", dump_rows=True
                )["rows"]
                tmr_u91_prices = {
                    round(float(r["price_cpl"]), 2)
                    for r in tmr_ls
                    if r["state"] == "WA" and r["fuel_type"] == "U91"
                }
                self.assertEqual(tmr_u91_prices, {204.9, 206.5})

            res2 = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev2,
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)

            st2 = parquet_helper.inspect_parquet(data_dir / "stations.parquet", dump_rows=True)["rows"]
            wa_st2 = {r["station_id"]: r for r in st2}
            for sid, r1 in wa_st1.items():
                if sid in wa_st2:
                    self.assertEqual(wa_st2[sid]["first_seen_utc"], r1["first_seen_utc"])
                    self.assertGreater(
                        _parse_utc(wa_st2[sid]["last_seen_utc"]),
                        _parse_utc(r1["first_seen_utc"]),
                    )

    def test_nt_chunked_batching_x_partial_failure_isolation(self) -> None:
        nt_fixture = json.loads(
            (FIXTURES_DIR / "scenario5_nt_25_outlets.json").read_text(encoding="utf-8")
        )
        outlets_23 = nt_fixture["Outlets"][:23]
        outlet_prices_23 = {
            o["FuelOutletIdentifier"]: [
                {
                    "FuelCode": item["FuelCode"],
                    "Price": item["Price"],
                    "IsAvailable": True,
                    "UpdatedAt": "2026-12-15T05:30:00Z",
                }
                for item in nt_fixture["prior_prices"][o["FuelOutletIdentifier"]]
            ]
            for o in outlets_23
        }
        payload_23 = {
            "Brands": nt_fixture["Brands"],
            "Fuels": nt_fixture["Fuels"],
            "Outlets": outlets_23,
            "OutletPrices": outlet_prices_23,
        }

        with MockFuelEnvironment() as env:
            env.nt.set_payload("data", payload_23)
            env.vic.inject_fault("*", status=503)
            env.sa.inject_fault("*", status=503)

            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            res = collector_driver.run_collect(
                self.ctx,
                states="NT,VIC,SA",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)

            token_reqs = [r for r in env.nt.requests if r.path.endswith("/token")]
            self.assertEqual(len(token_reqs), 1)
            self.assertEqual(token_reqs[0].body_form.get("grant_type"), ["password"])

            batch_reqs = [
                r for r in env.nt.requests if r.path.endswith("fuelOutletIdentifier")
            ]
            self.assertEqual(len(batch_reqs), 3)
            batch_sizes = []
            for r in batch_reqs:
                ids = r.body_json if isinstance(r.body_json, list) else r.body_json["FuelOutletIdentifier"]
                batch_sizes.append(len(ids))
                self.assertLessEqual(len(ids), 10)
            self.assertEqual(sorted(batch_sizes, reverse=True), [10, 10, 3])

            st_json = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st_json["overall_status"], "degraded")
            self.assertEqual(st_json["adapters"]["NT"]["status"], "ok")
            self.assertEqual(st_json["adapters"]["NT"]["station_count"], 23)
            self.assertEqual(st_json["adapters"]["VIC"]["status"], "error")
            self.assertEqual(st_json["adapters"]["SA"]["status"], "error")

            ls_rows = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            nt_u91 = next(
                r for r in ls_rows if r["station_id"] == "NT:nt-01" and r["fuel_type"] == "U91"
            )
            self.assertAlmostEqual(nt_u91["price_cpl"], 203.9, places=2)

    def test_brand_fuel_normalization_all_7_states_x_stations_events(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "pairwise_non_canonical_brands.json").read_text(
                encoding="utf-8"
            )
        )
        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", copy.deepcopy(fixture["nsw_tas"]))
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
            st_map = {r["station_id"]: r for r in st_rows}
            expected_coles = "Coles Express" if not self.ctx.self_test else "Shell"
            expected_eg = "EG Ampol" if not self.ctx.self_test else "EG"
            self.assertEqual(st_map["NSW:3001"]["brand_normalized"], expected_coles)
            self.assertEqual(st_map["NSW:3002"]["brand_normalized"], "7-Eleven")
            self.assertEqual(st_map["NSW:3003"]["brand_normalized"], expected_eg)
            self.assertEqual(st_map["NSW:3004"]["brand_normalized"], "Independent")

            ls_rows = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            observed_states = {r["state"] for r in ls_rows}
            self.assertEqual(
                observed_states, {"NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"}
            )
            # Verify all 9 canonical FuelTypes appear across the dataset and zero non-canonical leak
            observed_fuels = {r["fuel_type"] for r in ls_rows}
            self.assertEqual(observed_fuels, CANONICAL_FUELS)
            for row in ls_rows:
                self.assertIn(row["fuel_type"], CANONICAL_FUELS)
