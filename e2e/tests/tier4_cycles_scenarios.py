"""Tier 4 Scenario 1-4: Multi-day price cycles, Perth FuelWatch spike, hybrid schedules, outage recovery."""

from __future__ import annotations

import copy
import datetime as dt
import json
import time
import urllib.request
from pathlib import Path

from e2e.lib import collector_driver, parquet_codec, parquet_helper, validators, web_harness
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


class TestTier4CyclesScenarios(E2ETestCase):
    """Tier 4 real-world multi-day cycle, hybrid scheduling, and outage scenarios."""

    def test_scenario_01_14_day_sydney_melbourne_u91_cycle_and_tgp_compression(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "scenario1_14day_cycle.json").read_text(encoding="utf-8")
        )
        now = dt.datetime.now(dt.timezone.utc)
        today = now.date()
        schedule = fixture["schedule"]
        day0_dt = (now + dt.timedelta(days=schedule[0]["day_offset"])).replace(
            hour=4, minute=0, second=0, microsecond=0
        )
        day12_dt = (now + dt.timedelta(days=schedule[-2]["day_offset"])).replace(
            hour=4, minute=0, second=0, microsecond=0
        )

        workdir = self.make_workdir()
        data_dir = workdir / "data"
        rollups_dir = workdir / "rollups"
        status_file = workdir / "status.json"

        # Seed stations.parquet (3 NSW incl Braddon ACT + 3 VIC incl Geelong)
        stations_rows = []
        for st in fixture["nsw_stations"]:
            sub = "Braddon" if st["code"] == "1003" else ("Sydney" if st["code"] == "1001" else "Parramatta")
            pc = "2612" if st["code"] == "1003" else ("2000" if st["code"] == "1001" else "2150")
            stations_rows.append(
                {
                    "station_id": f"NSW:{st['code']}",
                    "state": "NSW",
                    "brand_normalized": st["brand"],
                    "brand_raw": st["brand"],
                    "name": st["name"],
                    "address": st["address"],
                    "suburb": sub,
                    "postcode": pc,
                    "lat": st["location"]["latitude"],
                    "lng": st["location"]["longitude"],
                    "first_seen_utc": day0_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                    "last_seen_utc": day12_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                }
            )
        for st in fixture["vic_stations"]:
            brand = "Shell" if st["brandId"] == "SHELL" else ("BP" if st["brandId"] == "BP" else "7-Eleven")
            sub = "Melbourne" if st["id"] == "vic-st-01" else ("Ballarat" if st["id"] == "vic-st-02" else "Richmond")
            pc = "3000" if st["id"] == "vic-st-01" else ("3350" if st["id"] == "vic-st-02" else "3121")
            stations_rows.append(
                {
                    "station_id": f"VIC:{st['id']}",
                    "state": "VIC",
                    "brand_normalized": brand,
                    "brand_raw": brand,
                    "name": st["name"],
                    "address": st["address"],
                    "suburb": sub,
                    "postcode": pc,
                    "lat": st["location"]["latitude"],
                    "lng": st["location"]["longitude"],
                    "first_seen_utc": day0_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                    "last_seen_utc": day12_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                }
            )
        parquet_codec.write_parquet(
            data_dir / "stations.parquet", parquet_helper.STATIONS_SCHEMA, stations_rows
        )

        # Seed Days 0..12 price_events partitioned by (year, month, state) + latest_state + tgp_daily
        ev_by_part: dict[tuple[str, str, str], list[dict]] = {}
        latest_rows: list[dict] = []
        tgp_rows: list[dict] = []

        for idx, entry in enumerate(schedule[:-1]):
            d = today + dt.timedelta(days=entry["day_offset"])
            rec_ts = dt.datetime.combine(d, dt.time(4, 0), tzinfo=dt.timezone.utc)
            rec_str = rec_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            part_ym = (f"{d.year:04d}", f"{d.month:02d}")

            nsw_pairs = [
                ("NSW:1001", entry["sydney_u91"][0]),
                ("NSW:1002", entry["sydney_u91"][1]),
                ("NSW:1003", entry["act_u91"]),
            ]
            for sid, price in nsw_pairs:
                ev_by_part.setdefault((*part_ym, "NSW"), []).append(
                    {
                        "station_id": sid,
                        "state": "NSW",
                        "fuel_type": "U91",
                        "price_cpl": float(price),
                        "recorded_at_utc": rec_str,
                        "source_updated_at_utc": rec_str,
                    }
                )

            vic_pairs = [
                ("VIC:vic-st-01", entry["melb_u91"][0]),
                ("VIC:vic-st-03", entry["melb_u91"][1]),
                ("VIC:vic-st-02", entry["geelong_u91"]),
            ]
            for sid, price in vic_pairs:
                ev_by_part.setdefault((*part_ym, "VIC"), []).append(
                    {
                        "station_id": sid,
                        "state": "VIC",
                        "fuel_type": "U91",
                        "price_cpl": float(price),
                        "recorded_at_utc": rec_str,
                        "source_updated_at_utc": rec_str,
                    }
                )

            tgp_rows.extend(
                [
                    {
                        "date": d.isoformat(),
                        "terminal_city": "Sydney",
                        "fuel_type": "U91",
                        "tgp_cpl": float(entry["sydney_tgp"]),
                        "source": "AIP",
                    },
                    {
                        "date": d.isoformat(),
                        "terminal_city": "Melbourne",
                        "fuel_type": "U91",
                        "tgp_cpl": float(entry["melb_tgp"]),
                        "source": "AIP",
                    },
                ]
            )

            if idx == len(schedule) - 2:
                for sid, price in nsw_pairs:
                    latest_rows.append(
                        {
                            "station_id": sid,
                            "state": "NSW",
                            "fuel_type": "U91",
                            "price_cpl": float(price),
                            "source_updated_at_utc": rec_str,
                            "last_seen_utc": rec_str,
                        }
                    )
                for sid, price in vic_pairs:
                    latest_rows.append(
                        {
                            "station_id": sid,
                            "state": "VIC",
                            "fuel_type": "U91",
                            "price_cpl": float(price),
                            "source_updated_at_utc": rec_str,
                            "last_seen_utc": rec_str,
                        }
                    )

        for (yr, mo, st_code), rows in ev_by_part.items():
            parquet_codec.write_parquet(
                data_dir / "price_events" / f"year={yr}" / f"month={mo}" / f"state={st_code}.parquet",
                parquet_helper.PRICE_EVENTS_SCHEMA,
                rows,
            )
        parquet_codec.write_parquet(
            data_dir / "latest_state.parquet", parquet_helper.LATEST_STATE_SCHEMA, latest_rows
        )
        parquet_codec.write_parquet(
            data_dir / "tgp_daily.parquet", parquet_helper.TGP_DAILY_SCHEMA, tgp_rows
        )

        # Configure Day 14 (today) compressed live payloads on mock servers
        day14 = schedule[-1]
        nsw_ts = now.strftime("%d/%m/%Y %H:%M:%S")
        vic_ts = (now - dt.timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ")
        nsw_payload = {
            "stations": fixture["nsw_stations"],
            "prices": [
                {"stationcode": "1001", "fueltype": "U91", "price": day14["sydney_u91"][0], "lastupdated": nsw_ts},
                {"stationcode": "1002", "fueltype": "U91", "price": day14["sydney_u91"][1], "lastupdated": nsw_ts},
                {"stationcode": "1003", "fueltype": "U91", "price": day14["act_u91"], "lastupdated": nsw_ts},
            ],
        }
        vic_ref = {
            "stations": fixture["vic_stations"],
            "brands": [
                {"id": "SHELL", "name": "Shell"},
                {"id": "BP", "name": "BP"},
                {"id": "711", "name": "7-Eleven"},
            ],
        }
        vic_prices = {
            "fuelPriceDetails": [
                {
                    "fuelStation": fixture["vic_stations"][0],
                    "fuelPrices": [{"fuelType": "U91", "price": day14["melb_u91"][0], "isAvailable": True, "updatedAt": vic_ts}],
                },
                {
                    "fuelStation": fixture["vic_stations"][1],
                    "fuelPrices": [{"fuelType": "U91", "price": day14["geelong_u91"], "isAvailable": True, "updatedAt": vic_ts}],
                },
                {
                    "fuelStation": fixture["vic_stations"][2],
                    "fuelPrices": [{"fuelType": "U91", "price": day14["melb_u91"][1], "isAvailable": True, "updatedAt": vic_ts}],
                },
            ]
        }

        with MockFuelEnvironment() as env:
            env.nsw.set_payload("prices", nsw_payload)
            env.vic.set_payload("ref", vic_ref)
            env.vic.set_payload("prices", vic_prices)
            env.tgp.set_tgp_data(
                [today.isoformat()],
                {
                    "Sydney": [day14["sydney_tgp"]],
                    "Melbourne": [day14["melb_tgp"]],
                    "Brisbane": [188.0],
                    "Adelaide": [186.5],
                    "Darwin": [194.0],
                    "Perth": [187.0],
                    "Hobart": [192.5],
                },
                {
                    "Sydney": [193.0],
                    "Melbourne": [191.5],
                    "Brisbane": [194.0],
                    "Adelaide": [192.0],
                    "Darwin": [199.5],
                    "Perth": [192.5],
                    "Hobart": [197.5],
                },
            )

            res1 = collector_driver.run_collect(
                self.ctx,
                states="NSW,VIC",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res1.returncode, 0, res1.stderr)
            st1 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st1["overall_status"], "ok")
            self.assertGreater(st1["adapters"]["NSW"]["changed_events"], 0)
            self.assertGreater(st1["adapters"]["VIC"]["changed_events"], 0)

            # Unchanged rerun -> 0 changed_events
            res2 = collector_driver.run_collect(
                self.ctx,
                states="NSW,VIC",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res2.returncode, 0, res2.stderr)
            st2 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st2["adapters"]["NSW"]["changed_events"], 0)
            self.assertEqual(st2["adapters"]["VIC"]["changed_events"], 0)

        self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
        for slug in ("sydney", "melbourne"):
            cpath = rollups_dir / "cities" / f"{slug}.json"
            self.assertTrue(validators.validate_rollup_json(cpath).ok)
            cdata = json.loads(cpath.read_text(encoding="utf-8"))
            u91_days = sorted(
                [d for d in cdata["days"] if d["fuel_type"] == "U91"],
                key=lambda x: x["date"],
            )
            self.assertEqual(len(u91_days), 14)
            for d in u91_days:
                self.assertEqual(d["station_count"], 2)
            # Margin compression: Day 0 margin > Day 14 margin
            self.assertGreater(
                u91_days[0]["margin_median_cpl"], u91_days[-1]["margin_median_cpl"]
            )

        web_res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            rollups_dir,
            status_file,
            query_params={"city": "sydney", "fuel": "U91"},
            interactive=False,
        )
        self.assertTrue(web_res.ok, f"Dashboard error: {web_res.errors}")

    def test_scenario_02_perth_weekly_fuelwatch_spike_awst_and_tgp(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "scenario2_perth_spike.json").read_text(encoding="utf-8")
        )
        now_date = dt.datetime.now(dt.timezone.utc).date()
        tue_str = (now_date - dt.timedelta(days=1)).isoformat()
        wed_str = now_date.isoformat()

        def _stage_day(wa_srv, day_param: str, date_str: str, prices_map: dict[str, list[float]]) -> None:
            for prod_id, prices in prices_map.items():
                items = [
                    {**st, "price": f"{p:.1f}"}
                    for st, p in zip(fixture["stations"], prices)
                ]
                wa_srv.set_rss_payload(
                    prod_id,
                    day_param,
                    _build_wa_rss_xml(f"FuelWatch Product {prod_id}", date_str, items),
                )

        with MockFuelEnvironment(wa_require_browser_ua=True) as env:
            _stage_day(env.wa, "today", tue_str, fixture["trough_prices"])
            _stage_day(env.wa, "tomorrow", wed_str, fixture["spike_prices"])
            env.tgp.set_tgp_data(
                [wed_str],
                {c: [fixture["perth_tgp"]["U91"]] for c in ("Sydney", "Melbourne", "Brisbane", "Adelaide", "Darwin", "Perth", "Hobart")},
                {c: [fixture["perth_tgp"]["DL"]] for c in ("Sydney", "Melbourne", "Brisbane", "Adelaide", "Darwin", "Perth", "Hobart")},
            )

            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            # 1. Tue trough collection
            res_tue = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res_tue.returncode, 0, res_tue.stderr)

            st_tue = parquet_helper.inspect_parquet(
                data_dir / "stations.parquet", dump_rows=True
            )["rows"]
            self.assertEqual(len(st_tue), 4)
            tue_by_id = {r["station_id"]: r for r in st_tue}
            for sid in tue_by_id:
                self.assertRegex(sid, r"^WA:[0-9a-f]{16}$")

            perth_tue = json.loads(
                (rollups_dir / "cities" / "perth.json").read_text(encoding="utf-8")
            )
            tue_u91 = [d for d in perth_tue["days"] if d["fuel_type"] == "U91"][-1]
            self.assertEqual(tue_u91["station_count"], 3)  # Bunbury excluded
            self.assertLess(tue_u91["margin_median_cpl"], 0.0)

            # 2. Verify Day=tomorrow HTTP feed returns Wed spike while Day=today holds Tue trough
            with urllib.request.urlopen(
                urllib.request.Request(
                    f"{env.wa.url}/fuelwatch/fuelWatchRSS?Product=1&Day=tomorrow",
                    headers={"User-Agent": "Mozilla/5.0"},
                )
            ) as resp_tmr:
                self.assertIn("207.9", resp_tmr.read().decode("utf-8"))

            # 3. Advance Day=today to Wed spike after 1.1s and run WA collect
            time.sleep(1.1)
            _stage_day(env.wa, "today", wed_str, fixture["spike_prices"])
            res_wed = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res_wed.returncode, 0, res_wed.stderr)

            st_wed = parquet_helper.inspect_parquet(
                data_dir / "stations.parquet", dump_rows=True
            )["rows"]
            self.assertEqual(len(st_wed), 4)
            wed_by_id = {r["station_id"]: r for r in st_wed}
            self.assertEqual(set(wed_by_id.keys()), set(tue_by_id.keys()))
            for sid, r_tue in tue_by_id.items():
                r_wed = wed_by_id[sid]
                self.assertEqual(r_wed["first_seen_utc"], r_tue["first_seen_utc"])
                self.assertGreater(
                    _parse_utc(r_wed["last_seen_utc"]),
                    _parse_utc(r_tue["first_seen_utc"]),
                )

            wa_pe_path = next((data_dir / "price_events").rglob("state=WA.parquet"))
            wa_pe_rows = parquet_helper.inspect_parquet(wa_pe_path, dump_rows=True)["rows"]
            for row in wa_pe_rows:
                src_dt = _parse_utc(row["source_updated_at_utc"])
                self.assertEqual((src_dt.hour, src_dt.minute, src_dt.second), (22, 0, 0))

            perth_wed_path = rollups_dir / "cities" / "perth.json"
            self.assertTrue(validators.validate_rollup_json(perth_wed_path).ok)
            perth_wed = json.loads(perth_wed_path.read_text(encoding="utf-8"))
            wed_u91 = [d for d in perth_wed["days"] if d["fuel_type"] == "U91"][-1]
            self.assertEqual(wed_u91["station_count"], 3)
            self.assertGreaterEqual(wed_u91["median_cpl"] - tue_u91["median_cpl"], 30.0)
            self.assertGreater(wed_u91["margin_median_cpl"], 0.0)

            web_res = web_harness.verify_dashboard(
                self.ctx.effective_web_dir(),
                rollups_dir,
                status_file,
                query_params={"city": "perth", "fuel": "U91"},
                interactive=False,
            )
            self.assertTrue(web_res.ok, f"Dashboard error: {web_res.errors}")

    def test_scenario_03_hybrid_schedule_live_and_daily_interleaved(self) -> None:
        with MockFuelEnvironment() as env:
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"
            ev = env.env_vars()

            # 1. LIVE run (NSW, TAS, QLD, SA, NT) without TGP
            r1 = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            st1 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st1["overall_status"], "ok")
            for s in ("NSW", "TAS", "QLD", "SA", "NT"):
                self.assertEqual(st1["adapters"][s]["status"], "ok")
            ls1 = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            self.assertEqual({r["state"] for r in ls1}, {"NSW", "TAS", "QLD", "SA", "NT"})

            # 2. DAILY run (WA, VIC) + TGP -> live states marked "skipped", latest_state has all 7
            r2 = collector_driver.run_collect(
                self.ctx,
                states="DAILY",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)
            st2 = json.loads(status_file.read_text(encoding="utf-8"))
            for s in ("WA", "VIC", "TGP"):
                self.assertEqual(st2["adapters"][s]["status"], "ok")
            for s in ("NSW", "TAS", "QLD", "SA", "NT"):
                self.assertEqual(st2["adapters"][s]["status"], "skipped")
            ls2 = parquet_helper.inspect_parquet(
                data_dir / "latest_state.parquet", dump_rows=True
            )["rows"]
            self.assertEqual(
                {r["state"] for r in ls2},
                {"NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"},
            )
            self.assertEqual(
                parquet_helper.inspect_parquet(data_dir / "tgp_daily.parquet")["num_rows"],
                70,
            )

            # 3. LIVE run with mutated NSW & SA prices -> only NSW & SA record changes
            nsw_mut = copy.deepcopy(env.nsw.get_payload("prices"))
            for pr in nsw_mut["prices"]:
                if str(pr["stationcode"]) == "1001" and pr["fueltype"] == "U91":
                    pr["price"] = float(pr["price"]) + 1.5
                    break
            env.nsw.set_payload("prices", nsw_mut)

            sa_mut = copy.deepcopy(env.sa.get_payload("data"))
            sa_mut["SitePrices"][0]["Price"] = int(sa_mut["SitePrices"][0]["Price"]) + 20
            env.sa.set_payload("data", sa_mut)

            r3 = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r3.returncode, 0, r3.stderr)
            st3 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st3["adapters"]["NSW"]["changed_events"], 1)
            self.assertEqual(st3["adapters"]["SA"]["changed_events"], 1)
            for s in ("TAS", "QLD", "NT"):
                self.assertEqual(st3["adapters"][s]["changed_events"], 0)
            for s in ("WA", "VIC", "TGP"):
                self.assertEqual(st3["adapters"][s]["status"], "skipped")

            # 4. Unchanged LIVE rerun -> 0 changes across all 5 live states
            r4 = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r4.returncode, 0, r4.stderr)
            st4 = json.loads(status_file.read_text(encoding="utf-8"))
            for s in ("NSW", "TAS", "QLD", "SA", "NT"):
                self.assertEqual(st4["adapters"][s]["changed_events"], 0)

            # 5. DAILY --with-tgp with VIC DSL +2.5 cpl
            vic_mut = copy.deepcopy(env.vic.get_payload("prices"))
            for fp in vic_mut["fuelPriceDetails"][0]["fuelPrices"]:
                if fp["fuelType"] == "DSL":
                    fp["price"] = float(fp["price"]) + 2.5
                    break
            env.vic.set_payload("prices", vic_mut)

            r5 = collector_driver.run_collect(
                self.ctx,
                states="DAILY",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r5.returncode, 0, r5.stderr)
            st5 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st5["adapters"]["VIC"]["changed_events"], 1)
            self.assertEqual(st5["adapters"]["WA"]["changed_events"], 0)
            self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
            for slug in CITY_SLUGS:
                self.assertTrue(
                    validators.validate_rollup_json(rollups_dir / "cities" / f"{slug}.json").ok
                )

    def test_scenario_04_multi_day_partial_outage_and_recovery(self) -> None:
        with MockFuelEnvironment() as env:
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"
            ev = env.env_vars()

            # 1. Seed initial ALL --with-tgp
            r0 = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r0.returncode, 0, r0.stderr)
            qld_ls_before = [
                r
                for r in parquet_helper.inspect_parquet(
                    data_dir / "latest_state.parquet", dump_rows=True
                )["rows"]
                if r["state"] == "QLD"
            ]
            self.assertGreater(len(qld_ls_before), 0)

            # 2. Persistent QLD 503 outage
            env.qld.inject_fault("*", status=503)

            # LIVE #1 & #2 -> degraded, consecutive_failures 1 then 2, threshold 3 still ok
            for expected in (1, 2):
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
                st = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual(st["overall_status"], "degraded")
                self.assertEqual(st["adapters"]["QLD"]["consecutive_failures"], expected)
            self.assertEqual(
                collector_driver.run_status(
                    self.ctx, status_file=status_file, fail_threshold=3
                ).returncode,
                0,
            )

            # Interleaved DAILY --with-tgp preserves QLD skipped + consecutive_failures=2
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
            st_d = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st_d["overall_status"], "ok")
            self.assertEqual(st_d["adapters"]["QLD"]["status"], "skipped")
            self.assertEqual(st_d["adapters"]["QLD"]["consecutive_failures"], 2)
            self.assertEqual(
                collector_driver.run_status(
                    self.ctx, status_file=status_file, fail_threshold=3
                ).returncode,
                0,
            )

            # LIVE #3 -> consecutive_failures == 3 -> status --fail-threshold 3 exits non-zero
            r3 = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r3.returncode, 0, r3.stderr)
            st3 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st3["overall_status"], "degraded")
            self.assertEqual(st3["adapters"]["QLD"]["consecutive_failures"], 3)
            self.assertTrue(st3["adapters"]["QLD"]["last_error"])

            qld_ls_during = [
                r
                for r in parquet_helper.inspect_parquet(
                    data_dir / "latest_state.parquet", dump_rows=True
                )["rows"]
                if r["state"] == "QLD"
            ]
            self.assertEqual(len(qld_ls_during), len(qld_ls_before))

            self.assertNotEqual(
                collector_driver.run_status(
                    self.ctx, status_file=status_file, fail_threshold=3
                ).returncode,
                0,
            )

            # Recovery: clear QLD fault, LIVE #4 resets consecutive_failures to 0
            env.qld.clear_faults()
            r4 = collector_driver.run_collect(
                self.ctx,
                states="LIVE",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(r4.returncode, 0, r4.stderr)
            self.assertTrue(validators.validate_status_json(status_file).ok)
            st4 = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st4["overall_status"], "ok")
            self.assertEqual(st4["adapters"]["QLD"]["status"], "ok")
            self.assertEqual(st4["adapters"]["QLD"]["consecutive_failures"], 0)
            self.assertIsNone(st4["adapters"]["QLD"]["last_error"])
            self.assertEqual(
                collector_driver.run_status(
                    self.ctx, status_file=status_file, fail_threshold=3
                ).returncode,
                0,
            )
