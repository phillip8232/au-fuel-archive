"""Tier 4 Scenarios 5-6: NT 25-outlet chunking + month-boundary rollover, 7-capital Chromium dashboard."""

from __future__ import annotations

import datetime as dt
import json
import time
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


class TestTier4PartitionDashboardScenarios(E2ETestCase):
    """Tier 4 scenarios for Hive month-boundary partition rollover and 7-capital dashboard."""

    def test_scenario_05_nt_25_outlets_chunking_and_month_rollover(self) -> None:
        fixture = json.loads(
            (FIXTURES_DIR / "scenario5_nt_25_outlets.json").read_text(encoding="utf-8")
        )
        now = dt.datetime.now(dt.timezone.utc)
        cur_year, cur_month = f"{now.year:04d}", f"{now.month:02d}"
        prev_dt = now.replace(day=1, hour=23, minute=0, second=0, microsecond=0) - dt.timedelta(days=1)
        prev_year, prev_month = f"{prev_dt.year:04d}", f"{prev_dt.month:02d}"
        prev_ts = prev_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

        workdir = self.make_workdir()
        data_dir = workdir / "data"
        rollups_dir = workdir / "rollups"
        status_file = workdir / "status.json"

        # Seed prior-month NT stations, latest_state, price_events, and tgp_daily
        st_rows = []
        for o in fixture["Outlets"]:
            st_rows.append(
                {
                    "station_id": f"NT:{o['FuelOutletIdentifier']}",
                    "state": "NT",
                    "brand_normalized": o["Brand"],
                    "brand_raw": o["Brand"],
                    "name": o["Name"],
                    "address": o["Address"],
                    "suburb": o["Suburb"],
                    "postcode": o["Postcode"],
                    "lat": float(o["Latitude"]),
                    "lng": float(o["Longitude"]),
                    "first_seen_utc": prev_ts,
                    "last_seen_utc": prev_ts,
                }
            )
        parquet_codec.write_parquet(
            data_dir / "stations.parquet", parquet_helper.STATIONS_SCHEMA, st_rows
        )

        prev_ev_rows = []
        prev_ls_rows = []
        for oid, items in fixture["prior_prices"].items():
            sid = f"NT:{oid}"
            for it in items:
                fuel_norm = "ADBLUE" if it["FuelCode"].upper() == "ADBLUE" else it["FuelCode"]
                prev_ev_rows.append(
                    {
                        "station_id": sid,
                        "state": "NT",
                        "fuel_type": fuel_norm,
                        "price_cpl": float(it["Price"]),
                        "recorded_at_utc": prev_ts,
                        "source_updated_at_utc": prev_ts,
                    }
                )
                prev_ls_rows.append(
                    {
                        "station_id": sid,
                        "state": "NT",
                        "fuel_type": fuel_norm,
                        "price_cpl": float(it["Price"]),
                        "source_updated_at_utc": prev_ts,
                        "last_seen_utc": prev_ts,
                    }
                )
        prev_pe_path = (
            data_dir / "price_events" / f"year={prev_year}" / f"month={prev_month}" / "state=NT.parquet"
        )
        parquet_codec.write_parquet(
            prev_pe_path, parquet_helper.PRICE_EVENTS_SCHEMA, prev_ev_rows
        )
        parquet_codec.write_parquet(
            data_dir / "latest_state.parquet", parquet_helper.LATEST_STATE_SCHEMA, prev_ls_rows
        )
        parquet_codec.write_parquet(
            data_dir / "tgp_daily.parquet",
            parquet_helper.TGP_DAILY_SCHEMA,
            [
                {
                    "date": prev_dt.date().isoformat(),
                    "terminal_city": "Darwin",
                    "fuel_type": "U91",
                    "tgp_cpl": 192.5,
                    "source": "AIP",
                },
                {
                    "date": prev_dt.date().isoformat(),
                    "terminal_city": "Darwin",
                    "fuel_type": "DL",
                    "tgp_cpl": 198.0,
                    "source": "AIP",
                },
            ],
        )

        # Current-month live NT payload: 25 outlets, steady DL unchanged, 10 U91 prices changed
        cur_src_ts = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        changed_u91 = fixture["changed_u91_outlets"]
        current_outlet_prices = {}
        for oid, items in fixture["prior_prices"].items():
            cur_list = []
            for it in items:
                price = float(it["Price"])
                if it["FuelCode"] == "U91" and oid in changed_u91:
                    price = float(changed_u91[oid])
                cur_list.append(
                    {
                        "FuelCode": it["FuelCode"],
                        "Price": price,
                        "IsAvailable": True,
                        "UpdatedAt": cur_src_ts,
                    }
                )
            current_outlet_prices[oid] = cur_list

        nt_payload = {
            "Brands": fixture["Brands"],
            "Fuels": fixture["Fuels"],
            "Outlets": fixture["Outlets"],
            "OutletPrices": current_outlet_prices,
        }

        with MockFuelEnvironment() as env:
            env.nt.set_payload("data", nt_payload)
            env.tgp.set_tgp_data(
                [now.date().isoformat()],
                {c: [193.5 if c == "Darwin" else 186.0] for c in ("Sydney", "Melbourne", "Brisbane", "Adelaide", "Darwin", "Perth", "Hobart")},
                {c: [198.5 if c == "Darwin" else 191.0] for c in ("Sydney", "Melbourne", "Brisbane", "Adelaide", "Darwin", "Perth", "Hobart")},
            )

            time.sleep(1.1)
            res = collector_driver.run_collect(
                self.ctx,
                states="NT",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res.returncode, 0, res.stderr)

            # Assert 3 POST batches of [10, 10, 5] (all <= 10)
            batch_reqs = [
                r for r in env.nt.requests if r.path.endswith("fuelOutletIdentifier")
            ]
            self.assertEqual(len(batch_reqs), 3)
            sizes = sorted(
                [
                    len(r.body_json if isinstance(r.body_json, list) else r.body_json["FuelOutletIdentifier"])
                    for r in batch_reqs
                ],
                reverse=True,
            )
            self.assertEqual(sizes, [10, 10, 5])

        # Prior month partition must remain untouched
        prev_after = parquet_helper.inspect_parquet(prev_pe_path)
        parquet_helper.assert_parquet_schema(
            prev_after, parquet_helper.PRICE_EVENTS_SCHEMA, require_zstd=True
        )
        self.assertEqual(prev_after["num_rows"], len(prev_ev_rows))

        # Current month partition contains ONLY the 10 changed U91 events (steady DL omitted)
        cur_pe_path = (
            data_dir / "price_events" / f"year={cur_year}" / f"month={cur_month}" / "state=NT.parquet"
        )
        self.assertTrue(cur_pe_path.is_file(), f"Missing current month partition: {cur_pe_path}")
        cur_after = parquet_helper.inspect_parquet(cur_pe_path, dump_rows=True)
        parquet_helper.assert_parquet_schema(
            cur_after, parquet_helper.PRICE_EVENTS_SCHEMA, require_zstd=True
        )
        self.assertEqual(cur_after["num_rows"], len(changed_u91))
        self.assertEqual({r["fuel_type"] for r in cur_after["rows"]}, {"U91"})

        st_after = parquet_helper.inspect_parquet(
            data_dir / "stations.parquet", dump_rows=True
        )["rows"]
        self.assertEqual(len(st_after), 25)
        for row in st_after:
            self.assertTrue(row["first_seen_utc"].startswith(f"{prev_year}-{prev_month}"))
            self.assertTrue(row["last_seen_utc"].startswith(f"{cur_year}-{cur_month}"))

        darwin_path = rollups_dir / "cities" / "darwin.json"
        self.assertTrue(validators.validate_rollup_json(darwin_path).ok)
        darwin = json.loads(darwin_path.read_text(encoding="utf-8"))
        dl_days = sorted(
            [d for d in darwin["days"] if d["fuel_type"] == "DL"],
            key=lambda x: x["date"],
        )
        self.assertEqual(
            [d["date"] for d in dl_days],
            [prev_dt.date().isoformat(), now.date().isoformat()],
        )
        for d in dl_days:
            self.assertEqual(d["station_count"], 18)  # 7 regional outlets excluded

        web_res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            rollups_dir,
            status_file,
            query_params={"city": "darwin", "fuel": "DL"},
            interactive=False,
        )
        self.assertTrue(web_res.ok, f"Dashboard error: {web_res.errors}")

    def test_scenario_06_full_7_capital_dashboard_interactive_render(self) -> None:
        with MockFuelEnvironment() as env:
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

        self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
        self.assertTrue(validators.validate_rollup_json(rollups_dir / "daily.json").ok)
        for slug in CITY_SLUGS:
            self.assertTrue(
                validators.validate_rollup_json(rollups_dir / "cities" / f"{slug}.json").ok
            )
        self.assertTrue(validators.validate_status_json(status_file).ok)

        web_res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            rollups_dir,
            status_file,
            interactive=True,
        )
        self.assertTrue(web_res.ok, f"7-capital interactive dashboard errors: {web_res.errors}")
        self.assertEqual(web_res.console_errors, [])
        self.assertEqual(web_res.page_errors, [])
        self.assertEqual(web_res.failed_requests, [])

        extracted = web_res.extracted_data
        self.assertTrue(extracted.get("hf_links"))
        matrix = extracted.get("matrix_checks", [])
        self.assertEqual(len(matrix), 21)
        for chk in matrix:
            self.assertTrue(chk.get("chart_present"), f"Missing chart for {chk}")

        # Deep-link render check for Brisbane Diesel
        deep_res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            rollups_dir,
            status_file,
            query_params={"city": "brisbane", "fuel": "DL"},
            interactive=False,
        )
        self.assertTrue(deep_res.ok, f"Brisbane DL deep-link error: {deep_res.errors}")
