"""Tier 2 Boundary & Negative E2E Tests for Feature 8: NT MyFuel NT Adapter."""

from __future__ import annotations

import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF08NtTier2(E2ETestCase):
    def test_f08_t2_nt_oauth_400_invalid_grant_isolated(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            bad_env = env.env_vars()
            bad_env["NT_TOKEN"] = "wrong-password"
            res = collector_driver.run_collect(
                self.ctx,
                states="NT,NSW",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=bad_env,
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["overall_status"], "degraded")
        self.assertEqual(st["adapters"]["NT"]["status"], "error")
        self.assertEqual(st["adapters"]["NSW"]["status"], "ok")

    def test_f08_t2_nt_is_available_false_filtered_out(self) -> None:
        work = self.make_workdir()
        nt_data = h.load_base_json("nt_data.json")
        nt_data["Outlets"] = nt_data["Outlets"][:1]
        nt_data["OutletPrices"] = {
            "nt-01": [
                {"FuelCode": "U91", "Price": 203.9, "IsAvailable": False, "UpdatedAt": "2026-12-15T05:30:00Z"},
                {"FuelCode": "DL", "Price": 212.9, "IsAvailable": True, "UpdatedAt": "2026-12-15T05:30:00Z"},
            ]
        }

        with MockFuelEnvironment() as env:
            env.nt.set_payload("data", nt_data)
            res = collector_driver.run_collect(
                self.ctx,
                states="NT",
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
        keys = {(r["station_id"], r["fuel_type"]) for r in ls_rows}
        self.assertNotIn(("NT:nt-01", "U91"), keys)
        self.assertIn(("NT:nt-01", "DL"), keys)

    def test_f08_t2_nt_missing_updated_at_fallback_handled_cleanly(self) -> None:
        work = self.make_workdir()
        nt_data = h.load_base_json("nt_data.json")
        nt_data["Outlets"] = nt_data["Outlets"][:1]
        nt_data["OutletPrices"] = {
            "nt-01": [
                {"FuelCode": "U91", "Price": 203.9, "IsAvailable": True},
            ]
        }

        with MockFuelEnvironment() as env:
            env.nt.set_payload("data", nt_data)
            res = collector_driver.run_collect(
                self.ctx,
                states="NT",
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
        self.assertEqual(len(ls_rows), 1)
        row = ls_rows[0]
        self.assertAlmostEqual(row["price_cpl"], 203.9, places=2)
        # Dual-mode invariant: either None or UTC timestamp fallback matching recorded_at_utc
        self.assertTrue(
            row["source_updated_at_utc"] is None
            or str(row["source_updated_at_utc"]).endswith("Z")
        )

    def test_f08_t2_nt_exact_boundary_10_and_11_outlets_chunking(self) -> None:
        base_25 = h.load_t12_json("f08_nt_25_outlets.json")

        for count, expected_reqs, expected_sizes in (
            (10, 1, [10]),
            (11, 2, [1, 10]),
        ):
            with self.subTest(outlets=count):
                work = self.make_workdir()
                payload = h.clone_json(base_25)
                payload["Outlets"] = payload["Outlets"][:count]
                keep_ids = {o["FuelOutletIdentifier"] for o in payload["Outlets"]}
                payload["OutletPrices"] = {
                    k: v for k, v in payload["OutletPrices"].items() if k in keep_ids
                }

                with MockFuelEnvironment() as env:
                    env.nt.set_payload("data", payload)
                    res = collector_driver.run_collect(
                        self.ctx,
                        states="NT",
                        with_tgp=False,
                        data_dir=work / "data",
                        rollups_dir=work / "rollups",
                        status_file=work / "status.json",
                        env_overrides=env.env_vars(),
                    )
                    self.assertEqual(res.returncode, 0, res.stderr)
                    price_reqs = [
                        r for r in env.nt.requests if r.path.endswith("fuelOutletIdentifier")
                    ]
                    self.assertEqual(len(price_reqs), expected_reqs)
                    sizes = sorted(
                        len(r.body_json if isinstance(r.body_json, list) else r.body_json["FuelOutletIdentifier"])
                        for r in price_reqs
                    )
                    self.assertEqual(sizes, expected_sizes)

    def test_f08_t2_nt_empty_outlets_list_exits_cleanly(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"
        nt_data = h.load_base_json("nt_data.json")
        nt_data["Outlets"] = []
        nt_data["OutletPrices"] = {}

        with MockFuelEnvironment() as env:
            env.nt.set_payload("data", nt_data)
            res = collector_driver.run_collect(
                self.ctx,
                states="NT",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        st = json.loads(status_file.read_text(encoding="utf-8"))
        self.assertEqual(st["adapters"]["NT"]["status"], "ok")
        self.assertEqual(st["adapters"]["NT"]["station_count"], 0)
        self.assertEqual(st["adapters"]["NT"]["price_count"], 0)

    def test_f08_t2_nt_price_endpoint_401_and_truncated_json_isolated(self) -> None:
        for fault_kwargs in (
            {"status": 401},
            {"status": 200, "malformed": "truncated_json"},
        ):
            with self.subTest(fault=fault_kwargs):
                work = self.make_workdir()
                status_file = work / "status.json"
                with MockFuelEnvironment() as env:
                    env.nt.inject_fault("*getFuelPrice*", **fault_kwargs)
                    res = collector_driver.run_collect(
                        self.ctx,
                        states="NT,SA",
                        with_tgp=False,
                        data_dir=work / "data",
                        rollups_dir=work / "rollups",
                        status_file=status_file,
                        env_overrides=env.env_vars(),
                    )
                self.assertEqual(res.returncode, 0, res.stderr)
                st = json.loads(status_file.read_text(encoding="utf-8"))
                self.assertEqual(st["overall_status"], "degraded")
                self.assertEqual(st["adapters"]["NT"]["status"], "error")
                self.assertEqual(st["adapters"]["SA"]["status"], "ok")
