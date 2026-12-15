"""Tier 1 Happy-Path E2E Tests for Feature 8: NT MyFuel NT Adapter."""

from __future__ import annotations

import json

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF08NtTier1(E2ETestCase):
    def test_f08_t1_nt_oauth_password_grant_and_bearer_auth(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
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
            tok_reqs = [r for r in env.nt.requests if r.path.endswith("/token")]
            self.assertGreaterEqual(len(tok_reqs), 1)
            self.assertEqual(tok_reqs[0].method, "POST")
            self.assertIsNotNone(tok_reqs[0].body_form)
            self.assertEqual(tok_reqs[0].body_form.get("grant_type"), ["password"])
            self.assertEqual(tok_reqs[0].body_form.get("username"), [env.secrets["NT_USERNAME"]])
            self.assertEqual(tok_reqs[0].body_form.get("password"), [env.secrets["NT_TOKEN"]])

            api_reqs = [r for r in env.nt.requests if not r.path.endswith("/token")]
            self.assertGreaterEqual(len(api_reqs), 3)
            for req in api_reqs:
                self.assertTrue(req.headers.get("authorization", "").startswith("Bearer "))

    def test_f08_t1_nt_15_outlets_chunked_into_2_requests(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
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
            price_reqs = [r for r in env.nt.requests if r.path.endswith("fuelOutletIdentifier")]
            self.assertEqual(len(price_reqs), 2)
            sizes = []
            seen_ids: list[str] = []
            for r in price_reqs:
                ids = r.body_json if isinstance(r.body_json, list) else r.body_json["FuelOutletIdentifier"]
                self.assertLessEqual(len(ids), 10)
                sizes.append(len(ids))
                seen_ids.extend(ids)
            self.assertEqual(sorted(sizes), [5, 10])
            self.assertEqual(len(set(seen_ids)), 15)

    def test_f08_t1_nt_25_outlets_chunked_into_3_requests(self) -> None:
        work = self.make_workdir()
        data_25 = h.load_t12_json("f08_nt_25_outlets.json")

        with MockFuelEnvironment() as env:
            env.nt.set_payload("data", data_25)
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
            price_reqs = [r for r in env.nt.requests if r.path.endswith("fuelOutletIdentifier")]
            self.assertEqual(len(price_reqs), 3)
            seen_ids: list[str] = []
            for r in price_reqs:
                ids = r.body_json if isinstance(r.body_json, list) else r.body_json["FuelOutletIdentifier"]
                self.assertLessEqual(len(ids), 10)
                seen_ids.extend(ids)
            self.assertEqual(len(set(seen_ids)), 25)

    def test_f08_t1_nt_direct_cpl_pricing_not_divided_by_10(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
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
        by_key = {(r["station_id"], r["fuel_type"]): r["price_cpl"] for r in ls_rows}
        self.assertAlmostEqual(by_key[("NT:nt-01", "U91")], 203.9, places=2)
        self.assertAlmostEqual(by_key[("NT:nt-01", "DL")], 212.9, places=2)

    def test_f08_t1_nt_adblue_and_all_supported_fuels(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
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
        fuels = {r["fuel_type"] for r in ls_rows}
        self.assertEqual(fuels, {"U91", "E10", "P95", "P98", "DL", "PDL", "LPG", "ADBLUE"})
        adblue = [r for r in ls_rows if r["station_id"] == "NT:nt-03" and r["fuel_type"] == "ADBLUE"][0]
        self.assertAlmostEqual(adblue["price_cpl"], 169.9, places=2)

    def test_f08_t1_nt_darwin_rollup_excludes_katherine_and_alice_springs(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="NT",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        darwin_path = work / "rollups" / "cities" / "darwin.json"
        self.assertTrue(validators.validate_rollup_json(darwin_path).ok)
        darwin = json.loads(darwin_path.read_text(encoding="utf-8"))
        u91 = [d for d in darwin["days"] if d["fuel_type"] == "U91"][0]
        # Only nt-01..nt-12 (0800..0839); Katherine nt-13 (214.9) & Alice Springs nt-14/15 (219.9/221.5) excluded
        self.assertEqual(u91["station_count"], 12)
        self.assertLess(u91["max_cpl"], 210.0)
