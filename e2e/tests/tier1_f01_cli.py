"""Tier 1 Happy-Path E2E Tests for Feature 1: Workspace, Binary & CLI Interface."""

from __future__ import annotations

import json

from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF01CliTier1(E2ETestCase):
    def test_f01_t1_root_help_exits_zero_and_lists_subcommands(self) -> None:
        res = collector_driver.run_collector(self.ctx, ["--help"])
        self.assertEqual(res.returncode, 0, res.stderr)
        combined = res.stdout + "\n" + res.stderr
        for subcmd in ("collect", "rollup", "status", "smoke", "hf-pull", "hf-push"):
            self.assertIn(subcmd, combined)

    def test_f01_t1_subcommand_help_all_six_commands(self) -> None:
        for subcmd in ("collect", "rollup", "status", "smoke", "hf-pull", "hf-push"):
            with self.subTest(subcmd=subcmd):
                res = collector_driver.run_collector(self.ctx, [subcmd, "--help"])
                self.assertEqual(res.returncode, 0, f"{subcmd} --help failed: {res.stderr}")
                self.assertGreater(len(res.stdout.strip()), 0)

    def test_f01_t1_collect_valid_single_state_creates_outputs(self) -> None:
        work = self.make_workdir()
        data_dir = work / "data"
        rollups_dir = work / "rollups"
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            res = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertTrue((data_dir / "stations.parquet").is_file())
        self.assertTrue((data_dir / "latest_state.parquet").is_file())
        self.assertTrue(status_file.is_file())
        self.assertTrue((rollups_dir / "index.json").is_file())

        st_info = parquet_helper.inspect_parquet(
            data_dir / "stations.parquet", self_test=self.ctx.self_test
        )
        parquet_helper.assert_parquet_schema(st_info, parquet_helper.STATIONS_SCHEMA)
        self.assertGreater(st_info["num_rows"], 0)

    def test_f01_t1_rollup_valid_invocation_from_seeded_data(self) -> None:
        work = self.make_workdir()
        data_dir = work / "data"
        rollups_1 = work / "rollups_1"
        rollups_2 = work / "rollups_2"
        status_file = work / "status.json"

        with MockFuelEnvironment() as env:
            res_c = collector_driver.run_collect(
                self.ctx,
                states="NSW",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_1,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(res_c.returncode, 0, res_c.stderr)

        res_r = collector_driver.run_rollup(self.ctx, data_dir=data_dir, rollups_dir=rollups_2)
        self.assertEqual(res_r.returncode, 0, res_r.stderr)
        vr = validators.validate_rollup_json(rollups_2 / "index.json")
        self.assertTrue(vr.ok, vr.errors)

    def test_f01_t1_status_valid_invocation_with_threshold(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"
        status_file.write_text(
            json.dumps(
                {
                    "generated_at_utc": "2026-12-15T07:00:00Z",
                    "overall_status": "ok",
                    "adapters": {
                        "WA": {
                            "state": "WA",
                            "status": "ok",
                            "station_count": 3,
                            "price_count": 10,
                            "changed_events": 2,
                            "consecutive_failures": 0,
                            "last_success_utc": "2026-12-15T07:00:00Z",
                            "last_error": None,
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        res = collector_driver.run_status(self.ctx, status_file=status_file, fail_threshold=3)
        self.assertEqual(res.returncode, 0, res.stderr)

    def test_f01_t1_smoke_valid_invocation_wa_tgp(self) -> None:
        with MockFuelEnvironment() as env:
            res = collector_driver.run_smoke(
                self.ctx, states="WA,TGP", env_overrides=env.env_vars()
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertGreaterEqual(len(env.wa.requests), 7)
            self.assertGreaterEqual(len(env.tgp.requests), 1)
