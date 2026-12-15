"""Tier 2 Boundary & Negative E2E Tests for Feature 1: Workspace, Binary & CLI Interface."""

from __future__ import annotations

import os
from pathlib import Path

from e2e.lib import collector_driver
from e2e.lib.collector_driver import E2EContext
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF01CliTier2(E2ETestCase):
    def test_f01_t2_missing_binary_path_raises_file_not_found(self) -> None:
        bad_ctx = E2EContext(
            self_test=False,
            collector_bin=Path("/nonexistent/au-fuel-collector-missing"),
            repo_root=self.ctx.repo_root,
        )
        with self.assertRaises(FileNotFoundError):
            collector_driver.run_collector(bad_ctx, ["--help"])

    def test_f01_t2_unknown_subcommand_exits_nonzero(self) -> None:
        res = collector_driver.run_collector(self.ctx, ["bogus-subcommand"])
        self.assertNotEqual(res.returncode, 0)
        self.assertGreater(len(res.stderr.strip()), 0)

    def test_f01_t2_status_missing_status_file_exits_nonzero(self) -> None:
        work = self.make_workdir()
        res = collector_driver.run_status(self.ctx, status_file=work / "does_not_exist.json")
        self.assertNotEqual(res.returncode, 0)

    def test_f01_t2_status_non_integer_fail_threshold_exits_nonzero(self) -> None:
        work = self.make_workdir()
        sf = work / "status.json"
        sf.write_text('{"generated_at_utc":"2026-12-15T07:00:00Z","overall_status":"ok","adapters":{}}', encoding="utf-8")
        res = collector_driver.run_collector(
            self.ctx, ["status", "--status-file", str(sf), "--fail-threshold", "not_an_int"]
        )
        self.assertNotEqual(res.returncode, 0)

    def test_f01_t2_collect_invalid_states_and_unknown_flag_exit_nonzero(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            res_bad_state = collector_driver.run_collect(
                self.ctx,
                states="INVALID_STATE",
                with_tgp=False,
                data_dir=work / "d1",
                rollups_dir=work / "r1",
                status_file=work / "s1.json",
                env_overrides=env.env_vars(),
            )
            self.assertNotEqual(
                res_bad_state.returncode,
                0,
                "collect --states INVALID_STATE must exit non-zero",
            )

            res_empty = collector_driver.run_collect(
                self.ctx,
                states="",
                with_tgp=False,
                data_dir=work / "d2",
                rollups_dir=work / "r2",
                status_file=work / "s2.json",
                env_overrides=env.env_vars(),
            )
            self.assertNotEqual(
                res_empty.returncode,
                0,
                "collect --states '' must exit non-zero",
            )

        res_flag = collector_driver.run_collector(
            self.ctx, ["collect", "--unknown-flag-xyz"]
        )
        self.assertNotEqual(res_flag.returncode, 0)

    def test_f01_t2_ambient_env_sanitization_blocks_leaked_urls(self) -> None:
        tracked_keys = (
            "AU_FUEL_TGP_URL",
            "AU_FUEL_NSW_BASE_URL",
            "NSW_FUEL_API_KEY",
            "NSW_FUEL_API_SECRET",
            "NSW_API_KEY",
            "NSW_API_SECRET",
        )
        old_vals = {k: os.environ.get(k) for k in tracked_keys}
        try:
            with MockFuelEnvironment() as env:
                mock_env = env.env_vars()
                os.environ["AU_FUEL_TGP_URL"] = mock_env["AU_FUEL_TGP_URL"]
                os.environ["AU_FUEL_NSW_BASE_URL"] = mock_env["AU_FUEL_NSW_BASE_URL"]
                os.environ["NSW_FUEL_API_KEY"] = mock_env["NSW_FUEL_API_KEY"]
                os.environ["NSW_FUEL_API_SECRET"] = mock_env["NSW_FUEL_API_SECRET"]
                os.environ["NSW_API_KEY"] = mock_env["NSW_API_KEY"]
                os.environ["NSW_API_SECRET"] = mock_env["NSW_API_SECRET"]

                # NSW requires credentials, so stripping ambient env must fail
                # deterministically even when live internet is available, and must
                # never contact the leaked mock server URL.
                work = self.make_workdir()
                res_stripped = collector_driver.run_collect(
                    self.ctx,
                    states="NSW",
                    with_tgp=False,
                    data_dir=work / "data",
                    rollups_dir=work / "rollups",
                    status_file=work / "status.json",
                    env_overrides={},
                )
                self.assertNotEqual(res_stripped.returncode, 0)
                self.assertEqual(len(env.nsw.requests), 0)
                self.assertEqual(len(env.tgp.requests), 0)

                res_ok = collector_driver.run_smoke(
                    self.ctx, states="TGP", env_overrides=mock_env
                )
                self.assertEqual(res_ok.returncode, 0, res_ok.stderr)
                self.assertGreater(len(env.tgp.requests), 0)
        finally:
            for k, old_val in old_vals.items():
                if old_val is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = old_val
