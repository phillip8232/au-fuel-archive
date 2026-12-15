"""Tier 2 Boundary & Negative E2E Tests for Feature 12: CLI Subcommands & Hugging Face Sync."""

from __future__ import annotations

import json

from e2e.lib import collector_driver
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF12HfCliTier2(E2ETestCase):
    def test_f12_t2_status_fail_threshold_breach_exits_nonzero(self) -> None:
        work = self.make_workdir()
        sf = work / "status.json"
        sf.write_text(
            json.dumps(
                {
                    "generated_at_utc": "2026-12-15T07:00:00Z",
                    "overall_status": "ok",
                    "adapters": {
                        "QLD": {
                            "state": "QLD",
                            "status": "skipped",
                            "station_count": 0,
                            "price_count": 0,
                            "changed_events": 0,
                            "consecutive_failures": 3,
                            "last_success_utc": "2026-12-15T01:00:00Z",
                            "last_error": "HTTP 503",
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        r_breach = collector_driver.run_status(self.ctx, status_file=sf, fail_threshold=3)
        self.assertNotEqual(r_breach.returncode, 0)
        r_ok = collector_driver.run_status(self.ctx, status_file=sf, fail_threshold=4)
        self.assertEqual(r_ok.returncode, 0, r_ok.stderr)

    def test_f12_t2_hf_pull_empty_or_404_cold_start(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            ev["HF_REPO"] = ev["HF_DATASET_REPO"]
            r_pull = collector_driver.run_hf_pull(
                self.ctx,
                data_dir=work / "data",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertEqual(r_pull.returncode, 0, r_pull.stderr)

            r_collect = collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=ev,
            )
            self.assertEqual(r_collect.returncode, 0, r_collect.stderr)

    def test_f12_t2_hf_push_http_401_unauthorized_fails(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            ev["HF_REPO"] = ev["HF_DATASET_REPO"]
            collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=ev,
            )
            bad_ev = dict(ev)
            bad_ev["HF_TOKEN"] = "invalid-hf-token"
            r_push = collector_driver.run_hf_push(
                self.ctx,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=bad_ev,
            )
            self.assertNotEqual(r_push.returncode, 0)
            self.assertEqual(len(env.hf.commits), 0)

    def test_f12_t2_hf_push_http_500_server_error_fails(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            ev["HF_REPO"] = ev["HF_DATASET_REPO"]
            collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=ev,
            )
            env.hf.inject_fault("/api/datasets/*", status=500)
            r_push = collector_driver.run_hf_push(
                self.ctx,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertNotEqual(r_push.returncode, 0)
            self.assertEqual(len(env.hf.commits), 0)

    def test_f12_t2_smoke_failure_and_invalid_subcommand_exit_nonzero(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            env.tgp.inject_fault("*", status=503)
            r_smoke = collector_driver.run_smoke(
                self.ctx, states="TGP", env_overrides=env.env_vars()
            )
            self.assertNotEqual(r_smoke.returncode, 0)

            r_bad_state = collector_driver.run_collect(
                self.ctx,
                states="INVALID_STATE",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertNotEqual(r_bad_state.returncode, 0)
