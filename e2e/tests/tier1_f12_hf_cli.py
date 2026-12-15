"""Tier 1 Happy-Path E2E Tests for Feature 12: CLI Subcommands & Hugging Face Sync."""

from __future__ import annotations

from e2e.lib import collector_driver, parquet_helper, validators
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF12HfCliTier1(E2ETestCase):
    def test_f12_t1_collect_subset_and_presets(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            r_nsw = collector_driver.run_collect(
                self.ctx,
                states="NSW,TAS",
                with_tgp=False,
                data_dir=work / "d1",
                rollups_dir=work / "r1",
                status_file=work / "s1.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r_nsw.returncode, 0, r_nsw.stderr)
            self.assertGreater(len(env.nsw.requests), 0)
            self.assertEqual(len(env.vic.requests), 0)
            self.assertEqual(len(env.wa.requests), 0)
            self.assertEqual(len(env.tgp.requests), 0)

            env.nsw.clear_requests()
            r_daily = collector_driver.run_collect(
                self.ctx,
                states="DAILY",
                with_tgp=True,
                data_dir=work / "d2",
                rollups_dir=work / "r2",
                status_file=work / "s2.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r_daily.returncode, 0, r_daily.stderr)
            self.assertGreater(len(env.wa.requests), 0)
            self.assertGreater(len(env.vic.requests), 0)
            self.assertGreater(len(env.tgp.requests), 0)
            self.assertEqual(len(env.nsw.requests), 0)
            self.assertEqual(len(env.qld.requests), 0)

    def test_f12_t1_rollup_offline_recompute(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            r_c = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "r1",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
            self.assertEqual(r_c.returncode, 0, r_c.stderr)

        # Offline recompute with zero mock servers & empty env_overrides
        r_u = collector_driver.run_rollup(
            self.ctx,
            data_dir=work / "data",
            rollups_dir=work / "r2",
            env_overrides={},
        )
        self.assertEqual(r_u.returncode, 0, r_u.stderr)
        self.assertTrue(validators.validate_rollup_json(work / "r2" / "index.json").ok)
        self.assertTrue(validators.validate_rollup_json(work / "r2" / "daily.json").ok)

    def test_f12_t1_status_subcommand_healthy_threshold(self) -> None:
        work = self.make_workdir()
        status_file = work / "status.json"
        with MockFuelEnvironment() as env:
            collector_driver.run_collect(
                self.ctx,
                states="WA",
                with_tgp=False,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
        res = collector_driver.run_status(self.ctx, status_file=status_file, fail_threshold=3)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("WA", res.stdout)

    def test_f12_t1_smoke_wa_and_tgp(self) -> None:
        with MockFuelEnvironment() as env:
            res = collector_driver.run_smoke(
                self.ctx, states="WA,TGP", env_overrides=env.env_vars()
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertGreaterEqual(len(env.wa.requests), 7)
            self.assertGreaterEqual(len(env.tgp.requests), 1)
            self.assertEqual(len(env.nsw.requests), 0)

    def test_f12_t1_hf_push_and_hf_pull_roundtrip(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            ev["HF_REPO"] = ev["HF_DATASET_REPO"]
            r_c = collector_driver.run_collect(
                self.ctx,
                states="SA,WA",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=ev,
            )
            self.assertEqual(r_c.returncode, 0, r_c.stderr)

            r_push = collector_driver.run_hf_push(
                self.ctx,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertEqual(r_push.returncode, 0, r_push.stderr)
            self.assertGreaterEqual(len(env.hf.commits), 1)
            self.assertIn("latest_state.parquet", env.hf.files)
            self.assertIn("stations.parquet", env.hf.files)
            self.assertIn("tgp_daily.parquet", env.hf.files)

            pull_dir = work / "pulled"
            r_pull = collector_driver.run_hf_pull(
                self.ctx,
                data_dir=pull_dir,
                repo=ev["HF_DATASET_REPO"],
                env_overrides=ev,
            )
            self.assertEqual(r_pull.returncode, 0, r_pull.stderr)

        for fname in ("stations.parquet", "latest_state.parquet", "tgp_daily.parquet"):
            orig = parquet_helper.inspect_parquet(work / "data" / fname, self_test=self.ctx.self_test)
            pulled = parquet_helper.inspect_parquet(pull_dir / fname, self_test=self.ctx.self_test)
            self.assertEqual(pulled["num_rows"], orig["num_rows"], fname)
