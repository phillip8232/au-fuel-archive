"""Tier 4 Scenarios 7-8: Hugging Face roundtrip and full repository release readiness audit."""

from __future__ import annotations

import copy
import json

from e2e.lib import collector_driver, parquet_helper, validators, web_harness
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase

CITY_SLUGS = (
    "sydney",
    "melbourne",
    "brisbane",
    "perth",
    "adelaide",
    "hobart",
    "darwin",
)


class TestTier4SyncReleaseScenarios(E2ETestCase):
    """Tier 4 scenarios covering HF Hub roundtrip and release-readiness audit."""

    def test_scenario_07_hf_pull_delta_rollup_push_roundtrip(self) -> None:
        with MockFuelEnvironment() as env:
            ev = env.env_vars()
            repo = ev["HF_DATASET_REPO"]
            workdir = self.make_workdir()
            ws_a = workdir / "ws_a"
            ws_b = workdir / "ws_b"
            ws_c = workdir / "ws_c"

            # 1. Workspace A: initial ALL collect -> hf-push
            res_a = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=ws_a / "data",
                rollups_dir=ws_a / "rollups",
                status_file=ws_a / "status.json",
                env_overrides=ev,
            )
            self.assertEqual(res_a.returncode, 0, res_a.stderr)

            push_a = collector_driver.run_hf_push(
                self.ctx, data_dir=ws_a / "data", repo=repo, env_overrides=ev
            )
            self.assertEqual(push_a.returncode, 0, push_a.stderr)
            self.assertGreaterEqual(len(env.hf.commits), 1)
            self.assertIn("stations.parquet", env.hf.files)
            self.assertIn("latest_state.parquet", env.hf.files)
            self.assertIn("tgp_daily.parquet", env.hf.files)
            hf_pe = [k for k in env.hf.files if k.startswith("price_events/year=")]
            self.assertEqual(len(hf_pe), 7)

            # 2. Workspace B: hf-pull into fresh empty dir -> mutate 2 NSW + 1 VIC -> incremental collect
            pull_b = collector_driver.run_hf_pull(
                self.ctx, data_dir=ws_b / "data", repo=repo, env_overrides=ev
            )
            self.assertEqual(pull_b.returncode, 0, pull_b.stderr)

            ls_a = parquet_helper.inspect_parquet(ws_a / "data" / "latest_state.parquet")["num_rows"]
            ls_b = parquet_helper.inspect_parquet(ws_b / "data" / "latest_state.parquet")["num_rows"]
            st_a = parquet_helper.inspect_parquet(ws_a / "data" / "stations.parquet")["num_rows"]
            st_b = parquet_helper.inspect_parquet(ws_b / "data" / "stations.parquet")["num_rows"]
            self.assertEqual(ls_b, ls_a)
            self.assertEqual(st_b, st_a)

            nsw_rel = next(k for k in hf_pe if k.endswith("state=NSW.parquet"))
            vic_rel = next(k for k in hf_pe if k.endswith("state=VIC.parquet"))
            nsw_before = parquet_helper.inspect_parquet(ws_b / "data" / nsw_rel)["num_rows"]
            vic_before = parquet_helper.inspect_parquet(ws_b / "data" / vic_rel)["num_rows"]

            nsw_mut = copy.deepcopy(env.nsw.get_payload("prices"))
            for pr in nsw_mut["prices"]:
                if str(pr["stationcode"]) == "1001" and pr["fueltype"] in ("U91", "E10"):
                    pr["price"] = float(pr["price"]) + 3.0
            env.nsw.set_payload("prices", nsw_mut)

            vic_mut = copy.deepcopy(env.vic.get_payload("prices"))
            for fp in vic_mut["fuelPriceDetails"][0]["fuelPrices"]:
                if fp["fuelType"] == "U91":
                    fp["price"] = float(fp["price"]) + 2.0
                    break
            env.vic.set_payload("prices", vic_mut)

            res_b = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=ws_b / "data",
                rollups_dir=ws_b / "rollups",
                status_file=ws_b / "status.json",
                env_overrides=ev,
            )
            self.assertEqual(res_b.returncode, 0, res_b.stderr)
            st_json_b = json.loads((ws_b / "status.json").read_text(encoding="utf-8"))
            self.assertEqual(st_json_b["adapters"]["NSW"]["changed_events"], 2)
            self.assertEqual(st_json_b["adapters"]["VIC"]["changed_events"], 1)
            for s in ("TAS", "QLD", "WA", "SA", "NT"):
                self.assertEqual(st_json_b["adapters"][s]["changed_events"], 0)

            # 3. Offline rollup + push back to HF
            rol_b = collector_driver.run_rollup(
                self.ctx, data_dir=ws_b / "data", rollups_dir=ws_b / "rollups"
            )
            self.assertEqual(rol_b.returncode, 0, rol_b.stderr)
            self.assertTrue(validators.validate_rollup_json(ws_b / "rollups" / "index.json").ok)

            push_b = collector_driver.run_hf_push(
                self.ctx, data_dir=ws_b / "data", repo=repo, env_overrides=ev
            )
            self.assertEqual(push_b.returncode, 0, push_b.stderr)
            self.assertGreaterEqual(len(env.hf.commits), 2)
            commit_reqs = [r for r in env.hf.requests if "/commit/" in r.path]
            self.assertGreaterEqual(len(commit_reqs), 2)
            for req in commit_reqs:
                self.assertEqual(
                    req.headers.get("authorization"), f"Bearer {ev['HF_TOKEN']}"
                )

            # 4. Workspace C: fresh hf-pull confirms +2 NSW and +1 VIC price events persisted
            pull_c = collector_driver.run_hf_pull(
                self.ctx, data_dir=ws_c / "data", repo=repo, env_overrides=ev
            )
            self.assertEqual(pull_c.returncode, 0, pull_c.stderr)
            nsw_after = parquet_helper.inspect_parquet(ws_c / "data" / nsw_rel)["num_rows"]
            vic_after = parquet_helper.inspect_parquet(ws_c / "data" / vic_rel)["num_rows"]
            self.assertEqual(nsw_after, nsw_before + 2)
            self.assertEqual(vic_after, vic_before + 1)

    def test_scenario_08_full_repository_release_readiness_audit(self) -> None:
        with MockFuelEnvironment(wa_require_browser_ua=True) as env:
            ev = env.env_vars()
            smoke_env = {
                k: v
                for k, v in ev.items()
                if ("WA_" in k or "TGP" in k) and "TOKEN" not in k and "SECRET" not in k
            }
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            self.assertEqual(
                collector_driver.run_smoke(
                    self.ctx, states="WA,TGP", env_overrides=smoke_env
                ).returncode,
                0,
            )
            res_col = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=ev,
            )
            self.assertEqual(res_col.returncode, 0, res_col.stderr)

        self.assertEqual(
            collector_driver.run_rollup(
                self.ctx, data_dir=data_dir, rollups_dir=rollups_dir
            ).returncode,
            0,
        )
        self.assertEqual(
            collector_driver.run_status(
                self.ctx, status_file=status_file, fail_threshold=3
            ).returncode,
            0,
        )

        # Parquet Zstd + exact Arrow schemas
        parquet_helper.assert_parquet_schema(
            parquet_helper.inspect_parquet(data_dir / "stations.parquet"),
            parquet_helper.STATIONS_SCHEMA,
            require_zstd=True,
        )
        parquet_helper.assert_parquet_schema(
            parquet_helper.inspect_parquet(data_dir / "latest_state.parquet"),
            parquet_helper.LATEST_STATE_SCHEMA,
            require_zstd=True,
        )
        parquet_helper.assert_parquet_schema(
            parquet_helper.inspect_parquet(data_dir / "tgp_daily.parquet"),
            parquet_helper.TGP_DAILY_SCHEMA,
            require_zstd=True,
        )
        pe_files = sorted((data_dir / "price_events").rglob("*.parquet"))
        self.assertEqual(len(pe_files), 7)
        for pf in pe_files:
            parquet_helper.assert_parquet_schema(
                parquet_helper.inspect_parquet(pf),
                parquet_helper.PRICE_EVENTS_SCHEMA,
                require_zstd=True,
            )

        # Rollups & status validators
        self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
        self.assertTrue(validators.validate_rollup_json(rollups_dir / "daily.json").ok)
        for slug in CITY_SLUGS:
            self.assertTrue(
                validators.validate_rollup_json(rollups_dir / "cities" / f"{slug}.json").ok
            )
        self.assertTrue(validators.validate_status_json(status_file).ok)

        # Interactive Chromium dashboard check
        web_res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(), rollups_dir, status_file, interactive=True
        )
        self.assertTrue(web_res.ok, f"Dashboard errors: {web_res.errors}")

        # Workflows YAML + Legal/Attribution/7-State checklist
        wf_res = validators.validate_workflows(self.ctx.effective_workflows_dir())
        self.assertTrue(wf_res.ok, f"Workflow errors: {wf_res.errors}")
        leg_res = validators.validate_legal_docs(self.ctx.effective_repo_root())
        self.assertTrue(leg_res.ok, f"Legal doc errors: {leg_res.errors}")
