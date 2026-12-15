"""Tier 3 pairwise tests: Workflows x Legal x Schemas x Faults x Auth x Dashboard."""

from __future__ import annotations

import datetime as dt
import json
import os
import urllib.request
from unittest import mock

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


class TestTier3PlatformE2E(E2ETestCase):
    """Pairwise cross-feature tests covering workflows, legal docs, CLI, and web."""

    def test_workflows_secrets_issue_monitoring_x_legal_attribution_checklist(self) -> None:
        wf_dir = self.ctx.effective_workflows_dir()
        repo_root = self.ctx.effective_repo_root()

        wf_res = validators.validate_workflows(wf_dir)
        self.assertTrue(wf_res.ok, f"Workflow validation errors: {wf_res.errors}")

        leg_res = validators.validate_legal_docs(repo_root)
        self.assertTrue(leg_res.ok, f"Legal doc validation errors: {leg_res.errors}")

        wf_text = "\n".join(
            p.read_text(encoding="utf-8")
            for p in sorted(list(wf_dir.glob("*.yml")) + list(wf_dir.glob("*.yaml")))
        )
        reg_text = (repo_root / "docs" / "API_REGISTRATION.md").read_text(encoding="utf-8")
        for secret in validators.STATE_SECRETS:
            self.assertIn(f"secrets.{secret}", wf_text)
            self.assertIn(secret, reg_text)

        zenodo = json.loads((repo_root / ".zenodo.json").read_text(encoding="utf-8"))
        self.assertIn("cc-by-4.0", str(zenodo.get("license", "")).lower())

    def test_parquet_zstd_arrow_schemas_x_cli_x_json_schemas(self) -> None:
        with MockFuelEnvironment() as env:
            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            c_res = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=data_dir,
                rollups_dir=rollups_dir,
                status_file=status_file,
                env_overrides=env.env_vars(),
            )
            self.assertEqual(c_res.returncode, 0, c_res.stderr)

            r_res = collector_driver.run_rollup(
                self.ctx, data_dir=data_dir, rollups_dir=rollups_dir
            )
            self.assertEqual(r_res.returncode, 0, r_res.stderr)

            s_res = collector_driver.run_status(
                self.ctx, status_file=status_file, fail_threshold=3
            )
            self.assertEqual(s_res.returncode, 0, s_res.stderr)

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

            self.assertTrue(validators.validate_rollup_json(rollups_dir / "index.json").ok)
            self.assertTrue(validators.validate_rollup_json(rollups_dir / "daily.json").ok)
            for slug in CITY_SLUGS:
                self.assertTrue(
                    validators.validate_rollup_json(rollups_dir / "cities" / f"{slug}.json").ok
                )
            self.assertTrue(validators.validate_status_json(status_file).ok)

    def test_vic_429_rate_limit_and_wa_malformed_xml_x_runner_isolation(self) -> None:
        with MockFuelEnvironment() as env:
            # VIC fetches ref + prices (2 calls); limit 1 triggers HTTP 429 on 2nd call
            env.vic.enable_rate_limit(max_reqs=1, window_s=60.0)
            env.wa.inject_fault("*", status=200, malformed="invalid_xml")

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
            self.assertTrue(validators.validate_status_json(status_file).ok)

            st = json.loads(status_file.read_text(encoding="utf-8"))
            self.assertEqual(st["overall_status"], "degraded")
            self.assertEqual(st["adapters"]["VIC"]["status"], "error")
            self.assertEqual(st["adapters"]["WA"]["status"], "error")
            for ok_key in ("NSW", "TAS", "QLD", "SA", "NT", "TGP"):
                self.assertEqual(st["adapters"][ok_key]["status"], "ok")

    def test_nsw_lovs_304_and_auth_headers_x_driver_env_sanitization(self) -> None:
        import urllib.error

        with MockFuelEnvironment(require_auth=True) as env:
            env.nsw.set_not_modified_since(True)
            # Verify /lovs 200 -> 304 If-Modified-Since contract on NswMockServer
            lovs_url = f"{env.nsw.url}/FuelCheckRefData/v2/fuel/lovs"
            base_hdrs = {
                "Authorization": f"Bearer {env.nsw.token}",
                "apikey": env.secrets["NSW_API_KEY"],
                "transactionid": "e2e-tx-1",
                "requesttimestamp": "15/12/2026 02:00:00 PM",
            }
            with urllib.request.urlopen(urllib.request.Request(lovs_url, headers=base_hdrs)) as r200:
                self.assertEqual(r200.status, 200)
                self.assertIn("Last-Modified", r200.headers)
            with self.assertRaises(urllib.error.HTTPError) as ctx_304:
                urllib.request.urlopen(
                    urllib.request.Request(
                        lovs_url,
                        headers={
                            **base_hdrs,
                            "If-Modified-Since": "Tue, 15 Dec 2026 03:00:00 GMT",
                        },
                    )
                )
            self.assertEqual(ctx_304.exception.code, 304)

            workdir = self.make_workdir()
            data_dir = workdir / "data"
            rollups_dir = workdir / "rollups"
            status_file = workdir / "status.json"

            # Pollute ambient env to confirm collector_driver strips AU_FUEL_* and secrets
            with mock.patch.dict(
                os.environ,
                {
                    "AU_FUEL_NSW_BASE_URL": "http://127.0.0.1:1",
                    "NSW_API_KEY": "poisoned-key",
                    "NSW_API_SECRET": "poisoned-secret",
                },
            ):
                res = collector_driver.run_collect(
                    self.ctx,
                    states="NSW,TAS",
                    with_tgp=False,
                    data_dir=data_dir,
                    rollups_dir=rollups_dir,
                    status_file=status_file,
                    env_overrides=env.env_vars(),
                )
            self.assertEqual(res.returncode, 0, res.stderr)

            oauth_req = next(
                r for r in env.nsw.requests if r.path == "/oauth/client_credential/accesstoken"
            )
            self.assertTrue(oauth_req.headers.get("authorization", "").startswith("Basic "))

            prices_req = next(
                r for r in env.nsw.requests if r.path == "/FuelPriceCheck/v2/fuel/prices"
            )
            self.assertEqual(
                prices_req.headers.get("authorization"), f"Bearer {env.nsw.token}"
            )
            self.assertEqual(
                prices_req.headers.get("apikey"), env.secrets["NSW_API_KEY"]
            )
            self.assertTrue(prices_req.headers.get("transactionid"))
            self.assertTrue(prices_req.headers.get("requesttimestamp"))

    def test_tgp_weekday_fallback_x_dashboard_deep_link_query_params(self) -> None:
        today = dt.datetime.now(dt.timezone.utc).date()
        d1 = (today - dt.timedelta(days=3)).isoformat()
        d2 = (today - dt.timedelta(days=2)).isoformat()
        capitals = ("Sydney", "Melbourne", "Brisbane", "Adelaide", "Darwin", "Perth", "Hobart")
        ulp = {c: [184.0 + i, 185.0 + i] for i, c in enumerate(capitals)}
        diesel = {c: [189.0 + i, 190.0 + i] for i, c in enumerate(capitals)}

        with MockFuelEnvironment() as env:
            env.tgp.set_tgp_data([d1, d2], ulp, diesel)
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

            hobart_path = rollups_dir / "cities" / "hobart.json"
            self.assertTrue(validators.validate_rollup_json(hobart_path).ok)
            hobart = json.loads(hobart_path.read_text(encoding="utf-8"))
            u91_latest = [d for d in hobart["days"] if d["fuel_type"] == "U91"][-1]
            # Falls back to latest weekday TGP (191.0 for Hobart = 185.0 + 6)
            self.assertIsNotNone(u91_latest["tgp_cpl"])
            self.assertAlmostEqual(u91_latest["tgp_cpl"], 191.0, places=2)
            self.assertAlmostEqual(
                u91_latest["margin_median_cpl"],
                u91_latest["median_cpl"] - u91_latest["tgp_cpl"],
                delta=0.05,
            )

            web_res = web_harness.verify_dashboard(
                self.ctx.effective_web_dir(),
                rollups_dir,
                status_file,
                query_params={"city": "hobart", "fuel": "U91"},
                interactive=False,
            )
            self.assertTrue(web_res.ok, f"Dashboard deep-link error: {web_res.errors}")

    def test_smoke_wa_tgp_unauthenticated_x_browser_ua_and_fault_exit(self) -> None:
        with MockFuelEnvironment(wa_require_browser_ua=True) as env:
            full_env = env.env_vars()
            smoke_env = {
                k: v
                for k, v in full_env.items()
                if ("WA_" in k or "TGP" in k) and "TOKEN" not in k and "SECRET" not in k
            }
            res_ok = collector_driver.run_smoke(
                self.ctx, states="WA,TGP", env_overrides=smoke_env
            )
            self.assertEqual(res_ok.returncode, 0, res_ok.stderr)
            self.assertGreaterEqual(len(env.wa.requests), 1)
            for r in env.wa.requests:
                self.assertIn("mozilla", r.headers.get("user-agent", "").lower())
            self.assertGreaterEqual(len(env.tgp.requests), 1)

            env.tgp.inject_fault("*", status=503)
            res_err = collector_driver.run_smoke(
                self.ctx, states="WA,TGP", env_overrides=smoke_env
            )
            self.assertNotEqual(res_err.returncode, 0)
