"""Tier 1 Happy-Path E2E Tests for Feature 13: Static GitHub Pages Dashboard."""

from __future__ import annotations

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import collector_driver, web_harness
from e2e.lib.mock_servers import MockFuelEnvironment
from e2e.tests import E2ETestCase


class TestF13DashboardTier1(E2ETestCase):
    def test_f13_t1_dashboard_zero_console_page_network_errors(self) -> None:
        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            h.SELF_TEST_ASSETS_DIR / "rollups",
            h.SELF_TEST_ASSETS_DIR / "status.json",
            interactive=False,
        )
        self.assertTrue(res.ok, res.errors)
        self.assertEqual(res.console_errors, [])
        self.assertEqual(res.page_errors, [])
        self.assertEqual(res.failed_requests, [])

    def test_f13_t1_interactive_all_7_cities_and_3_fuels(self) -> None:
        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            h.SELF_TEST_ASSETS_DIR / "rollups",
            h.SELF_TEST_ASSETS_DIR / "status.json",
            interactive=True,
        )
        self.assertTrue(res.ok, res.errors)
        checks = res.extracted_data.get("matrix_checks", [])
        self.assertGreaterEqual(len(checks), 21)
        self.assertTrue(all(c.get("chart_present") for c in checks), checks)

    def test_f13_t1_huggingface_datasets_link_present(self) -> None:
        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            h.SELF_TEST_ASSETS_DIR / "rollups",
            h.SELF_TEST_ASSETS_DIR / "status.json",
            interactive=False,
        )
        self.assertTrue(res.ok, res.errors)
        hf_links = res.extracted_data.get("hf_links", [])
        self.assertGreater(len(hf_links), 0)
        self.assertTrue(any("huggingface.co/datasets/" in lk for lk in hf_links), hf_links)

    def test_f13_t1_query_params_select_city_and_fuel(self) -> None:
        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            h.SELF_TEST_ASSETS_DIR / "rollups",
            h.SELF_TEST_ASSETS_DIR / "status.json",
            query_params={"city": "perth", "fuel": "DL"},
            interactive=False,
        )
        self.assertTrue(res.ok, res.errors)
        self.assertTrue(res.extracted_data.get("has_chart"))

    def test_f13_t1_renders_collector_generated_rollups(self) -> None:
        work = self.make_workdir()
        with MockFuelEnvironment() as env:
            rc = collector_driver.run_collect(
                self.ctx,
                states="ALL",
                with_tgp=True,
                data_dir=work / "data",
                rollups_dir=work / "rollups",
                status_file=work / "status.json",
                env_overrides=env.env_vars(),
            )
        self.assertEqual(rc.returncode, 0, rc.stderr)
        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            work / "rollups",
            work / "status.json",
            interactive=True,
        )
        self.assertTrue(res.ok, res.errors)
