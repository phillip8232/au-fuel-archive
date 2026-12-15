"""Tier 2 Boundary & Negative E2E Tests for Feature 13: Static GitHub Pages Dashboard."""

from __future__ import annotations

import shutil

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import web_harness
from e2e.tests import E2ETestCase


class TestF13DashboardTier2(E2ETestCase):
    def test_f13_t2_empty_city_days_renders_gracefully(self) -> None:
        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            h.TIER12_FIXTURES_DIR / "rollups_empty_city",
            h.SELF_TEST_ASSETS_DIR / "status.json",
            query_params={"city": "hobart", "fuel": "U91"},
            interactive=True,
        )
        self.assertTrue(res.ok, res.errors)
        self.assertEqual(res.console_errors, [])
        self.assertEqual(res.page_errors, [])

    def test_f13_t2_null_tgp_and_margin_renders_gracefully(self) -> None:
        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            h.TIER12_FIXTURES_DIR / "rollups_empty_city",
            h.SELF_TEST_ASSETS_DIR / "status.json",
            query_params={"city": "perth", "fuel": "E10"},
            interactive=False,
        )
        self.assertTrue(res.ok, res.errors)
        self.assertEqual(res.console_errors, [])
        self.assertEqual(res.page_errors, [])

    def test_f13_t2_degraded_and_error_status_json_renders_cleanly(self) -> None:
        for sf_name in ("status_degraded.json", "status_error.json"):
            with self.subTest(status_file=sf_name):
                res = web_harness.verify_dashboard(
                    self.ctx.effective_web_dir(),
                    h.SELF_TEST_ASSETS_DIR / "rollups",
                    h.TIER12_FIXTURES_DIR / sf_name,
                    interactive=False,
                )
                self.assertTrue(res.ok, f"{sf_name}: {res.errors}")
                self.assertEqual(res.console_errors, [])
                self.assertEqual(res.page_errors, [])

    def test_f13_t2_missing_city_rollup_404_detected(self) -> None:
        work = self.make_workdir()
        rdir = work / "rollups"
        shutil.copytree(h.SELF_TEST_ASSETS_DIR / "rollups", rdir)
        (rdir / "cities" / "darwin.json").unlink()

        res = web_harness.verify_dashboard(
            self.ctx.effective_web_dir(),
            rdir,
            h.SELF_TEST_ASSETS_DIR / "status.json",
            interactive=True,
        )
        self.assertFalse(res.ok)
        self.assertTrue(
            any(fr.get("status") == 404 or "darwin" in str(fr) for fr in res.failed_requests),
            res.failed_requests,
        )

    def test_f13_t2_negative_web_bad_detected_by_harness(self) -> None:
        res = web_harness.verify_dashboard(
            h.SELF_TEST_ASSETS_DIR / "web_bad",
            h.SELF_TEST_ASSETS_DIR / "rollups",
            h.SELF_TEST_ASSETS_DIR / "status.json",
            interactive=False,
        )
        self.assertFalse(res.ok)
        self.assertGreater(len(res.console_errors), 0)
        self.assertGreater(len(res.page_errors), 0)
        self.assertGreater(len(res.failed_requests), 0)
