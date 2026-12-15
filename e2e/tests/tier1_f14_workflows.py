"""Tier 1 Happy-Path E2E Tests for Feature 14: GitHub Actions Workflows & Issue Monitoring."""

from __future__ import annotations

import yaml

from e2e.lib import validators
from e2e.tests import E2ETestCase


class TestF14WorkflowsTier1(E2ETestCase):
    def _combined_text(self) -> str:
        wf_dir = self.ctx.effective_workflows_dir()
        files = sorted(list(wf_dir.glob("*.yml")) + list(wf_dir.glob("*.yaml")))
        return "\n".join(p.read_text(encoding="utf-8") for p in files)

    def test_f14_t1_workflows_validate_cleanly(self) -> None:
        vr = validators.validate_workflows(self.ctx.effective_workflows_dir())
        self.assertTrue(vr.ok, vr.errors)
        self.assertGreaterEqual(len(vr.details.get("files", [])), 4)

    def test_f14_t1_hybrid_cron_schedules_present(self) -> None:
        vr = validators.validate_workflows(self.ctx.effective_workflows_dir())
        self.assertTrue(vr.ok, vr.errors)
        crons = vr.details.get("crons", [])
        self.assertTrue(any(validators._is_2_to_4h_cron(c) for c in crons), crons)
        self.assertTrue(any(validators._is_daily_cron(c) for c in crons), crons)

    def test_f14_t1_rust_cache_and_cargo_test_present(self) -> None:
        txt = self._combined_text()
        has_cache = "Swatinem/rust-cache" in txt or (
            "actions/cache" in txt and ("cargo" in txt or "target" in txt)
        )
        self.assertTrue(has_cache)
        self.assertIn("cargo test", txt)

    def test_f14_t1_all_8_required_secrets_referenced(self) -> None:
        txt = self._combined_text()
        for sec in validators.REQUIRED_SECRETS:
            self.assertIn(f"secrets.{sec}", txt)

    def test_f14_t1_status_issue_automation_and_pages_deploy(self) -> None:
        wf_dir = self.ctx.effective_workflows_dir()
        for p in sorted(list(wf_dir.glob("*.yml")) + list(wf_dir.glob("*.yaml"))):
            parsed = yaml.safe_load(p.read_text(encoding="utf-8"))
            self.assertIsInstance(parsed, dict, p.name)
            self.assertTrue(parsed.get("jobs"), p.name)

        txt = self._combined_text()
        self.assertIn("status.json", txt)
        self.assertTrue(
            "actions/github-script" in txt or "issues.create" in txt or "gh issue" in txt
        )
        self.assertTrue(
            "actions/deploy-pages" in txt or "peaceiris/actions-gh-pages" in txt
        )
