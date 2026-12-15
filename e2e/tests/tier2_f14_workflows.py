"""Tier 2 Boundary & Negative E2E Tests for Feature 14: GitHub Actions Workflows & Issue Monitoring."""

from __future__ import annotations

import re
import shutil
from pathlib import Path

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import validators
from e2e.tests import E2ETestCase


class TestF14WorkflowsTier2(E2ETestCase):
    def _copy_workflows(self, name: str) -> Path:
        dst = self.make_workdir() / name
        shutil.copytree(self.ctx.effective_workflows_dir(), dst)
        return dst

    def _rewrite_all(self, wf_dir: Path, transform) -> None:
        for p in list(wf_dir.glob("*.yml")) + list(wf_dir.glob("*.yaml")):
            p.write_text(transform(p.read_text(encoding="utf-8")), encoding="utf-8")

    def test_f14_t2_workflows_bad_and_malformed_yaml_rejected(self) -> None:
        bad_res = validators.validate_workflows(h.SELF_TEST_ASSETS_DIR / "workflows_bad")
        self.assertFalse(bad_res.ok)

        mal_dir = self.make_workdir() / "wf_malformed"
        mal_dir.mkdir(parents=True)
        (mal_dir / "broken.yml").write_text("name: Broken\non:\n  schedule:\n    - [unclosed\n", encoding="utf-8")
        mal_res = validators.validate_workflows(mal_dir)
        self.assertFalse(mal_res.ok)
        self.assertTrue(any("YAML parse error" in e for e in mal_res.errors), mal_res.errors)

    def test_f14_t2_missing_rust_cache_or_cargo_test_rejected(self) -> None:
        d1 = self._copy_workflows("no_cache")
        self._rewrite_all(
            d1,
            lambda s: s.replace("Swatinem/rust-cache", "actions/noop").replace(
                "actions/cache", "actions/noop"
            ),
        )
        r1 = validators.validate_workflows(d1)
        self.assertFalse(r1.ok)

        d2 = self._copy_workflows("no_cargo_test")
        self._rewrite_all(d2, lambda s: s.replace("cargo test", "echo skipped_test"))
        r2 = validators.validate_workflows(d2)
        self.assertFalse(r2.ok)

    def test_f14_t2_missing_live_or_daily_cron_rejected(self) -> None:
        d_no_live = self._copy_workflows("no_live_cron")
        def _strip_live(txt: str) -> str:
            out = []
            for ln in txt.splitlines():
                m = re.search(r'cron:\s*["\']?([^"\'#]+)["\']?', ln)
                if m and validators._is_2_to_4h_cron(m.group(1).strip()):
                    out.append(ln.replace(m.group(1).strip(), "15 1 * * *"))
                else:
                    out.append(ln)
            return "\n".join(out) + "\n"
        self._rewrite_all(d_no_live, _strip_live)
        self.assertFalse(validators.validate_workflows(d_no_live).ok)

        d_no_daily = self._copy_workflows("no_daily_cron")
        def _strip_daily(txt: str) -> str:
            out = []
            for ln in txt.splitlines():
                m = re.search(r'cron:\s*["\']?([^"\'#]+)["\']?', ln)
                if m and validators._is_daily_cron(m.group(1).strip()):
                    out.append(ln.replace(m.group(1).strip(), "0 */3 * * *"))
                else:
                    out.append(ln)
            return "\n".join(out) + "\n"
        self._rewrite_all(d_no_daily, _strip_daily)
        self.assertFalse(validators.validate_workflows(d_no_daily).ok)

    def test_f14_t2_missing_each_secret_rejected(self) -> None:
        for sec in ("VIC_CONSUMER_ID", "HF_TOKEN"):
            with self.subTest(secret=sec):
                d = self._copy_workflows(f"missing_{sec}")
                self._rewrite_all(d, lambda s, sec=sec: s.replace(f"secrets.{sec}", "secrets.DUMMY"))
                res = validators.validate_workflows(d)
                self.assertFalse(res.ok)
                self.assertTrue(any(sec in e for e in res.errors), res.errors)

    def test_f14_t2_missing_issue_automation_or_pages_deploy_rejected(self) -> None:
        d1 = self._copy_workflows("no_issue")
        self._rewrite_all(
            d1,
            lambda s: s.replace("actions/github-script", "actions/noop")
            .replace("issues.create", "noop.create")
            .replace("gh issue", "echo noop"),
        )
        self.assertFalse(validators.validate_workflows(d1).ok)

        d2 = self._copy_workflows("no_pages")
        self._rewrite_all(
            d2,
            lambda s: s.replace("actions/deploy-pages", "actions/noop").replace(
                "peaceiris/actions-gh-pages", "actions/noop"
            ),
        )
        self.assertFalse(validators.validate_workflows(d2).ok)
