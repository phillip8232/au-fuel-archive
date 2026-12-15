"""Tier 1 Happy-Path E2E Tests for Feature 15: Legal, Attribution & API Registration Docs."""

from __future__ import annotations

import json
import yaml

from e2e.lib import validators
from e2e.tests import E2ETestCase


class TestF15LegalTier1(E2ETestCase):
    def test_f15_t1_legal_docs_validate_cleanly(self) -> None:
        vr = validators.validate_legal_docs(self.ctx.effective_repo_root())
        self.assertTrue(vr.ok, vr.errors)

    def test_f15_t1_code_and_data_licenses_present(self) -> None:
        root = self.ctx.effective_repo_root()
        mit = (root / "LICENSE-MIT").read_text(encoding="utf-8").lower()
        apache = (root / "LICENSE-APACHE").read_text(encoding="utf-8").lower()
        data_lic = (root / "DATA_LICENSE").read_text(encoding="utf-8").lower()
        self.assertIn("permission is hereby granted", mit)
        self.assertIn("apache license", apache)
        self.assertIn("creative commons", data_lic)
        self.assertTrue("4.0" in data_lic or "cc-by" in data_lic)

    def test_f15_t1_attribution_covers_all_7_schemes_and_aip(self) -> None:
        attr_low = (self.ctx.effective_repo_root() / "ATTRIBUTION.md").read_text(encoding="utf-8").lower()
        for keys in (
            ("nsw", "fuelcheck"),
            ("tas", "tasmania"),
            ("vic", "servo saver"),
            ("qld", "queensland"),
            ("wa", "fuelwatch"),
            ("sa", "south australia"),
            ("nt", "myfuel"),
            ("aip", "terminal gate"),
        ):
            self.assertTrue(all(k in attr_low for k in keys), keys)

    def test_f15_t1_api_registration_checklist_7_states_and_secrets(self) -> None:
        reg = (self.ctx.effective_repo_root() / "docs" / "API_REGISTRATION.md").read_text(encoding="utf-8")
        reg_low = reg.lower()
        for st in ("nsw", "tas", "vic", "qld", "wa", "sa", "nt"):
            self.assertIn(st, reg_low)
        for sec in validators.STATE_SECRETS:
            self.assertIn(sec, reg)

    def test_f15_t1_citation_zenodo_and_readme_valid(self) -> None:
        root = self.ctx.effective_repo_root()
        cff = yaml.safe_load((root / "CITATION.cff").read_text(encoding="utf-8"))
        self.assertIsInstance(cff, dict)
        self.assertIn("cff-version", cff)

        zen = json.loads((root / ".zenodo.json").read_text(encoding="utf-8"))
        self.assertIn("cc-by-4.0", str(zen.get("license", "")).lower())

        readme = (root / "README.md").read_text(encoding="utf-8").strip()
        self.assertGreaterEqual(len(readme), 20)
