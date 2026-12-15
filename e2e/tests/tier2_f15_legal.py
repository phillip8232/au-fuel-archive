"""Tier 2 Boundary & Negative E2E Tests for Feature 15: Legal, Attribution & API Registration Docs."""

from __future__ import annotations

import re
import shutil
from pathlib import Path

from e2e.fixtures.tier1_2 import test_helpers as h
from e2e.lib import validators
from e2e.tests import E2ETestCase


class TestF15LegalTier2(E2ETestCase):
    def _copy_legal_root(self, name: str) -> Path:
        src = self.ctx.effective_repo_root()
        dst = self.make_workdir() / name
        dst.mkdir(parents=True, exist_ok=True)
        for fname in (
            "LICENSE-MIT",
            "LICENSE-APACHE",
            "DATA_LICENSE",
            "ATTRIBUTION.md",
            "CITATION.cff",
            ".zenodo.json",
            "README.md",
        ):
            src_file = src / fname
            if src_file.is_file():
                shutil.copy2(src_file, dst / fname)
        docs_dir = src / "docs"
        if docs_dir.is_dir():
            shutil.copytree(docs_dir, dst / "docs")
        return dst

    def test_f15_t2_legal_bad_rejected(self) -> None:
        res = validators.validate_legal_docs(h.SELF_TEST_ASSETS_DIR / "legal_bad")
        self.assertFalse(res.ok)
        self.assertGreaterEqual(len(res.errors), 3)

    def test_f15_t2_omitting_any_jurisdiction_from_attribution_rejected(self) -> None:
        for token in ("fuelwatch", "south australia", "myfuel", "terminal gate"):
            with self.subTest(omitted=token):
                root = self._copy_legal_root(f"omit_{token.replace(' ', '_')}")
                attr_path = root / "ATTRIBUTION.md"
                txt = attr_path.read_text(encoding="utf-8")
                scrubbed = re.sub(re.escape(token), "REDACTED", txt, flags=re.IGNORECASE)
                attr_path.write_text(scrubbed, encoding="utf-8")
                res = validators.validate_legal_docs(root)
                self.assertFalse(res.ok, f"Expected failure when omitting {token}")

    def test_f15_t2_omitting_secret_from_api_registration_rejected(self) -> None:
        for sec in ("QLD_SUBSCRIBER_TOKEN", "NT_TOKEN"):
            with self.subTest(secret=sec):
                root = self._copy_legal_root(f"omit_{sec}")
                reg_path = root / "docs" / "API_REGISTRATION.md"
                reg_path.write_text(
                    reg_path.read_text(encoding="utf-8").replace(sec, "REDACTED"),
                    encoding="utf-8",
                )
                res = validators.validate_legal_docs(root)
                self.assertFalse(res.ok)
                self.assertTrue(any(sec in e for e in res.errors), res.errors)

    def test_f15_t2_invalid_zenodo_or_citation_or_data_license_rejected(self) -> None:
        r_zen = self._copy_legal_root("bad_zenodo")
        (r_zen / ".zenodo.json").write_text('{"title": "Test", "license": "mit"}', encoding="utf-8")
        self.assertFalse(validators.validate_legal_docs(r_zen).ok)

        r_cff = self._copy_legal_root("bad_citation")
        (r_cff / "CITATION.cff").write_text("title: Missing Version\n", encoding="utf-8")
        self.assertFalse(validators.validate_legal_docs(r_cff).ok)

        r_dl = self._copy_legal_root("bad_data_license")
        (r_dl / "DATA_LICENSE").write_text("All Rights Reserved.\n", encoding="utf-8")
        self.assertFalse(validators.validate_legal_docs(r_dl).ok)

    def test_f15_t2_wa_and_aip_non_ccby_terms_caveats_present(self) -> None:
        attr_lines = (
            self.ctx.effective_repo_root() / "ATTRIBUTION.md"
        ).read_text(encoding="utf-8").splitlines()
        wa_lines = [ln.lower() for ln in attr_lines if "fuelwatch" in ln.lower() or "western australian" in ln.lower()]
        aip_lines = [ln.lower() for ln in attr_lines if "aip" in ln.lower() or "terminal gate" in ln.lower()]
        caveat_kw = ("terms", "non-commercial", "copyright", "permission", "restriction", "license", "licence")
        self.assertTrue(any(any(k in ln for k in caveat_kw) for ln in wa_lines), wa_lines)
        self.assertTrue(any(any(k in ln for k in caveat_kw) for ln in aip_lines), aip_lines)
