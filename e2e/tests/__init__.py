"""Shared E2E test package and base TestCase."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path

from e2e.lib.collector_driver import E2EContext


class E2ETestCase(unittest.TestCase):
    """Base TestCase providing isolated E2EContext and temp workspace helpers."""

    def setUp(self) -> None:
        super().setUp()
        self.ctx = E2EContext.from_env()
        self._tmp_dirs: list[Path] = []

    def tearDown(self) -> None:
        for td in reversed(self._tmp_dirs):
            shutil.rmtree(td, ignore_errors=True)
        super().tearDown()

    def make_workdir(self) -> Path:
        td = Path(tempfile.mkdtemp(prefix="au-fuel-e2e-"))
        self._tmp_dirs.append(td)
        return td
