"""Subprocess driver and E2E context helpers for au-fuel-collector / mock_collector."""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Sequence

E2E_DIR = Path(__file__).resolve().parent.parent
DEFAULT_REPO_ROOT = E2E_DIR.parent
DEFAULT_MOCK_COLLECTOR = E2E_DIR / "lib" / "mock_collector.py"
SELF_TEST_ASSETS_DIR = E2E_DIR / "lib" / "self_test_assets"

_SENSITIVE_ENV_PREFIXES = ("AU_FUEL_",)
_SENSITIVE_ENV_KEYS = {
    # TEST_INFRA.md keys
    "NSW_API_KEY",
    "NSW_API_SECRET",
    "VIC_CONSUMER_ID",
    "QLD_SUBSCRIBER_TOKEN",
    "SA_SUBSCRIBER_TOKEN",
    "NT_USERNAME",
    "NT_TOKEN",
    "NT_PASSWORD",
    "HF_TOKEN",
    "HF_DATASET_REPO",
    # src/config.rs M1 aliases & tuning vars
    "NSW_FUEL_API_KEY",
    "NSW_FUEL_API_SECRET",
    "NSW_FUEL_BASE_URL",
    "VIC_USER_AGENT",
    "VIC_BASE_URL",
    "VIC_MIN_INTERVAL_MS",
    "QLD_FUEL_TOKEN",
    "QLD_BASE_URL",
    "SA_FUEL_TOKEN",
    "SA_BASE_URL",
    "WA_USER_AGENT",
    "WA_BASE_URL",
    "WA_DAY",
    "NT_BASE_URL",
    "NT_CHUNK_SIZE",
    "NT_CHUNK_DELAY_MS",
    "TGP_URL",
    "TGP_USER_AGENT",
    "HF_REPO",
    "HF_BASE_URL",
}


@dataclass(frozen=True)
class E2EContext:
    self_test: bool
    collector_bin: Path
    repo_root: Path
    verbose: bool = False
    inject_fault: str | None = None

    @classmethod
    def from_env(cls) -> "E2EContext":
        self_test = os.environ.get("AU_FUEL_E2E_SELF_TEST", "0") == "1"
        repo_root = Path(
            os.environ.get(
                "AU_FUEL_E2E_REPO_ROOT",
                os.environ.get("AU_FUEL_REPO_ROOT", str(DEFAULT_REPO_ROOT)),
            )
        ).resolve()
        raw_bin = os.environ.get(
            "AU_FUEL_E2E_BIN", os.environ.get("AU_FUEL_COLLECTOR_BIN", "")
        )
        if raw_bin:
            collector_bin = Path(raw_bin).resolve()
        elif self_test:
            collector_bin = DEFAULT_MOCK_COLLECTOR.resolve()
        else:
            collector_bin = (repo_root / "target" / "release" / "au-fuel-collector").resolve()
        verbose = os.environ.get("AU_FUEL_E2E_VERBOSE", "0") == "1"
        inject_fault = os.environ.get("AU_FUEL_MOCK_INJECT_FAULT") or None
        return cls(
            self_test=self_test,
            collector_bin=collector_bin,
            repo_root=repo_root,
            verbose=verbose,
            inject_fault=inject_fault,
        )

    def effective_web_dir(self) -> Path:
        if self.self_test:
            return SELF_TEST_ASSETS_DIR / "web_good"
        return self.repo_root / "web"

    def effective_workflows_dir(self) -> Path:
        if self.self_test:
            return SELF_TEST_ASSETS_DIR / "workflows_good"
        return self.repo_root / ".github" / "workflows"

    def effective_repo_root(self) -> Path:
        if self.self_test:
            return SELF_TEST_ASSETS_DIR / "legal_good"
        return self.repo_root


@dataclass
class CollectorResult:
    returncode: int
    stdout: str
    stderr: str
    command: list[str]
    duration_s: float


def _build_sanitized_env(env_overrides: Mapping[str, str] | None) -> dict[str, str]:
    clean_env: dict[str, str] = {}
    for key, val in os.environ.items():
        if key in _SENSITIVE_ENV_KEYS:
            continue
        if any(key.startswith(pref) for pref in _SENSITIVE_ENV_PREFIXES):
            continue
        clean_env[key] = val
    if env_overrides:
        for key, val in env_overrides.items():
            clean_env[str(key)] = str(val)
    return clean_env


def run_collector(
    ctx: E2EContext,
    args: Sequence[str],
    env_overrides: Mapping[str, str] | None = None,
    cwd: Path | str | None = None,
    timeout_s: float = 60.0,
    inject_fault: str | None = None,
) -> CollectorResult:
    """Invoke the collector binary (or mock_collector.py in self-test mode) hermetically."""
    cmd = [str(ctx.collector_bin), *args]
    fault = inject_fault if inject_fault is not None else ctx.inject_fault
    if fault and ctx.self_test:
        cmd.extend(["--inject-fault", fault])

    env = _build_sanitized_env(env_overrides)
    if ctx.self_test:
        env.setdefault("PYTHONPATH", str(ctx.repo_root))

    start = time.monotonic()
    proc = subprocess.run(
        cmd,
        cwd=str(cwd or ctx.repo_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout_s,
        check=False,
    )
    elapsed = time.monotonic() - start
    return CollectorResult(
        returncode=proc.returncode,
        stdout=proc.stdout,
        stderr=proc.stderr,
        command=cmd,
        duration_s=elapsed,
    )


def run_collect(
    ctx: E2EContext,
    *,
    states: str = "ALL",
    with_tgp: bool = True,
    data_dir: Path | str,
    rollups_dir: Path | str,
    status_file: Path | str,
    env_overrides: Mapping[str, str] | None = None,
    timeout_s: float = 60.0,
    inject_fault: str | None = None,
) -> CollectorResult:
    args = ["collect", "--states", states]
    if with_tgp:
        args.append("--with-tgp")
    args.extend(
        [
            "--data-dir",
            str(data_dir),
            "--rollups-dir",
            str(rollups_dir),
            "--status-file",
            str(status_file),
        ]
    )
    return run_collector(
        ctx,
        args,
        env_overrides=env_overrides,
        timeout_s=timeout_s,
        inject_fault=inject_fault,
    )


def run_rollup(
    ctx: E2EContext,
    *,
    data_dir: Path | str,
    rollups_dir: Path | str,
    env_overrides: Mapping[str, str] | None = None,
    timeout_s: float = 60.0,
    inject_fault: str | None = None,
) -> CollectorResult:
    return run_collector(
        ctx,
        ["rollup", "--data-dir", str(data_dir), "--rollups-dir", str(rollups_dir)],
        env_overrides=env_overrides,
        timeout_s=timeout_s,
        inject_fault=inject_fault,
    )


def run_status(
    ctx: E2EContext,
    *,
    status_file: Path | str,
    fail_threshold: int | None = None,
    env_overrides: Mapping[str, str] | None = None,
    timeout_s: float = 30.0,
    inject_fault: str | None = None,
) -> CollectorResult:
    args = ["status", "--status-file", str(status_file)]
    if fail_threshold is not None:
        args.extend(["--fail-threshold", str(fail_threshold)])
    return run_collector(
        ctx,
        args,
        env_overrides=env_overrides,
        timeout_s=timeout_s,
        inject_fault=inject_fault,
    )


def run_smoke(
    ctx: E2EContext,
    *,
    states: str | None = None,
    env_overrides: Mapping[str, str] | None = None,
    timeout_s: float = 30.0,
    inject_fault: str | None = None,
) -> CollectorResult:
    args = ["smoke"]
    if states:
        args.extend(["--states", states])
    return run_collector(
        ctx,
        args,
        env_overrides=env_overrides,
        timeout_s=timeout_s,
        inject_fault=inject_fault,
    )


def run_hf_pull(
    ctx: E2EContext,
    *,
    data_dir: Path | str,
    repo: str | None = None,
    env_overrides: Mapping[str, str] | None = None,
    timeout_s: float = 60.0,
    inject_fault: str | None = None,
) -> CollectorResult:
    args = ["hf-pull", "--data-dir", str(data_dir)]
    if repo:
        args.extend(["--repo", repo])
    return run_collector(
        ctx,
        args,
        env_overrides=env_overrides,
        timeout_s=timeout_s,
        inject_fault=inject_fault,
    )


def run_hf_push(
    ctx: E2EContext,
    *,
    data_dir: Path | str,
    rollups_dir: Path | str | None = None,
    status_file: Path | str | None = None,
    repo: str | None = None,
    env_overrides: Mapping[str, str] | None = None,
    timeout_s: float = 60.0,
    inject_fault: str | None = None,
) -> CollectorResult:
    args = ["hf-push", "--data-dir", str(data_dir)]
    if rollups_dir is not None:
        args.extend(["--rollups-dir", str(rollups_dir)])
    if status_file is not None:
        args.extend(["--status-file", str(status_file)])
    if repo:
        args.extend(["--repo", repo])
    return run_collector(
        ctx,
        args,
        env_overrides=env_overrides,
        timeout_s=timeout_s,
        inject_fault=inject_fault,
    )
