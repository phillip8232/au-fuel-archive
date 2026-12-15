#!/usr/bin/env python3
"""Validate GitHub Actions workflows, secrets coverage, schedules, and companion metadata."""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from pathlib import Path
from typing import Any

import yaml

REQUIRED_WORKFLOWS = [
    "ci.yml",
    "collect-live.yml",
    "collect-daily.yml",
    "pages.yml",
    "release-zenodo.yml",
]

REQUIRED_SECRETS = [
    "NSW_API_KEY",
    "NSW_API_SECRET",
    "VIC_CONSUMER_ID",
    "QLD_SUBSCRIBER_TOKEN",
    "SA_SUBSCRIBER_TOKEN",
    "NT_USERNAME",
    "NT_TOKEN",
    "HF_TOKEN",
]


def extract_triggers(wf: dict[str, Any]) -> Any:
    """Handle PyYAML 1.1 parsing unquoted `on:` as boolean True."""
    if "on" in wf:
        return wf["on"]
    if True in wf:
        return wf[True]
    return None


def is_2_to_4h_cron(expr: str) -> bool:
    parts = expr.strip().split()
    if len(parts) != 5:
        return False
    hour = parts[1]
    if re.fullmatch(r"\*/[234]", hour):
        return True
    if "," in hour:
        try:
            return len([int(h) for h in hour.split(",")]) >= 6
        except ValueError:
            return False
    return False


def is_daily_cron(expr: str) -> bool:
    parts = expr.strip().split()
    if len(parts) != 5:
        return False
    minute, hour, dom, mon, dow = parts
    return (
        re.fullmatch(r"\d{1,2}", minute) is not None
        and re.fullmatch(r"\d{1,2}", hour) is not None
        and dom == "*"
        and mon == "*"
        and dow == "*"
    )


def validate_repo(repo_root: Path) -> list[str]:
    errors: list[str] = []
    wf_dir = repo_root / ".github" / "workflows"
    if not wf_dir.is_dir():
        return [f"Missing workflows directory: {wf_dir}"]

    for req in REQUIRED_WORKFLOWS:
        if not (wf_dir / req).is_file():
            errors.append(f"Missing required workflow file: .github/workflows/{req}")

    raw_by_name: dict[str, str] = {}
    parsed_by_name: dict[str, dict[str, Any]] = {}
    crons: list[str] = []

    for wf_path in sorted(wf_dir.glob("*.yml")):
        raw = wf_path.read_text(encoding="utf-8")
        raw_by_name[wf_path.name] = raw
        try:
            data = yaml.safe_load(raw)
        except yaml.YAMLError as exc:
            errors.append(f"{wf_path.name}: YAML parse error: {exc}")
            continue

        if not isinstance(data, dict):
            errors.append(f"{wf_path.name}: top-level YAML must be a mapping")
            continue

        parsed_by_name[wf_path.name] = data
        if not data.get("name"):
            errors.append(f"{wf_path.name}: missing top-level 'name'")

        triggers = extract_triggers(data)
        if not isinstance(triggers, (dict, list, str)) or not triggers:
            errors.append(f"{wf_path.name}: missing or empty 'on' triggers")
        elif isinstance(triggers, dict) and "schedule" in triggers:
            sched = triggers["schedule"]
            if isinstance(sched, list):
                for item in sched:
                    if isinstance(item, dict) and item.get("cron"):
                        crons.append(str(item["cron"]))

        jobs = data.get("jobs")
        if not isinstance(jobs, dict) or not jobs:
            errors.append(f"{wf_path.name}: missing or empty 'jobs'")
            continue

        for job_id, job in jobs.items():
            if not isinstance(job, dict):
                errors.append(f"{wf_path.name} job '{job_id}': must be mapping")
                continue
            if not job.get("runs-on"):
                errors.append(f"{wf_path.name} job '{job_id}': missing 'runs-on'")
            steps = job.get("steps")
            if not isinstance(steps, list) or not steps:
                errors.append(f"{wf_path.name} job '{job_id}': missing or empty 'steps'")

    all_text = "\n".join(raw_by_name.values())

    # CI checks
    ci_raw = raw_by_name.get("ci.yml", "")
    ci_triggers = extract_triggers(parsed_by_name.get("ci.yml", {})) or {}
    if not (isinstance(ci_triggers, dict) and "push" in ci_triggers and "pull_request" in ci_triggers):
        errors.append("ci.yml: must trigger on both push and pull_request")
    for expected_ci in (
        "Swatinem/rust-cache",
        "cargo fmt --check",
        "cargo clippy --all-targets -- -D warnings",
        "cargo test",
        "node --test tests_web/web.test.mjs",
        "python3 tests_web/validate_workflows.py",
    ):
        if expected_ci not in ci_raw:
            errors.append(f"ci.yml: missing '{expected_ci}'")

    # Live collection checks
    live_raw = raw_by_name.get("collect-live.yml", "")
    live_triggers = extract_triggers(parsed_by_name.get("collect-live.yml", {})) or {}
    if not (isinstance(live_triggers, dict) and "schedule" in live_triggers and "workflow_dispatch" in live_triggers):
        errors.append("collect-live.yml: must define schedule and workflow_dispatch")
    if not any(is_2_to_4h_cron(c) for c in crons):
        errors.append(f"Missing 2-4h cron schedule across workflows (found {crons})")
    for expected_live in ("Swatinem/rust-cache", "status.json", "actions/github-script", "--fail-threshold"):
        if expected_live not in live_raw:
            errors.append(f"collect-live.yml: missing '{expected_live}'")

    # Daily collection checks
    daily_raw = raw_by_name.get("collect-daily.yml", "")
    daily_triggers = extract_triggers(parsed_by_name.get("collect-daily.yml", {})) or {}
    if not (isinstance(daily_triggers, dict) and "schedule" in daily_triggers and "workflow_dispatch" in daily_triggers):
        errors.append("collect-daily.yml: must define schedule and workflow_dispatch")
    if not any(is_daily_cron(c) for c in crons):
        errors.append(f"Missing daily cron schedule across workflows (found {crons})")
    for expected_daily in ("Swatinem/rust-cache", "DAILY,TGP", "rollups", "status.json", "actions/github-script"):
        if expected_daily not in daily_raw:
            errors.append(f"collect-daily.yml: missing '{expected_daily}'")

    # Pages checks
    pages_raw = raw_by_name.get("pages.yml", "")
    pages_data = parsed_by_name.get("pages.yml", {})
    pages_perms = pages_data.get("permissions", {})
    if pages_perms.get("pages") != "write" or pages_perms.get("id-token") != "write":
        errors.append("pages.yml: permissions must include pages: write and id-token: write")
    for expected_pages in ("actions/configure-pages", "actions/upload-pages-artifact", "actions/deploy-pages"):
        if expected_pages not in pages_raw:
            errors.append(f"pages.yml: missing '{expected_pages}'")

    # Release / Zenodo checks
    zen_raw = raw_by_name.get("release-zenodo.yml", "")
    zen_triggers = extract_triggers(parsed_by_name.get("release-zenodo.yml", {})) or {}
    if not (isinstance(zen_triggers, dict) and "release" in zen_triggers and "schedule" in zen_triggers):
        errors.append("release-zenodo.yml: must define release and schedule triggers")
    for expected_zen in ("secrets.ZENODO_TOKEN", "CITATION.cff", ".zenodo.json"):
        if expected_zen not in zen_raw:
            errors.append(f"release-zenodo.yml: missing '{expected_zen}'")

    # Required secrets parity with e2e/lib/validators.py
    for sec in REQUIRED_SECRETS:
        if f"secrets.{sec}" not in all_text:
            errors.append(f"Missing required secret reference 'secrets.{sec}' across workflows")

    # Companion metadata sanity (if present)
    cff_path = repo_root / "CITATION.cff"
    if cff_path.is_file():
        try:
            cff = yaml.safe_load(cff_path.read_text(encoding="utf-8"))
            if not isinstance(cff, dict) or "cff-version" not in cff:
                errors.append("CITATION.cff: missing 'cff-version'")
        except yaml.YAMLError as exc:
            errors.append(f"CITATION.cff YAML error: {exc}")

    zen_path = repo_root / ".zenodo.json"
    if zen_path.is_file():
        try:
            zen = json.loads(zen_path.read_text(encoding="utf-8"))
            if "cc-by-4.0" not in str(zen.get("license", "")).lower():
                errors.append(".zenodo.json: license must be 'cc-by-4.0'")
        except json.JSONDecodeError as exc:
            errors.append(f".zenodo.json JSON error: {exc}")

    hf_sync_path = repo_root / "scripts" / "hf_sync.py"
    if hf_sync_path.is_file():
        try:
            ast.parse(hf_sync_path.read_text(encoding="utf-8"), filename=str(hf_sync_path))
        except SyntaxError as exc:
            errors.append(f"scripts/hf_sync.py syntax error: {exc}")
    else:
        errors.append("Missing scripts/hf_sync.py")

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate GitHub Actions workflows and metadata.")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parent.parent)
    args = parser.parse_args(argv)

    errors = validate_repo(args.repo_root.resolve())
    if errors:
        for err in errors:
            print(f"FAIL: {err}", file=sys.stderr)
        return 1

    print(f"OK: Validated {len(REQUIRED_WORKFLOWS)} workflows, secrets coverage, and metadata.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
