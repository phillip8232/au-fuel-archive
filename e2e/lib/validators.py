"""Structural and schema validators for GitHub Actions workflows, legal docs, rollups, and status.json."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import jsonschema
import yaml

REQUIRED_CAPITALS = [
    "Sydney",
    "Melbourne",
    "Brisbane",
    "Perth",
    "Adelaide",
    "Hobart",
    "Darwin",
]
REQUIRED_FUELS = ["U91", "E10", "DL"]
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
STATE_SECRETS = [s for s in REQUIRED_SECRETS if s != "HF_TOKEN"]


@dataclass
class ValidationResult:
    ok: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)


def _extract_triggers(wf_obj: dict[str, Any]) -> Any:
    if "on" in wf_obj:
        return wf_obj["on"]
    if True in wf_obj:
        return wf_obj[True]
    return None


def _is_2_to_4h_cron(expr: str) -> bool:
    parts = expr.strip().split()
    if len(parts) != 5:
        return False
    hour = parts[1]
    if re.fullmatch(r"\*/[234]", hour):
        return True
    if "," in hour:
        try:
            hours = sorted(int(h) for h in hour.split(","))
            if len(hours) >= 6:
                return True
        except ValueError:
            pass
    return False


def _is_daily_cron(expr: str) -> bool:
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


def validate_workflows(workflows_dir: Path | str) -> ValidationResult:
    """Validate .github/workflows/*.yml structure and CI/hybrid-schedule/issue/pages coverage."""
    wf_dir = Path(workflows_dir)
    if not wf_dir.is_dir():
        return ValidationResult(ok=False, errors=[f"Workflows dir missing: {wf_dir}"])

    files = sorted(list(wf_dir.glob("*.yml")) + list(wf_dir.glob("*.yaml")))
    if not files:
        return ValidationResult(ok=False, errors=[f"No workflow YAML files in {wf_dir}"])

    errors: list[str] = []
    crons: list[str] = []
    combined_text_parts: list[str] = []

    for wf_path in files:
        raw = wf_path.read_text(encoding="utf-8")
        combined_text_parts.append(raw)
        try:
            parsed = yaml.safe_load(raw)
        except yaml.YAMLError as exc:
            errors.append(f"{wf_path.name}: YAML parse error: {exc}")
            continue

        if not isinstance(parsed, dict):
            errors.append(f"{wf_path.name}: top-level YAML must be a mapping")
            continue

        if not parsed.get("name"):
            errors.append(f"{wf_path.name}: missing top-level 'name'")

        triggers = _extract_triggers(parsed)
        if not triggers:
            errors.append(f"{wf_path.name}: missing 'on' triggers")
        elif isinstance(triggers, dict) and "schedule" in triggers:
            sched_list = triggers["schedule"]
            if isinstance(sched_list, list):
                for item in sched_list:
                    if isinstance(item, dict) and item.get("cron"):
                        crons.append(str(item["cron"]))

        jobs = parsed.get("jobs")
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

    all_text = "\n".join(combined_text_parts)

    if "Swatinem/rust-cache" not in all_text and not (
        "actions/cache" in all_text and ("cargo" in all_text or "target" in all_text)
    ):
        errors.append("Missing Rust caching (Swatinem/rust-cache or actions/cache)")

    if not any(_is_2_to_4h_cron(c) for c in crons):
        errors.append(f"Missing 2-4h live collection cron schedule (found crons: {crons})")

    if not any(_is_daily_cron(c) for c in crons):
        errors.append(f"Missing daily 24h collection cron schedule (found crons: {crons})")

    for sec in REQUIRED_SECRETS:
        if f"secrets.{sec}" not in all_text:
            errors.append(f"Missing secret reference 'secrets.{sec}' across workflows")

    if "status.json" not in all_text:
        errors.append("Missing status.json reference across workflows")

    if not (
        "actions/github-script" in all_text
        or "issues.create" in all_text
        or "gh issue" in all_text
    ):
        errors.append("Missing consecutive-failure GitHub Issue automation")

    if "actions/deploy-pages" not in all_text and "peaceiris/actions-gh-pages" not in all_text:
        errors.append("Missing GitHub Pages deployment action")

    if "cargo test" not in all_text:
        errors.append("Missing 'cargo test' in CI workflow")

    return ValidationResult(
        ok=len(errors) == 0,
        errors=errors,
        details={"files": [f.name for f in files], "crons": crons},
    )


def validate_legal_docs(repo_root: Path | str) -> ValidationResult:
    """Validate MIT/Apache-2.0 licenses, CC-BY 4.0 DATA_LICENSE, ATTRIBUTION.md, API_REGISTRATION.md, CITATION.cff, .zenodo.json, README.md."""
    root = Path(repo_root)
    errors: list[str] = []

    mit_path = root / "LICENSE-MIT"
    apache_path = root / "LICENSE-APACHE"
    if not mit_path.is_file() or "permission is hereby granted" not in mit_path.read_text(encoding="utf-8").lower():
        errors.append("Missing or invalid LICENSE-MIT")
    if not apache_path.is_file() or "apache license" not in apache_path.read_text(encoding="utf-8").lower():
        errors.append("Missing or invalid LICENSE-APACHE")

    data_lic = root / "DATA_LICENSE"
    if not data_lic.is_file():
        errors.append("Missing DATA_LICENSE")
    else:
        dl_txt = data_lic.read_text(encoding="utf-8").lower()
        if "creative commons" not in dl_txt or ("4.0" not in dl_txt and "cc-by" not in dl_txt):
            errors.append("DATA_LICENSE must declare CC-BY 4.0")

    attr_path = root / "ATTRIBUTION.md"
    if not attr_path.is_file():
        errors.append("Missing ATTRIBUTION.md")
    else:
        attr_low = attr_path.read_text(encoding="utf-8").lower()
        required_mentions = [
            ("NSW FuelCheck", ("nsw", "fuelcheck")),
            ("TAS FuelCheck", ("tas", "tasmania")),
            ("VIC Servo Saver", ("vic", "servo saver")),
            ("QLD Fuel Price Reporting", ("qld", "queensland")),
            ("WA FuelWatch", ("wa", "fuelwatch")),
            ("SA Fuel Pricing", ("sa", "south australia")),
            ("NT MyFuel", ("nt", "myfuel")),
            ("AIP Terminal Gate Prices", ("aip", "terminal gate")),
        ]
        for label, keys in required_mentions:
            if not all(k in attr_low for k in keys):
                errors.append(f"ATTRIBUTION.md missing attribution for {label}")

    reg_path = root / "docs" / "API_REGISTRATION.md"
    if not reg_path.is_file():
        errors.append("Missing docs/API_REGISTRATION.md")
    else:
        reg_txt = reg_path.read_text(encoding="utf-8")
        reg_low = reg_txt.lower()
        for st in ("nsw", "tas", "vic", "qld", "wa", "sa", "nt"):
            if st not in reg_low:
                errors.append(f"docs/API_REGISTRATION.md missing jurisdiction '{st.upper()}'")
        for sec in STATE_SECRETS:
            if sec not in reg_txt:
                errors.append(f"docs/API_REGISTRATION.md missing secret name '{sec}'")

    cff_path = root / "CITATION.cff"
    if not cff_path.is_file():
        errors.append("Missing CITATION.cff")
    else:
        try:
            cff = yaml.safe_load(cff_path.read_text(encoding="utf-8"))
            if not isinstance(cff, dict) or "cff-version" not in cff:
                errors.append("CITATION.cff missing 'cff-version'")
        except yaml.YAMLError as exc:
            errors.append(f"CITATION.cff YAML error: {exc}")

    zenodo_path = root / ".zenodo.json"
    if not zenodo_path.is_file():
        errors.append("Missing .zenodo.json")
    else:
        try:
            zen = json.loads(zenodo_path.read_text(encoding="utf-8"))
            if "cc-by-4.0" not in str(zen.get("license", "")).lower():
                errors.append(".zenodo.json missing 'cc-by-4.0' license")
        except json.JSONDecodeError as exc:
            errors.append(f".zenodo.json JSON error: {exc}")

    readme_path = root / "README.md"
    if not readme_path.is_file() or len(readme_path.read_text(encoding="utf-8").strip()) < 20:
        errors.append("Missing or empty README.md")

    return ValidationResult(ok=len(errors) == 0, errors=errors)


_INDEX_SCHEMA = {
    "type": "object",
    "required": ["generated_at_utc", "dataset_url", "fuels", "cities"],
    "properties": {
        "generated_at_utc": {"type": "string", "minLength": 10},
        "dataset_url": {"type": "string", "pattern": "^https://huggingface\\.co/datasets/"},
        "fuels": {"type": "array", "items": {"type": "string"}},
        "cities": {
            "type": "array",
            "minItems": 7,
            "items": {
                "type": "object",
                "required": ["city", "slug", "state", "file"],
                "properties": {
                    "city": {"type": "string"},
                    "slug": {"type": "string"},
                    "state": {"type": "string"},
                    "file": {"type": "string"},
                    "latest_date": {"type": ["string", "null"]},
                    "days_count": {"type": "integer", "minimum": 0},
                },
            },
        },
    },
}

_DAY_ITEM_SCHEMA = {
    "type": "object",
    "required": [
        "date",
        "fuel_type",
        "median_cpl",
        "min_cpl",
        "max_cpl",
        "station_count",
        "tgp_cpl",
        "margin_median_cpl",
    ],
    "properties": {
        "date": {"type": "string", "pattern": "^\\d{4}-\\d{2}-\\d{2}$"},
        "fuel_type": {"type": "string", "enum": REQUIRED_FUELS},
        "median_cpl": {"type": "number", "minimum": 0},
        "min_cpl": {"type": "number", "minimum": 0},
        "max_cpl": {"type": "number", "minimum": 0},
        "station_count": {"type": "integer", "minimum": 0},
        "tgp_cpl": {"type": ["number", "null"]},
        "margin_median_cpl": {"type": ["number", "null"]},
    },
}

_CITY_SCHEMA = {
    "type": "object",
    "required": ["city", "slug", "state", "generated_at_utc", "days"],
    "properties": {
        "city": {"type": "string", "enum": REQUIRED_CAPITALS},
        "slug": {"type": "string"},
        "state": {"type": "string"},
        "generated_at_utc": {"type": "string", "minLength": 10},
        "days": {"type": "array", "items": _DAY_ITEM_SCHEMA},
    },
}

_DAILY_SCHEMA = {
    "type": "object",
    "required": ["generated_at_utc", "series"],
    "properties": {
        "generated_at_utc": {"type": "string", "minLength": 10},
        "series": {"type": "array", "items": _DAY_ITEM_SCHEMA},
    },
}

_STATUS_SCHEMA = {
    "type": "object",
    "required": ["generated_at_utc", "overall_status", "adapters"],
    "properties": {
        "generated_at_utc": {"type": "string", "minLength": 10},
        "overall_status": {"type": "string", "enum": ["ok", "degraded", "error"]},
        "adapters": {
            "type": "object",
            "additionalProperties": {
                "type": "object",
                "required": [
                    "state",
                    "status",
                    "station_count",
                    "price_count",
                    "changed_events",
                    "consecutive_failures",
                    "last_success_utc",
                    "last_error",
                ],
                "properties": {
                    "state": {"type": "string"},
                    "status": {"type": "string", "enum": ["ok", "error", "skipped"]},
                    "station_count": {"type": "integer", "minimum": 0},
                    "price_count": {"type": "integer", "minimum": 0},
                    "changed_events": {"type": "integer", "minimum": 0},
                    "consecutive_failures": {"type": "integer", "minimum": 0},
                    "last_success_utc": {"type": ["string", "null"]},
                    "last_error": {"type": ["string", "null"]},
                },
            },
        },
    },
}


def _check_day_invariants(item: dict[str, Any], errors: list[str], prefix: str) -> None:
    mn = float(item["min_cpl"])
    med = float(item["median_cpl"])
    mx = float(item["max_cpl"])
    if not (mn <= med <= mx):
        errors.append(f"{prefix}: expected min_cpl <= median_cpl <= max_cpl ({mn} <= {med} <= {mx})")
    tgp = item.get("tgp_cpl")
    margin = item.get("margin_median_cpl")
    if tgp is not None and margin is not None:
        expected = med - float(tgp)
        if abs(float(margin) - expected) > 0.05:
            errors.append(
                f"{prefix}: margin_median_cpl={margin} != median_cpl - tgp_cpl ({expected:.3f})"
            )


def validate_rollup_json(path: Path | str) -> ValidationResult:
    """Validate rollups/index.json, rollups/cities/<slug>.json, or rollups/daily.json."""
    p = Path(path)
    if not p.is_file():
        return ValidationResult(ok=False, errors=[f"Missing rollup JSON: {p}"])
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return ValidationResult(ok=False, errors=[f"{p.name}: invalid JSON: {exc}"])

    errors: list[str] = []
    try:
        if "cities" in data:
            jsonschema.validate(data, _INDEX_SCHEMA)
            found_cities = {c["city"] for c in data["cities"]}
            for cap in REQUIRED_CAPITALS:
                if cap not in found_cities:
                    errors.append(f"{p.name}: missing capital city '{cap}'")
            for f in REQUIRED_FUELS:
                if f not in data["fuels"]:
                    errors.append(f"{p.name}: missing fuel '{f}'")
        elif "days" in data:
            jsonschema.validate(data, _CITY_SCHEMA)
            for idx, item in enumerate(data["days"]):
                _check_day_invariants(item, errors, f"{p.name}[{idx}]")
        elif "series" in data:
            jsonschema.validate(data, _DAILY_SCHEMA)
            for idx, item in enumerate(data["series"]):
                _check_day_invariants(item, errors, f"{p.name}[{idx}]")
        else:
            errors.append(f"{p.name}: unrecognized rollup JSON shape")
    except jsonschema.ValidationError as exc:
        errors.append(f"{p.name}: schema violation: {exc.message}")

    return ValidationResult(ok=len(errors) == 0, errors=errors)


def validate_status_json(path: Path | str) -> ValidationResult:
    """Validate status.json schema and overall_status consistency."""
    p = Path(path)
    if not p.is_file():
        return ValidationResult(ok=False, errors=[f"Missing status.json: {p}"])
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return ValidationResult(ok=False, errors=[f"status.json: invalid JSON: {exc}"])

    errors: list[str] = []
    try:
        jsonschema.validate(data, _STATUS_SCHEMA)
    except jsonschema.ValidationError as exc:
        errors.append(f"status.json schema violation: {exc.message}")
        return ValidationResult(ok=False, errors=errors)

    adapters = data.get("adapters", {})
    err_count = sum(1 for a in adapters.values() if a.get("status") == "error")
    ok_count = sum(1 for a in adapters.values() if a.get("status") == "ok")
    overall = data.get("overall_status")
    if err_count == 0 and ok_count > 0 and overall != "ok":
        errors.append(f"overall_status={overall!r} inconsistent with 0 errors")
    elif err_count > 0 and ok_count > 0 and overall != "degraded":
        errors.append(f"overall_status={overall!r} expected 'degraded' when partial failures exist")
    elif err_count > 0 and ok_count == 0 and overall != "error":
        errors.append(f"overall_status={overall!r} expected 'error' when all adapters failed")

    return ValidationResult(ok=len(errors) == 0, errors=errors)
