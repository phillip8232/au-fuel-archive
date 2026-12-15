"""Parquet inspection & schema assertion helpers for E2E tests."""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

from e2e.lib import parquet_codec

E2E_DIR = Path(__file__).resolve().parent.parent
PARQUET_INSPECT_DIR = E2E_DIR / "parquet_inspect"
PARQUET_INSPECT_BIN = PARQUET_INSPECT_DIR / "target" / "release" / "parquet_inspect"

# Canonical Parquet schemas matching PROJECT.md § 2
STATIONS_SCHEMA: list[tuple[str, str, bool]] = [
    ("station_id", "Utf8", False),
    ("state", "Utf8", False),
    ("brand_normalized", "Utf8", False),
    ("brand_raw", "Utf8", False),
    ("name", "Utf8", False),
    ("address", "Utf8", False),
    ("suburb", "Utf8", True),
    ("postcode", "Utf8", True),
    ("lat", "Float64", True),
    ("lng", "Float64", True),
    ("first_seen_utc", 'Timestamp(Microsecond, Some("UTC"))', False),
    ("last_seen_utc", 'Timestamp(Microsecond, Some("UTC"))', False),
]

PRICE_EVENTS_SCHEMA: list[tuple[str, str, bool]] = [
    ("station_id", "Utf8", False),
    ("state", "Utf8", False),
    ("fuel_type", "Utf8", False),
    ("price_cpl", "Float64", False),
    ("recorded_at_utc", 'Timestamp(Microsecond, Some("UTC"))', False),
    ("source_updated_at_utc", 'Timestamp(Microsecond, Some("UTC"))', True),
]

TGP_DAILY_SCHEMA: list[tuple[str, str, bool]] = [
    ("date", "Date32", False),
    ("terminal_city", "Utf8", False),
    ("fuel_type", "Utf8", False),
    ("tgp_cpl", "Float64", False),
    ("source", "Utf8", False),
]

LATEST_STATE_SCHEMA: list[tuple[str, str, bool]] = [
    ("station_id", "Utf8", False),
    ("state", "Utf8", False),
    ("fuel_type", "Utf8", False),
    ("price_cpl", "Float64", False),
    ("source_updated_at_utc", 'Timestamp(Microsecond, Some("UTC"))', True),
    ("last_seen_utc", 'Timestamp(Microsecond, Some("UTC"))', False),
]


def is_cargo_available() -> bool:
    """Return True iff both cargo and rustc are installed and runnable."""
    if not shutil.which("cargo") or not shutil.which("rustc"):
        return False
    try:
        res = subprocess.run(
            ["rustc", "--version"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        return res.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def validate_parquet_inspect_crate(crate_dir: Path | None = None) -> None:
    """Verify e2e/parquet_inspect/Cargo.toml and src/main.rs structural integrity."""
    root = crate_dir or PARQUET_INSPECT_DIR
    cargo_toml = root / "Cargo.toml"
    main_rs = root / "src" / "main.rs"
    if not cargo_toml.is_file():
        raise FileNotFoundError(f"Missing {cargo_toml}")
    if not main_rs.is_file():
        raise FileNotFoundError(f"Missing {main_rs}")

    toml_txt = cargo_toml.read_text(encoding="utf-8")
    for required in ("arrow-array", "arrow-schema", "parquet", "zstd", "serde", "serde_json"):
        if required not in toml_txt:
            raise ValueError(f"parquet_inspect Cargo.toml missing '{required}'")

    rs_txt = main_rs.read_text(encoding="utf-8")
    for required in (
        "SerializedFileReader",
        "ParquetRecordBatchReaderBuilder",
        "--dump-rows",
        "column_compressions",
    ):
        if required not in rs_txt:
            raise ValueError(f"parquet_inspect src/main.rs missing '{required}'")


def ensure_parquet_inspector_built(crate_dir: Path | None = None) -> Path:
    """Compile e2e/parquet_inspect in release mode under an flock if missing/stale."""
    root = crate_dir or PARQUET_INSPECT_DIR
    validate_parquet_inspect_crate(root)

    bin_path = root / "target" / "release" / "parquet_inspect"
    cargo_toml = root / "Cargo.toml"
    main_rs = root / "src" / "main.rs"
    lock_path = root / ".build.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    with open(lock_path, "w", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            needs_build = not bin_path.is_file() or not os.access(bin_path, os.X_OK)
            if not needs_build:
                bin_mtime = bin_path.stat().st_mtime
                if (
                    cargo_toml.stat().st_mtime > bin_mtime
                    or main_rs.stat().st_mtime > bin_mtime
                ):
                    needs_build = True
            if needs_build:
                res = subprocess.run(
                    [
                        "cargo",
                        "build",
                        "--release",
                        "--manifest-path",
                        str(cargo_toml),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=300,
                    check=False,
                )
                if res.returncode != 0:
                    raise RuntimeError(
                        f"Failed to build parquet_inspect:\n{res.stdout}\n{res.stderr}"
                    )
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    return bin_path


def inspect_parquet(
    path: Path | str,
    dump_rows: bool = False,
    self_test: bool | None = None,
    max_rows: int | None = None,
) -> dict[str, Any]:
    """Inspect a Parquet file via Rust parquet_inspect (or Python fallback in self-test if cargo absent)."""
    target_path = Path(path)
    if not target_path.is_file():
        raise FileNotFoundError(f"Parquet file not found: {target_path}")

    if self_test is None:
        self_test = os.environ.get("AU_FUEL_E2E_SELF_TEST", "0") == "1"

    if is_cargo_available():
        bin_path = ensure_parquet_inspector_built()
        cmd = [str(bin_path), str(target_path)]
        if dump_rows:
            cmd.append("--dump-rows")
        if max_rows is not None:
            cmd.extend(["--max-rows", str(max_rows)])
        res = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(
                f"parquet_inspect failed ({res.returncode}) on {target_path}: {res.stderr.strip()}"
            )
        return json.loads(res.stdout)

    if self_test:
        validate_parquet_inspect_crate()
        return parquet_codec.read_parquet_metadata_and_rows(
            target_path, dump_rows=dump_rows, max_rows=max_rows
        )

    raise RuntimeError(
        "rustc/cargo not available; real target mode requires Rust toolchain to run e2e/parquet_inspect"
    )


def assert_parquet_schema(
    info: dict[str, Any],
    expected_schema: list[tuple[str, str, bool]],
    require_zstd: bool = True,
) -> None:
    """Assert exact column order, names, Arrow types, nullability, and ZSTD compression."""
    actual_cols = [
        (col["name"], col["data_type"], bool(col["nullable"]))
        for col in info.get("schema", [])
    ]
    if actual_cols != expected_schema:
        raise AssertionError(
            f"Parquet schema mismatch:\n  expected: {expected_schema}\n  actual:   {actual_cols}"
        )

    if require_zstd and info.get("num_rows", 0) > 0:
        if info.get("compression") != "ZSTD":
            raise AssertionError(
                f"Expected ZSTD compression, got {info.get('compression')!r} "
                f"(columns={info.get('column_compressions')})"
            )
        col_codecs = info.get("column_compressions", {})
        for col_name, _, _ in expected_schema:
            if col_codecs.get(col_name) != "ZSTD":
                raise AssertionError(
                    f"Column '{col_name}' expected ZSTD compression, got {col_codecs.get(col_name)!r}"
                )
