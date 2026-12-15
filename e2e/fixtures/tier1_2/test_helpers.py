"""Shared Tier 1 & Tier 2 opaque-box test helpers (located outside e2e/tests/ to avoid discovery conflicts)."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from e2e.lib import parquet_helper

E2E_DIR = Path(__file__).resolve().parent.parent.parent
BASE_FIXTURES_DIR = E2E_DIR / "fixtures" / "base"
TIER12_FIXTURES_DIR = Path(__file__).resolve().parent
SELF_TEST_ASSETS_DIR = E2E_DIR / "lib" / "self_test_assets"


def load_base_json(name: str) -> Any:
    return json.loads((BASE_FIXTURES_DIR / name).read_text(encoding="utf-8"))


def load_base_text(name: str) -> str:
    return (BASE_FIXTURES_DIR / name).read_text(encoding="utf-8")


def load_t12_json(name: str) -> Any:
    return json.loads((TIER12_FIXTURES_DIR / name).read_text(encoding="utf-8"))


def load_t12_text(name: str) -> str:
    return (TIER12_FIXTURES_DIR / name).read_text(encoding="utf-8")


def find_price_events_files(data_dir: Path, state: str | None = None) -> list[Path]:
    pe_dir = data_dir / "price_events"
    if not pe_dir.is_dir():
        return []
    pattern = f"state={state}.parquet" if state else "*.parquet"
    return sorted(pe_dir.rglob(pattern))


def read_all_price_events(
    data_dir: Path, state: str | None = None, self_test: bool | None = None
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for pfile in find_price_events_files(data_dir, state=state):
        info = parquet_helper.inspect_parquet(pfile, dump_rows=True, self_test=self_test)
        parquet_helper.assert_parquet_schema(info, parquet_helper.PRICE_EVENTS_SCHEMA)
        rows.extend(info["rows"])
    return rows


def assert_all_canonical_parquets(
    data_dir: Path, *, require_tgp: bool = False, self_test: bool | None = None
) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    st_path = data_dir / "stations.parquet"
    ls_path = data_dir / "latest_state.parquet"
    tgp_path = data_dir / "tgp_daily.parquet"

    st_info = parquet_helper.inspect_parquet(st_path, dump_rows=True, self_test=self_test)
    parquet_helper.assert_parquet_schema(st_info, parquet_helper.STATIONS_SCHEMA)
    out["stations"] = st_info

    ls_info = parquet_helper.inspect_parquet(ls_path, dump_rows=True, self_test=self_test)
    parquet_helper.assert_parquet_schema(ls_info, parquet_helper.LATEST_STATE_SCHEMA)
    out["latest_state"] = ls_info

    if require_tgp or tgp_path.is_file():
        tgp_info = parquet_helper.inspect_parquet(tgp_path, dump_rows=True, self_test=self_test)
        parquet_helper.assert_parquet_schema(tgp_info, parquet_helper.TGP_DAILY_SCHEMA)
        out["tgp_daily"] = tgp_info

    for pf in find_price_events_files(data_dir):
        pe_info = parquet_helper.inspect_parquet(pf, dump_rows=True, self_test=self_test)
        parquet_helper.assert_parquet_schema(pe_info, parquet_helper.PRICE_EVENTS_SCHEMA)
        out[pf.name] = pe_info

    return out


def clone_json(obj: Any) -> Any:
    return copy.deepcopy(obj)
