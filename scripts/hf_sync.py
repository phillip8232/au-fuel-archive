#!/usr/bin/env python3
"""Sync au-fuel-archive Parquet datasets, rollups, and status.json with Hugging Face Datasets.

Supports `huggingface_hub` when installed, with a pure Python stdlib `urllib` fallback
implementing the Hugging Face Hub tree listing, download, preupload, LFS upload, and commit APIs.
Tokens are never logged to stdout or stderr.
"""

from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Iterable

DEFAULT_REPO = "au-fuel-archive/au-fuel-prices"
DEFAULT_BASE_URL = "https://huggingface.co"


def _auth_headers(token: str | None) -> dict[str, str]:
    headers = {"User-Agent": "au-fuel-archive-hf-sync/0.1"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _is_selected_remote_file(
    rel_path: str,
    want_data: bool,
    want_rollups: bool,
    want_status: bool,
    include_current_month: bool,
    include_all_events: bool,
    current_ym_prefix: str,
) -> bool:
    if want_status and rel_path == "status.json":
        return True
    if want_rollups and rel_path.startswith("rollups/") and rel_path.endswith(".json"):
        return True
    if want_data:
        if rel_path in ("stations.parquet", "latest_state.parquet", "tgp_daily.parquet"):
            return True
        if rel_path.startswith("price_events/") and rel_path.endswith(".parquet"):
            if include_all_events:
                return True
            if include_current_month and rel_path.startswith(current_ym_prefix):
                return True
    return False


def _destination_for_remote(
    rel_path: str,
    data_dir: Path | None,
    rollups_dir: Path | None,
    status_file: Path | None,
) -> Path | None:
    if rel_path == "status.json" and status_file is not None:
        return status_file
    if rel_path.startswith("rollups/") and rollups_dir is not None:
        sub = rel_path[len("rollups/") :]
        return rollups_dir / sub
    if data_dir is not None and (
        rel_path in ("stations.parquet", "latest_state.parquet", "tgp_daily.parquet")
        or rel_path.startswith("price_events/")
    ):
        return data_dir / rel_path
    return None


def _list_remote_files_stdlib(base_url: str, repo: str, token: str | None) -> list[str]:
    encoded_repo = "/".join(urllib.parse.quote(p, safe="") for p in repo.split("/"))
    url = f"{base_url.rstrip('/')}/api/datasets/{encoded_repo}/tree/main?recursive=true"
    req = urllib.request.Request(url, headers=_auth_headers(token), method="GET")
    with urllib.request.urlopen(req, timeout=60) as resp:
        items = json.loads(resp.read().decode("utf-8"))
    return [item["path"] for item in items if item.get("type") == "file" and "path" in item]


def _download_file_stdlib(
    base_url: str, repo: str, remote_path: str, dest_path: Path, token: str | None
) -> None:
    encoded_repo = "/".join(urllib.parse.quote(p, safe="") for p in repo.split("/"))
    encoded_file = urllib.parse.quote(remote_path, safe="/")
    url = f"{base_url.rstrip('/')}/datasets/{encoded_repo}/resolve/main/{encoded_file}"
    req = urllib.request.Request(url, headers=_auth_headers(token), method="GET")
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_name(f".{dest_path.name}.part")
    try:
        with urllib.request.urlopen(req, timeout=120) as resp, part_path.open("wb") as fh:
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                fh.write(chunk)
        os.replace(part_path, dest_path)
    finally:
        if part_path.exists():
            part_path.unlink()


def cmd_pull(args: argparse.Namespace) -> int:
    now_utc = datetime.now(timezone.utc)
    ym_prefix = f"price_events/year={now_utc.year:04d}/month={now_utc.month:02d}/"
    want_data = args.data_dir is not None and not args.skip_parquet
    want_rollups = args.rollups_dir is not None
    want_status = args.status_file is not None

    if not (want_data or want_rollups or want_status):
        print("Nothing to pull: specify --data-dir, --rollups-dir, or --status-file.", file=sys.stderr)
        return 2

    try:
        try:
            from huggingface_hub import HfApi  # type: ignore

            api = HfApi(token=args.token, endpoint=args.base_url)
            remote_files = api.list_repo_files(repo_id=args.repo, repo_type="dataset")
            use_hf_hub = True
        except ImportError:
            remote_files = _list_remote_files_stdlib(args.base_url, args.repo, args.token)
            use_hf_hub = False
    except urllib.error.HTTPError as exc:
        if exc.code == 404 and args.allow_missing:
            print(f"Dataset repo {args.repo} not found (404); --allow-missing set, skipping pull.")
            return 0
        print(f"HTTP {exc.code} listing dataset repo {args.repo}", file=sys.stderr)
        return 1
    except Exception as exc:
        if args.allow_missing and ("404" in str(exc) or "Repository Not Found" in str(exc)):
            print(f"Dataset repo {args.repo} missing; --allow-missing set, skipping pull.")
            return 0
        print(f"Error listing dataset repo {args.repo}: {exc}", file=sys.stderr)
        return 1

    matched = [
        p
        for p in sorted(remote_files)
        if _is_selected_remote_file(
            p,
            want_data=want_data,
            want_rollups=want_rollups,
            want_status=want_status,
            include_current_month=args.include_current_month,
            include_all_events=args.include_all_events,
            current_ym_prefix=ym_prefix,
        )
    ]

    if not matched:
        print(f"No matching files found in {args.repo}.")
        return 0

    downloaded = 0
    for rel_path in matched:
        dest = _destination_for_remote(rel_path, args.data_dir, args.rollups_dir, args.status_file)
        if dest is None:
            continue
        try:
            if use_hf_hub:
                from huggingface_hub import hf_hub_download  # type: ignore

                cached = Path(
                    hf_hub_download(
                        repo_id=args.repo,
                        repo_type="dataset",
                        filename=rel_path,
                        token=args.token,
                        endpoint=args.base_url,
                    )
                )
                dest.parent.mkdir(parents=True, exist_ok=True)
                part_path = dest.with_name(f".{dest.name}.part")
                part_path.write_bytes(cached.read_bytes())
                os.replace(part_path, dest)
            else:
                _download_file_stdlib(args.base_url, args.repo, rel_path, dest, args.token)
            downloaded += 1
        except urllib.error.HTTPError as exc:
            if exc.code == 404 and args.allow_missing:
                continue
            print(f"HTTP {exc.code} downloading {rel_path}", file=sys.stderr)
            return 1

    print(f"Pulled {downloaded} file(s) from {args.repo}.")
    return 0


def _collect_upload_pairs(
    data_dir: Path | None, rollups_dir: Path | None, status_file: Path | None
) -> list[tuple[Path, str]]:
    pairs: list[tuple[Path, str]] = []
    if data_dir is not None and data_dir.is_dir():
        for name in ("stations.parquet", "latest_state.parquet", "tgp_daily.parquet"):
            candidate = data_dir / name
            if candidate.is_file():
                pairs.append((candidate, name))
        events_dir = data_dir / "price_events"
        if events_dir.is_dir():
            for path in sorted(events_dir.rglob("*.parquet")):
                if path.is_file():
                    rel = path.relative_to(data_dir).as_posix()
                    pairs.append((path, rel))

    if rollups_dir is not None and rollups_dir.is_dir():
        for path in sorted(rollups_dir.rglob("*.json")):
            if path.is_file():
                rel = f"rollups/{path.relative_to(rollups_dir).as_posix()}"
                pairs.append((path, rel))

    if status_file is not None and status_file.is_file():
        pairs.append((status_file, "status.json"))

    return pairs


def _push_stdlib(
    base_url: str,
    repo: str,
    token: str,
    pairs: Iterable[tuple[Path, str]],
    commit_message: str,
) -> None:
    pair_list = list(pairs)
    encoded_repo = "/".join(urllib.parse.quote(p, safe="") for p in repo.split("/"))
    base = base_url.rstrip("/")

    preupload_files = []
    for local_path, repo_path in pair_list:
        raw = local_path.read_bytes()
        sample = base64.b64encode(raw[:512]).decode("ascii")
        preupload_files.append({"path": repo_path, "size": len(raw), "sample": sample})

    pre_req = urllib.request.Request(
        f"{base}/api/datasets/{encoded_repo}/preupload/main",
        data=json.dumps({"files": preupload_files}).encode("utf-8"),
        headers={**_auth_headers(token), "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(pre_req, timeout=60) as resp:
        pre_info = json.loads(resp.read().decode("utf-8"))

    mode_by_path = {
        entry["path"]: entry for entry in pre_info.get("files", []) if "path" in entry
    }

    ndjson_lines = [
        json.dumps({"key": "header", "value": {"summary": commit_message, "description": ""}})
    ]

    for local_path, repo_path in pair_list:
        raw = local_path.read_bytes()
        entry = mode_by_path.get(repo_path, {})
        if entry.get("uploadMode") == "lfs":
            sha256_hex = hashlib.sha256(raw).hexdigest()
            batch_req = urllib.request.Request(
                f"{base}/datasets/{encoded_repo}.git/info/lfs/objects/batch",
                data=json.dumps(
                    {
                        "operation": "upload",
                        "transfers": ["basic"],
                        "objects": [{"oid": sha256_hex, "size": len(raw)}],
                    }
                ).encode("utf-8"),
                headers={
                    **_auth_headers(token),
                    "Accept": "application/vnd.git-lfs+json",
                    "Content-Type": "application/vnd.git-lfs+json",
                },
                method="POST",
            )
            with urllib.request.urlopen(batch_req, timeout=60) as bresp:
                batch_data = json.loads(bresp.read().decode("utf-8"))
            obj_info = (batch_data.get("objects") or [{}])[0]
            upload_action = (obj_info.get("actions") or {}).get("upload")
            if upload_action:
                up_headers = dict(upload_action.get("header") or {})
                up_req = urllib.request.Request(
                    upload_action["href"],
                    data=raw,
                    headers=up_headers,
                    method="PUT",
                )
                with urllib.request.urlopen(up_req, timeout=180):
                    pass
            ndjson_lines.append(
                json.dumps(
                    {
                        "key": "lfsFile",
                        "value": {"path": repo_path, "algo": "sha256", "oid": sha256_hex, "size": len(raw)},
                    }
                )
            )
        else:
            ndjson_lines.append(
                json.dumps(
                    {
                        "key": "file",
                        "value": {
                            "content": base64.b64encode(raw).decode("ascii"),
                            "path": repo_path,
                            "encoding": "base64",
                        },
                    }
                )
            )

    commit_body = ("\n".join(ndjson_lines) + "\n").encode("utf-8")
    commit_req = urllib.request.Request(
        f"{base}/api/datasets/{encoded_repo}/commit/main",
        data=commit_body,
        headers={**_auth_headers(token), "Content-Type": "application/x-ndjson"},
        method="POST",
    )
    with urllib.request.urlopen(commit_req, timeout=180):
        pass


def cmd_push(args: argparse.Namespace) -> int:
    pairs = _collect_upload_pairs(args.data_dir, args.rollups_dir, args.status_file)
    if args.dry_run:
        print(f"[dry-run] Target repo: {args.repo} ({len(pairs)} file(s))")
        for local_path, repo_path in pairs:
            print(f"  {local_path} -> {repo_path}")
        if not args.token and args.skip_if_no_token:
            print("[dry-run] No HF_TOKEN configured (--skip-if-no-token).")
        return 0

    if not args.token:
        if args.skip_if_no_token:
            print("HF_TOKEN not set; --skip-if-no-token active, skipping push.")
            return 0
        print("HF_TOKEN is required for push unless --dry-run or --skip-if-no-token is set.", file=sys.stderr)
        return 2

    if not pairs:
        print("No dataset, rollup, or status files found to push.")
        return 0

    try:
        from huggingface_hub import CommitOperationAdd, HfApi  # type: ignore

        api = HfApi(token=args.token, endpoint=args.base_url)
        ops = [
            CommitOperationAdd(path_in_repo=repo_path, path_or_fileobj=str(local_path))
            for local_path, repo_path in pairs
        ]
        api.create_commit(
            repo_id=args.repo,
            repo_type="dataset",
            operations=ops,
            commit_message=args.commit_message,
        )
    except ImportError:
        try:
            _push_stdlib(args.base_url, args.repo, args.token, pairs, args.commit_message)
        except urllib.error.HTTPError as exc:
            print(f"HTTP {exc.code} pushing to {args.repo}", file=sys.stderr)
            return 1
        except Exception as exc:
            print(f"Push to {args.repo} failed: {exc}", file=sys.stderr)
            return 1
    except Exception as exc:
        print(f"Push to {args.repo} failed: {exc}", file=sys.stderr)
        return 1

    print(f"Pushed {len(pairs)} file(s) to {args.repo}.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync au-fuel-archive Parquet datasets, rollups, and status.json with Hugging Face Datasets."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--repo", default=os.environ.get("HF_REPO") or DEFAULT_REPO, help="HF dataset repo (<owner>/<name>)")
        p.add_argument("--token", default=os.environ.get("HF_TOKEN"), help="HF access token (defaults to HF_TOKEN env)")
        p.add_argument("--base-url", default=os.environ.get("HF_BASE_URL") or DEFAULT_BASE_URL, help="HF Hub base URL")
        p.add_argument("--data-dir", type=Path, default=None, help="Local Parquet data directory")
        p.add_argument("--rollups-dir", type=Path, default=None, help="Local rollups JSON directory")
        p.add_argument("--status-file", type=Path, default=None, help="Local status.json path")

    p_pull = sub.add_parser("pull", help="Download state/rollups/Parquet files from Hugging Face")
    add_common(p_pull)
    p_pull.add_argument("--include-current-month", action="store_true", help="Pull current UTC month price_events partitions")
    p_pull.add_argument("--include-all-events", action="store_true", help="Pull all price_events partitions")
    p_pull.add_argument("--skip-parquet", action="store_true", help="Skip Parquet downloads (pull rollups/status only)")
    p_pull.add_argument("--allow-missing", action="store_true", help="Exit 0 when repo or files do not exist yet")
    p_pull.set_defaults(func=cmd_pull)

    p_push = sub.add_parser("push", help="Upload Parquet/rollups/status files to Hugging Face")
    add_common(p_push)
    p_push.add_argument("--commit-message", default="Update au-fuel-archive dataset", help="HF commit summary")
    p_push.add_argument("--dry-run", action="store_true", help="List files to upload without making network requests")
    p_push.add_argument("--skip-if-no-token", action="store_true", help="Exit 0 if HF_TOKEN is unset")
    p_push.set_defaults(func=cmd_push)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
