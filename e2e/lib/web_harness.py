"""Static HTTP server + headless Chromium CDP verification harness for web/."""

from __future__ import annotations

import json
import mimetypes
import subprocess
import threading
import urllib.parse
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

CDP_DRIVER_PATH = Path(__file__).resolve().parent / "_cdp_driver.mjs"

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


@dataclass
class WebCheckResult:
    ok: bool
    console_errors: list[str] = field(default_factory=list)
    page_errors: list[str] = field(default_factory=list)
    failed_requests: list[dict[str, Any]] = field(default_factory=list)
    dom_html: str = ""
    extracted_data: dict[str, Any] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


def _serve_file(path: Path) -> tuple[int, str, bytes]:
    if not path.is_file():
        return 404, "text/plain; charset=utf-8", b"Not Found"
    ctype, _ = mimetypes.guess_type(str(path))
    if path.suffix == ".mjs" or path.suffix == ".js":
        ctype = "application/javascript; charset=utf-8"
    elif path.suffix == ".json":
        ctype = "application/json; charset=utf-8"
    elif path.suffix == ".css":
        ctype = "text/css; charset=utf-8"
    elif path.suffix == ".html":
        ctype = "text/html; charset=utf-8"
    return 200, ctype or "application/octet-stream", path.read_bytes()


def verify_dashboard(
    web_dir: Path | str,
    rollups_dir: Path | str,
    status_file: Path | str,
    query_params: dict[str, str] | None = None,
    interactive: bool = True,
) -> WebCheckResult:
    """Serve web_dir with virtual /rollups/* and /status.json overlays and inspect via Chromium CDP."""
    web_root = Path(web_dir).resolve()
    rollups_root = Path(rollups_dir).resolve()
    status_path = Path(status_file).resolve()

    if not web_root.is_dir():
        return WebCheckResult(ok=False, errors=[f"Missing web_dir: {web_root}"])

    class OverlayHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            req_path = urllib.parse.unquote(parsed.path)
            status_code = 404
            ctype = "text/plain; charset=utf-8"
            body = b"Not Found"

            if req_path in ("/status.json", "/rollups/status.json"):
                status_code, ctype, body = _serve_file(status_path)
            elif req_path.startswith("/rollups/"):
                rel = req_path[len("/rollups/") :].lstrip("/")
                candidate = (rollups_root / rel).resolve()
                if candidate == rollups_root or rollups_root in candidate.parents:
                    status_code, ctype, body = _serve_file(candidate)
            else:
                rel = "index.html" if req_path in ("", "/") else req_path.lstrip("/")
                candidate = (web_root / rel).resolve()
                if candidate == web_root or web_root in candidate.parents:
                    status_code, ctype, body = _serve_file(candidate)

            self.send_response(status_code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

    class _Server(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    srv = _Server(("127.0.0.1", 0), OverlayHandler)
    port = int(srv.server_address[1])
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()

    try:
        url = f"http://127.0.0.1:{port}/"
        if query_params:
            url += "?" + urllib.parse.urlencode(query_params)
        cmd = ["node", str(CDP_DRIVER_PATH), url]
        if interactive:
            cmd.append("--interactive")
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        if proc.returncode != 0:
            return WebCheckResult(
                ok=False,
                errors=[
                    f"CDP driver exited {proc.returncode}: {proc.stderr.strip()}"
                ],
            )
        payload = json.loads(proc.stdout)
    finally:
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=2.0)

    console_errors = payload.get("console_errors", [])
    page_errors = payload.get("page_errors", [])
    failed_requests = payload.get("failed_requests", [])
    dom_html = payload.get("dom_html", "")
    extracted = payload.get("extracted_data", {})

    errors: list[str] = []
    if console_errors:
        errors.append(f"Console errors: {console_errors}")
    if page_errors:
        errors.append(f"Uncaught page errors: {page_errors}")
    if failed_requests:
        errors.append(f"Failed HTTP requests: {failed_requests}")
    if not extracted.get("hf_links"):
        errors.append("No Hugging Face Datasets link found in rendered DOM")

    city_tokens = " ".join(
        f"{c.get('value', '')} {c.get('text', '')}"
        for c in extracted.get("city_options", [])
    ).lower()
    missing_cities = [c for c in REQUIRED_CAPITALS if c.lower() not in city_tokens]
    if missing_cities:
        errors.append(f"Missing capital cities in selector: {missing_cities}")

    fuel_tokens = " ".join(
        f"{f.get('value', '')} {f.get('text', '')}"
        for f in extracted.get("fuel_options", [])
    ).upper()
    missing_fuels = [f for f in REQUIRED_FUELS if f not in fuel_tokens]
    if missing_fuels:
        errors.append(f"Missing fuels in selector: {missing_fuels}")

    if not extracted.get("has_chart"):
        errors.append("No chart element (svg/canvas/[data-chart]) rendered")

    if interactive:
        checks = extracted.get("matrix_checks", [])
        if len(checks) < len(REQUIRED_CAPITALS) * len(REQUIRED_FUELS):
            errors.append(
                f"Expected {len(REQUIRED_CAPITALS) * len(REQUIRED_FUELS)} interactive matrix checks, got {len(checks)}"
            )
        for chk in checks:
            if not chk.get("chart_present"):
                errors.append(
                    f"Chart missing during interactive switch ({chk.get('city')}, {chk.get('fuel')})"
                )

    return WebCheckResult(
        ok=len(errors) == 0,
        console_errors=console_errors,
        page_errors=page_errors,
        failed_requests=failed_requests,
        dom_html=dom_html,
        extracted_data=extracted,
        errors=errors,
    )
