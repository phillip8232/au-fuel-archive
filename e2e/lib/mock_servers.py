"""Hermetic ephemeral HTTP mock servers for all 7 Australian fuel APIs, AIP TGP, and Hugging Face."""

from __future__ import annotations

import base64
import copy
import datetime as dt
import fnmatch
import hashlib
import html
import json
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Literal

DEFAULT_FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "base"


@dataclass
class RecordedRequest:
    timestamp_utc: str
    method: str
    path: str
    raw_path: str
    query: dict[str, list[str]]
    headers: dict[str, str]
    body_bytes: bytes
    body_text: str
    body_json: Any | None
    body_form: dict[str, list[str]] | None


@dataclass
class FaultRule:
    route_pattern: str = "*"
    status: int = 500
    body: bytes | str | dict[str, Any] | None = None
    headers: dict[str, str] | None = None
    delay_s: float = 0.0
    count: int | None = None
    malformed: Literal[
        "truncated_json", "invalid_json", "invalid_xml", "invalid_html", "empty"
    ] | None = None


class BaseMockServer:
    """Base ephemeral ThreadingHTTPServer with request logging, overrides, and fault injection."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._requests: list[RecordedRequest] = []
        self._payloads: dict[str, Any] = {}
        self._overrides: dict[
            str, Callable[[RecordedRequest], tuple[int, dict[str, str], bytes]]
        ] = {}
        self._faults: list[FaultRule] = []
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self.port: int = 0
        self.url: str = ""

    def start(self) -> None:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                return

            def _handle(self, method: str) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                content_len = int(self.headers.get("Content-Length", "0") or "0")
                body_bytes = self.rfile.read(content_len) if content_len > 0 else b""
                headers_lower = {k.lower(): v for k, v in self.headers.items()}
                body_text = body_bytes.decode("utf-8", errors="replace")

                body_json = None
                body_form = None
                ctype = headers_lower.get("content-type", "").lower()
                if body_bytes:
                    if "application/json" in ctype or body_text.lstrip().startswith(
                        ("{", "[")
                    ):
                        try:
                            body_json = json.loads(body_text)
                        except json.JSONDecodeError:
                            body_json = None
                    if "application/x-www-form-urlencoded" in ctype:
                        body_form = urllib.parse.parse_qs(
                            body_text, keep_blank_values=True
                        )

                req = RecordedRequest(
                    timestamp_utc=dt.datetime.now(dt.timezone.utc).strftime(
                        "%Y-%m-%dT%H:%M:%S.%fZ"
                    ),
                    method=method,
                    path=parsed.path,
                    raw_path=self.path,
                    query=urllib.parse.parse_qs(parsed.query, keep_blank_values=True),
                    headers=headers_lower,
                    body_bytes=body_bytes,
                    body_text=body_text,
                    body_json=body_json,
                    body_form=body_form,
                )

                with outer._lock:
                    outer._requests.append(req)
                    fault = outer._pop_matching_fault(req.path)
                    override_fn = outer._find_override(req.path)

                if fault is not None:
                    if fault.delay_s > 0:
                        time.sleep(fault.delay_s)
                    status, resp_headers, resp_body = outer._render_fault(fault)
                elif override_fn is not None:
                    status, resp_headers, resp_body = override_fn(req)
                else:
                    status, resp_headers, resp_body = outer.handle_request(req)

                if method == "HEAD":
                    send_body = b""
                else:
                    send_body = resp_body

                self.send_response(status)
                has_cl = any(k.lower() == "content-length" for k in resp_headers)
                for k, v in resp_headers.items():
                    self.send_header(k, v)
                if not has_cl:
                    self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if send_body:
                    try:
                        self.wfile.write(send_body)
                    except (BrokenPipeError, ConnectionResetError):
                        pass

            def do_GET(self) -> None:
                self._handle("GET")

            def do_HEAD(self) -> None:
                self._handle("HEAD")

            def do_POST(self) -> None:
                self._handle("POST")

            def do_PUT(self) -> None:
                self._handle("PUT")

            def do_DELETE(self) -> None:
                self._handle("DELETE")

        class _ReuseThreadingServer(ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        self._server = _ReuseThreadingServer(("127.0.0.1", 0), Handler)
        self.port = int(self._server.server_address[1])
        self.url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name=f"mock-{self.__class__.__name__}-{self.port}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    @property
    def requests(self) -> list[RecordedRequest]:
        with self._lock:
            return list(self._requests)

    def clear_requests(self) -> None:
        with self._lock:
            self._requests.clear()

    def set_payload(self, key: str, value: Any) -> None:
        with self._lock:
            self._payloads[key] = copy.deepcopy(value)

    def get_payload(self, key: str, default: Any = None) -> Any:
        with self._lock:
            return copy.deepcopy(self._payloads.get(key, default))

    def set_override(
        self,
        path_prefix: str,
        handler_fn: Callable[[RecordedRequest], tuple[int, dict[str, str], bytes]],
    ) -> None:
        with self._lock:
            self._overrides[path_prefix] = handler_fn

    def clear_overrides(self) -> None:
        with self._lock:
            self._overrides.clear()

    def _find_override(
        self, path: str
    ) -> Callable[[RecordedRequest], tuple[int, dict[str, str], bytes]] | None:
        for prefix, fn in self._overrides.items():
            if path.startswith(prefix):
                return fn
        return None

    def inject_fault(
        self,
        route_pattern: str = "*",
        status: int = 500,
        body: bytes | str | dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        delay_s: float = 0.0,
        count: int | None = None,
        malformed: Literal[
            "truncated_json", "invalid_json", "invalid_xml", "invalid_html", "empty"
        ]
        | None = None,
    ) -> None:
        with self._lock:
            self._faults.append(
                FaultRule(
                    route_pattern=route_pattern,
                    status=status,
                    body=body,
                    headers=dict(headers) if headers else None,
                    delay_s=delay_s,
                    count=count,
                    malformed=malformed,
                )
            )

    def clear_faults(self) -> None:
        with self._lock:
            self._faults.clear()

    def _pop_matching_fault(self, path: str) -> FaultRule | None:
        for idx, rule in enumerate(self._faults):
            if fnmatch.fnmatch(path, rule.route_pattern) or rule.route_pattern == "*":
                matched = copy.copy(rule)
                if rule.count is not None:
                    rule.count -= 1
                    if rule.count <= 0:
                        self._faults.pop(idx)
                return matched
        return None

    def _render_fault(self, fault: FaultRule) -> tuple[int, dict[str, str], bytes]:
        hdrs: dict[str, str] = {"Content-Type": "application/json"}
        if fault.headers:
            hdrs.update(fault.headers)

        if fault.malformed is not None:
            status = 200 if fault.status == 500 else fault.status
            if fault.malformed == "truncated_json":
                return status, hdrs, b'{"stations": [{"code": "1001"'
            if fault.malformed == "invalid_json":
                return status, hdrs, b"{not valid json!!!"
            if fault.malformed == "invalid_xml":
                hdrs["Content-Type"] = "application/rss+xml; charset=utf-8"
                return status, hdrs, b"<rss><channel><item><title>unclosed"
            if fault.malformed == "invalid_html":
                hdrs["Content-Type"] = "text/html; charset=utf-8"
                return status, hdrs, b"<html><body><p>No tables here</p></body></html>"
            if fault.malformed == "empty":
                return status, hdrs, b""

        if fault.body is None:
            payload = json.dumps({"error": f"Injected fault HTTP {fault.status}"}).encode(
                "utf-8"
            )
        elif isinstance(fault.body, dict):
            payload = json.dumps(fault.body).encode("utf-8")
        elif isinstance(fault.body, str):
            payload = fault.body.encode("utf-8")
        else:
            payload = fault.body
        return fault.status, hdrs, payload

    @staticmethod
    def _json_response(
        status: int, obj: Any, extra_headers: dict[str, str] | None = None
    ) -> tuple[int, dict[str, str], bytes]:
        hdrs = {"Content-Type": "application/json; charset=utf-8"}
        if extra_headers:
            hdrs.update(extra_headers)
        return status, hdrs, json.dumps(obj).encode("utf-8")

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        return self._json_response(404, {"error": f"Unhandled route: {req.path}"})


# ---------------------------------------------------------------------------
# 1. NSW + TAS FuelCheck V2 Mock Server
# ---------------------------------------------------------------------------


class NswMockServer(BaseMockServer):
    def __init__(
        self,
        fixtures_dir: Path,
        api_key: str,
        api_secret: str,
        require_auth: bool = True,
    ) -> None:
        super().__init__()
        self.api_key = api_key
        self.api_secret = api_secret
        self.require_auth = require_auth
        self.token = "mock-nsw-access-token"
        self.not_modified_since: bool | str = False
        self.set_payload(
            "prices",
            json.loads((fixtures_dir / "nsw_tas_prices.json").read_text(encoding="utf-8")),
        )
        self.set_payload(
            "lovs",
            json.loads((fixtures_dir / "nsw_tas_lovs.json").read_text(encoding="utf-8")),
        )

    def set_not_modified_since(self, value: bool | str) -> None:
        with self._lock:
            self.not_modified_since = value

    def _check_bearer_and_headers(
        self, req: RecordedRequest
    ) -> tuple[int, dict[str, str], bytes] | None:
        if not self.require_auth:
            return None
        auth = req.headers.get("authorization", "")
        if auth != f"Bearer {self.token}":
            return self._json_response(
                401, {"ErrorCode": "invalid_token", "Error": "Unauthorized"}
            )
        if req.headers.get("apikey") != self.api_key:
            return self._json_response(
                401, {"ErrorCode": "invalid_apikey", "Error": "Invalid apikey"}
            )
        for req_hdr in ("transactionid", "requesttimestamp"):
            if not req.headers.get(req_hdr):
                return self._json_response(
                    400, {"ErrorCode": "missing_header", "Error": f"Missing {req_hdr}"}
                )
        return None

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        if req.path == "/oauth/client_credential/accesstoken":
            grant = req.query.get("grant_type", [""])[0]
            if not grant and req.body_form:
                grant = req.body_form.get("grant_type", [""])[0]
            if grant != "client_credentials":
                return self._json_response(
                    400, {"ErrorCode": "unsupported_grant_type"}
                )
            if self.require_auth:
                expected_basic = base64.b64encode(
                    f"{self.api_key}:{self.api_secret}".encode("utf-8")
                ).decode("ascii")
                if req.headers.get("authorization", "") != f"Basic {expected_basic}":
                    return self._json_response(
                        401,
                        {
                            "ErrorCode": "invalid_client",
                            "Error": "Client identifier is required",
                        },
                    )
            return self._json_response(
                200,
                {
                    "access_token": self.token,
                    "expires_in": "43199",
                    "token_type": "BearerToken",
                },
            )

        if req.path == "/FuelPriceCheck/v2/fuel/prices":
            err = self._check_bearer_and_headers(req)
            if err is not None:
                return err
            raw_states = req.query.get("states", ["NSW"])[0]
            requested_states = {
                s.strip().upper() for s in raw_states.split("|") if s.strip()
            } or {"NSW"}
            payload = self.get_payload("prices")
            filtered_stations = [
                st
                for st in payload.get("stations", [])
                if str(st.get("state", "")).upper() in requested_states
            ]
            valid_codes = {str(st.get("code")) for st in filtered_stations}
            filtered_prices = [
                pr
                for pr in payload.get("prices", [])
                if str(pr.get("stationcode")) in valid_codes
            ]
            return self._json_response(
                200, {"stations": filtered_stations, "prices": filtered_prices}
            )

        if req.path == "/FuelCheckRefData/v2/fuel/lovs":
            err = self._check_bearer_and_headers(req)
            if err is not None:
                return err
            ims = req.headers.get("if-modified-since")
            with self._lock:
                nms = self.not_modified_since
            if ims and (
                nms is True or (isinstance(nms, str) and ims.strip() == nms.strip())
            ):
                return 304, {}, b""
            return self._json_response(
                200,
                self.get_payload("lovs"),
                {"Last-Modified": "Tue, 15 Dec 2026 03:00:00 GMT"},
            )

        return super().handle_request(req)


# ---------------------------------------------------------------------------
# 2. VIC Service Victoria Servo Saver Mock Server
# ---------------------------------------------------------------------------


class VicMockServer(BaseMockServer):
    def __init__(
        self, fixtures_dir: Path, consumer_id: str, require_auth: bool = True
    ) -> None:
        super().__init__()
        self.consumer_id = consumer_id
        self.require_auth = require_auth
        self._rate_limit_max: int | None = None
        self._rate_limit_window_s: float = 60.0
        self._req_timestamps: list[float] = []
        self.set_payload(
            "prices",
            json.loads((fixtures_dir / "vic_prices.json").read_text(encoding="utf-8")),
        )
        self.set_payload(
            "ref",
            json.loads((fixtures_dir / "vic_ref.json").read_text(encoding="utf-8")),
        )

    def enable_rate_limit(self, max_reqs: int = 10, window_s: float = 60.0) -> None:
        with self._lock:
            self._rate_limit_max = max_reqs
            self._rate_limit_window_s = window_s
            self._req_timestamps.clear()

    def disable_rate_limit(self) -> None:
        with self._lock:
            self._rate_limit_max = None
            self._req_timestamps.clear()

    def _check_headers_and_rate_limit(
        self, req: RecordedRequest
    ) -> tuple[int, dict[str, str], bytes] | None:
        if not req.headers.get("user-agent"):
            return self._json_response(403, {"error": "Missing User-Agent"})
        if self.require_auth:
            if req.headers.get("x-consumer-id") != self.consumer_id:
                return self._json_response(403, {"error": "Invalid x-consumer-id"})
            if not req.headers.get("x-transactionid"):
                return self._json_response(
                    400, {"error": "ERROR_TRANSACTION_ID_MISSING"}
                )
        with self._lock:
            if self._rate_limit_max is not None:
                now = time.monotonic()
                cutoff = now - self._rate_limit_window_s
                self._req_timestamps = [t for t in self._req_timestamps if t >= cutoff]
                if len(self._req_timestamps) >= self._rate_limit_max:
                    return self._json_response(
                        429,
                        {"error": "Rate limit exceeded"},
                        {"Retry-After": "1"},
                    )
                self._req_timestamps.append(now)
        return None

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        norm_path = req.path
        if norm_path.startswith("/open-data/v1"):
            norm_path = norm_path[len("/open-data/v1") :] or "/"

        if norm_path.startswith("/fuel/"):
            err = self._check_headers_and_rate_limit(req)
            if err is not None:
                return err

        if norm_path == "/fuel/prices":
            return self._json_response(200, self.get_payload("prices"))

        ref = self.get_payload("ref")
        if norm_path == "/fuel/reference-data/stations":
            return self._json_response(200, {"stations": ref.get("stations", [])})
        if norm_path == "/fuel/reference-data/brands":
            return self._json_response(200, {"brands": ref.get("brands", [])})
        if norm_path == "/fuel/reference-data/types":
            return self._json_response(200, {"fuelTypes": ref.get("fuelTypes", [])})
        if norm_path == "/fuel/reference-data":
            return self._json_response(200, ref)

        return super().handle_request(req)


# ---------------------------------------------------------------------------
# 3 & 4. QLD & SA FPPDirect Mock Server
# ---------------------------------------------------------------------------


class FppDirectMockServer(BaseMockServer):
    def __init__(
        self,
        fixture_path: Path,
        expected_token: str,
        expected_geo_region_id: int,
        require_auth: bool = True,
    ) -> None:
        super().__init__()
        self.expected_token = expected_token
        self.expected_geo_region_id = expected_geo_region_id
        self.require_auth = require_auth
        self.set_payload(
            "data", json.loads(fixture_path.read_text(encoding="utf-8"))
        )

    def _check_auth(
        self, req: RecordedRequest
    ) -> tuple[int, dict[str, str], bytes] | None:
        if not self.require_auth:
            return None
        auth = req.headers.get("authorization", "")
        expected = f"FPDAPI SubscriberToken={self.expected_token}"
        if auth != expected:
            return 401, {}, b""
        return None

    def _check_geo_region(
        self, req: RecordedRequest
    ) -> tuple[int, dict[str, str], bytes] | None:
        geo = req.query.get("geoRegionId")
        if geo and geo[0]:
            try:
                if int(geo[0]) != self.expected_geo_region_id:
                    return self._json_response(
                        400,
                        {
                            "error": f"Unexpected geoRegionId={geo[0]}, expected {self.expected_geo_region_id}"
                        },
                    )
            except ValueError:
                return self._json_response(400, {"error": "Invalid geoRegionId"})
        return None

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        err = self._check_auth(req)
        if err is not None:
            return err

        data = self.get_payload("data")
        if req.path == "/Subscriber/GetCountryBrands":
            return self._json_response(200, {"Brands": data.get("Brands", [])})
        if req.path == "/Subscriber/GetCountryFuelTypes":
            return self._json_response(200, {"Fuels": data.get("Fuels", [])})
        if req.path == "/Subscriber/GetCountryGeographicRegions":
            return self._json_response(
                200, {"GeographicRegions": data.get("GeographicRegions", [])}
            )
        if req.path == "/Subscriber/GetFullSiteDetails":
            geo_err = self._check_geo_region(req)
            if geo_err is not None:
                return geo_err
            return self._json_response(200, {"S": data.get("S", [])})
        if req.path == "/Price/GetSitesPrices":
            geo_err = self._check_geo_region(req)
            if geo_err is not None:
                return geo_err
            return self._json_response(200, {"SitePrices": data.get("SitePrices", [])})

        return super().handle_request(req)


# ---------------------------------------------------------------------------
# 5. WA FuelWatch RSS/XML Mock Server
# ---------------------------------------------------------------------------


class WaMockServer(BaseMockServer):
    KNOWN_PRODUCTS = ("1", "2", "4", "5", "6", "10", "11")

    def __init__(
        self, fixtures_dir: Path, wa_require_browser_ua: bool = False
    ) -> None:
        super().__init__()
        self.wa_require_browser_ua = wa_require_browser_ua
        self._rss_map: dict[tuple[str, str], str] = {}
        for prod in self.KNOWN_PRODUCTS:
            xml_text = (fixtures_dir / f"wa_rss_p{prod}.xml").read_text(
                encoding="utf-8"
            )
            self._rss_map[(prod, "today")] = xml_text

    def set_rss_payload(self, product: str, day: str, xml_text: str) -> None:
        with self._lock:
            self._rss_map[(str(product), day.lower())] = xml_text

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        if req.path not in ("/fuelwatch/fuelWatchRSS", "/"):
            return super().handle_request(req)

        if self.wa_require_browser_ua:
            ua = req.headers.get("user-agent", "")
            if "mozilla" not in ua.lower():
                return 403, {"Content-Type": "text/plain"}, b"Forbidden: Browser UA required"

        product = req.query.get("Product", req.query.get("product", ["1"]))[0]
        day = req.query.get("Day", req.query.get("day", ["today"]))[0].lower()

        with self._lock:
            xml_text = self._rss_map.get((str(product), day))
            if xml_text is None and day == "tomorrow":
                xml_text = None

        if xml_text is None:
            xml_text = (
                '<?xml version="1.0" encoding="utf-8"?>'
                '<rss version="2.0"><channel>'
                f"<title>FuelWatch Prices Product {html.escape(str(product))} ({html.escape(day)})</title>"
                "<link>https://www.fuelwatch.wa.gov.au</link>"
                "<description>FuelWatch Prices</description>"
                "</channel></rss>"
            )

        return (
            200,
            {"Content-Type": "application/rss+xml; charset=utf-8"},
            xml_text.encode("utf-8"),
        )


# ---------------------------------------------------------------------------
# 6. NT MyFuel NT Mock Server
# ---------------------------------------------------------------------------


class NtMockServer(BaseMockServer):
    def __init__(
        self,
        fixtures_dir: Path,
        username: str,
        password: str,
        require_auth: bool = True,
    ) -> None:
        super().__init__()
        self.username = username
        self.password = password
        self.require_auth = require_auth
        self.access_token = "mock-nt-bearer-token"
        self.set_payload(
            "data",
            json.loads((fixtures_dir / "nt_data.json").read_text(encoding="utf-8")),
        )

    def _check_bearer(
        self, req: RecordedRequest
    ) -> tuple[int, dict[str, str], bytes] | None:
        if not self.require_auth:
            return None
        if req.headers.get("authorization", "") != f"Bearer {self.access_token}":
            return self._json_response(401, {"error": "unauthorized"})
        return None

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        norm_path = req.path
        if norm_path.startswith("/api/"):
            norm_path = norm_path[len("/api") :]

        if norm_path == "/token":
            if req.method != "POST":
                return self._json_response(405, {"error": "method_not_allowed"})
            form = req.body_form or {}
            grant = form.get("grant_type", [""])[0]
            uname = form.get("username", [""])[0]
            pwd = form.get("password", [""])[0]
            if grant != "password":
                return self._json_response(400, {"error": "unsupported_grant_type"})
            if self.require_auth and (
                uname != self.username or pwd != self.password
            ):
                return self._json_response(400, {"error": "invalid_grant"})
            return self._json_response(
                200,
                {
                    "access_token": self.access_token,
                    "token_type": "bearer",
                    "expires_in": 86399,
                },
            )

        if norm_path == "/v1/getReferenceData":
            err = self._check_bearer(req)
            if err is not None:
                return err
            data = self.get_payload("data")
            return self._json_response(
                200,
                {
                    "Brands": data.get("Brands", []),
                    "Fuels": data.get("Fuels", []),
                    "Outlets": data.get("Outlets", []),
                },
            )

        if norm_path == "/v1/getFuelPrice/fuelOutletIdentifier":
            err = self._check_bearer(req)
            if err is not None:
                return err
            if req.method != "POST":
                return self._json_response(405, {"error": "method_not_allowed"})

            ids: list[str] = []
            if isinstance(req.body_json, list):
                ids = [str(x) for x in req.body_json]
            elif isinstance(req.body_json, dict):
                raw = req.body_json.get(
                    "FuelOutletIdentifier",
                    req.body_json.get("fuelOutletIdentifier", []),
                )
                if isinstance(raw, list):
                    ids = [str(x) for x in raw]
            else:
                return self._json_response(
                    400, {"error": "Expected JSON array or FuelOutletIdentifier object"}
                )

            if len(ids) > 10:
                return self._json_response(
                    400,
                    {
                        "error": f"Too many FuelOutletIdentifier items ({len(ids)} > 10 max)"
                    },
                )

            data = self.get_payload("data")
            outlet_prices = data.get("OutletPrices", {})
            results = []
            for oid in ids:
                fuels = outlet_prices.get(oid, [])
                results.append(
                    {
                        "FuelOutletIdentifier": oid,
                        "AvailableFuel": fuels,
                    }
                )
            return self._json_response(200, results)

        return super().handle_request(req)


# ---------------------------------------------------------------------------
# 7. AIP Terminal Gate Prices HTML Mock Server
# ---------------------------------------------------------------------------


class TgpMockServer(BaseMockServer):
    def __init__(self, fixtures_dir: Path) -> None:
        super().__init__()
        self.set_payload(
            "html",
            (fixtures_dir / "tgp_aip.html").read_text(encoding="utf-8"),
        )

    def set_tgp_data(
        self,
        dates: list[str],
        ulp_by_city: dict[str, list[float]],
        diesel_by_city: dict[str, list[float]],
    ) -> None:
        def _render_table(heading: str, by_city: dict[str, list[float]]) -> str:
            ths = "".join(f"<th>{html.escape(d)}</th>" for d in dates)
            rows = []
            for city, vals in by_city.items():
                tds = "".join(f"<td>{v:.1f}</td>" for v in vals)
                slug = city.lower()
                rows.append(
                    f'<tr><td><a href="/pricing/tgp/{slug}">{html.escape(city)}</a></td>{tds}</tr>'
                )
            return (
                f"<h2>{html.escape(heading)}</h2>"
                '<div class="tgptable table-wrap"><table border="1" class="tgptable">'
                f"<thead><tr><th>Location</th>{ths}</tr></thead>"
                f"<tbody>{''.join(rows)}</tbody>"
                "</table></div>"
            )

        page = (
            "<!DOCTYPE html><html lang='en'><head><meta charset='utf-8'/>"
            "<title>Terminal Gate Prices | AIP</title></head><body><main>"
            "<h1>Terminal Gate Prices</h1>"
            + _render_table("Petrol (ULP, cents per litre, inclusive of GST)", ulp_by_city)
            + _render_table("Diesel (cents per litre, inclusive of GST)", diesel_by_city)
            + "</main></body></html>"
        )
        self.set_payload("html", page)

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        if req.path in ("/pricing/terminal-gate-prices", "/"):
            body = str(self.get_payload("html", "")).encode("utf-8")
            return 200, {"Content-Type": "text/html; charset=utf-8"}, body
        return super().handle_request(req)


# ---------------------------------------------------------------------------
# 8. Hugging Face Datasets Hub Mock Server
# ---------------------------------------------------------------------------


class HfMockServer(BaseMockServer):
    def __init__(self, expected_token: str, require_auth: bool = True) -> None:
        super().__init__()
        self.expected_token = expected_token
        self.require_auth = require_auth
        self._files: dict[str, bytes] = {}
        self._lfs_objects: dict[str, bytes] = {}
        self._commits: list[dict[str, Any]] = []

    def seed_file(self, path: str, data: bytes) -> None:
        norm = path.lstrip("/")
        with self._lock:
            self._files[norm] = bytes(data)

    def get_file(self, path: str) -> bytes | None:
        norm = path.lstrip("/")
        with self._lock:
            val = self._files.get(norm)
            return bytes(val) if val is not None else None

    @property
    def files(self) -> dict[str, bytes]:
        with self._lock:
            return dict(self._files)

    @property
    def commits(self) -> list[dict[str, Any]]:
        with self._lock:
            return copy.deepcopy(self._commits)

    def _check_write_auth(
        self, req: RecordedRequest
    ) -> tuple[int, dict[str, str], bytes] | None:
        if not self.require_auth:
            return None
        if req.headers.get("authorization", "") != f"Bearer {self.expected_token}":
            return self._json_response(401, {"error": "Invalid HF_TOKEN"})
        return None

    def handle_request(self, req: RecordedRequest) -> tuple[int, dict[str, str], bytes]:
        parts = [p for p in req.path.split("/") if p]

        # GET / HEAD /datasets/{owner}/{repo}/resolve/{rev}/{file_path...}
        if (
            len(parts) >= 6
            and parts[0] == "datasets"
            and parts[3] == "resolve"
            and req.method in ("GET", "HEAD")
        ):
            file_path = urllib.parse.unquote("/".join(parts[5:]))
            with self._lock:
                data = self._files.get(file_path)
            if data is None:
                return self._json_response(404, {"error": f"Not found: {file_path}"})
            return (
                200,
                {
                    "Content-Type": "application/octet-stream",
                    "Content-Length": str(len(data)),
                    "ETag": f'"{hashlib.sha256(data).hexdigest()}"',
                },
                data,
            )

        # GET /api/datasets/{owner}/{repo}/tree/{rev}[/{subpath...}]
        if (
            len(parts) >= 6
            and parts[0] == "api"
            and parts[1] == "datasets"
            and parts[4] == "tree"
            and req.method == "GET"
        ):
            prefix = urllib.parse.unquote("/".join(parts[6:])).strip("/")
            with self._lock:
                items = []
                for fpath, data in sorted(self._files.items()):
                    if prefix and not (
                        fpath == prefix or fpath.startswith(prefix + "/")
                    ):
                        continue
                    items.append(
                        {
                            "type": "file",
                            "path": fpath,
                            "size": len(data),
                            "oid": hashlib.sha256(data).hexdigest(),
                        }
                    )
            return self._json_response(200, items)

        # POST /api/datasets/{owner}/{repo}/preupload/{rev}
        if (
            len(parts) >= 6
            and parts[0] == "api"
            and parts[1] == "datasets"
            and parts[4] == "preupload"
            and req.method == "POST"
        ):
            err = self._check_write_auth(req)
            if err is not None:
                return err
            files_req = []
            if isinstance(req.body_json, dict):
                files_req = req.body_json.get("files", [])
            resp_files = []
            for f in files_req:
                fpath = f.get("path", "")
                oid = f.get("oid") or hashlib.sha256(fpath.encode("utf-8")).hexdigest()
                resp_files.append(
                    {
                        "path": fpath,
                        "uploadMode": "lfs",
                        "shouldIgnore": False,
                        "oid": oid,
                        "uploadUrl": f"{self.url}/api/datasets/{parts[2]}/{parts[3]}/lfs/{oid}",
                    }
                )
            return self._json_response(200, {"files": resp_files})

        # PUT / POST /api/datasets/{owner}/{repo}/lfs/{oid}
        if (
            len(parts) >= 6
            and parts[0] == "api"
            and parts[1] == "datasets"
            and parts[4] == "lfs"
            and req.method in ("PUT", "POST")
        ):
            err = self._check_write_auth(req)
            if err is not None:
                return err
            oid = parts[5]
            with self._lock:
                self._lfs_objects[oid] = req.body_bytes
            return self._json_response(200, {"ok": True, "oid": oid})

        # POST /api/datasets/{owner}/{repo}/commit/{rev} (NDJSON or JSON)
        if (
            len(parts) >= 6
            and parts[0] == "api"
            and parts[1] == "datasets"
            and parts[4] == "commit"
            and req.method == "POST"
        ):
            err = self._check_write_auth(req)
            if err is not None:
                return err
            commit_ops: list[dict[str, Any]] = []
            summary = "e2e commit"
            lines = [ln.strip() for ln in req.body_text.splitlines() if ln.strip()]
            ctype = req.headers.get("content-type", "").lower()
            is_ndjson = (
                "application/x-ndjson" in ctype
                or (isinstance(req.body_json, dict) and "key" in req.body_json)
                or (len(lines) > 1 and not isinstance(req.body_json, dict))
                or (
                    bool(lines)
                    and lines[0].startswith("{")
                    and not isinstance(req.body_json, dict)
                )
            )
            if is_ndjson:
                for ln in lines:
                    obj = json.loads(ln)
                    key = obj.get("key")
                    val = obj.get("value", {})
                    if key == "header":
                        summary = val.get("summary", summary)
                    elif key == "file":
                        commit_ops.append({"op": "upsert", **val})
                    elif key == "lfsFile":
                        commit_ops.append({"op": "lfs", **val})
                    elif key == "deletedFile":
                        commit_ops.append({"op": "delete", **val})
            elif isinstance(req.body_json, dict):
                summary = req.body_json.get("summary", summary)
                for f in req.body_json.get("files", []):
                    commit_ops.append({"op": "upsert", **f})
                for lf in req.body_json.get("lfsFiles", []):
                    commit_ops.append({"op": "lfs", **lf})
                for df in req.body_json.get("deletedFiles", []):
                    commit_ops.append({"op": "delete", **df})

            with self._lock:
                for op in commit_ops:
                    fpath = str(op.get("path", "")).lstrip("/")
                    if not fpath:
                        continue
                    if op["op"] == "delete":
                        self._files.pop(fpath, None)
                    elif op["op"] == "lfs":
                        oid = op.get("oid", "")
                        if oid in self._lfs_objects:
                            self._files[fpath] = self._lfs_objects[oid]
                        elif "content" in op:
                            self._files[fpath] = base64.b64decode(op["content"])
                    else:
                        if op.get("encoding") == "base64" and "content" in op:
                            self._files[fpath] = base64.b64decode(op["content"])
                        elif "content" in op:
                            self._files[fpath] = str(op["content"]).encode("utf-8")
                commit_oid = hashlib.sha256(
                    f"{len(self._commits)}:{summary}".encode("utf-8")
                ).hexdigest()[:12]
                self._commits.append(
                    {"oid": commit_oid, "summary": summary, "ops": len(commit_ops)}
                )
            return self._json_response(
                200,
                {
                    "commitOid": commit_oid,
                    "commitUrl": f"{self.url}/datasets/{parts[2]}/{parts[3]}/commit/{commit_oid}",
                },
            )

        # PUT /datasets/{owner}/{repo}/upload/{rev}/{file_path...}
        if (
            len(parts) >= 6
            and parts[0] == "datasets"
            and parts[3] == "upload"
            and req.method in ("PUT", "POST")
        ):
            err = self._check_write_auth(req)
            if err is not None:
                return err
            file_path = urllib.parse.unquote("/".join(parts[5:]))
            with self._lock:
                self._files[file_path] = req.body_bytes
                self._commits.append(
                    {"oid": hashlib.sha256(req.body_bytes).hexdigest()[:12], "summary": f"upload {file_path}", "ops": 1}
                )
            return self._json_response(200, {"ok": True, "path": file_path})

        return super().handle_request(req)


# ---------------------------------------------------------------------------
# Combined Mock Fuel Environment
# ---------------------------------------------------------------------------


class MockFuelEnvironment:
    """Context manager managing all 8 ephemeral mock servers."""

    def __init__(
        self,
        fixtures_dir: Path | None = None,
        require_auth: bool = True,
        wa_require_browser_ua: bool = False,
    ) -> None:
        self.fixtures_dir = Path(fixtures_dir or DEFAULT_FIXTURES_DIR)
        self.require_auth = require_auth
        self.wa_require_browser_ua = wa_require_browser_ua

        self.secrets = {
            "NSW_API_KEY": "mock-nsw-api-key",
            "NSW_API_SECRET": "mock-nsw-api-secret",
            "VIC_CONSUMER_ID": "mock-vic-consumer-id",
            "QLD_SUBSCRIBER_TOKEN": "mock-qld-subscriber-token",
            "SA_SUBSCRIBER_TOKEN": "mock-sa-subscriber-token",
            "NT_USERNAME": "mock-nt-user",
            "NT_TOKEN": "mock-nt-password-token",
            "HF_TOKEN": "mock-hf-token",
            "HF_DATASET_REPO": "au-fuel-archive/au-fuel-prices",
        }

        self.nsw = NswMockServer(
            self.fixtures_dir,
            api_key=self.secrets["NSW_API_KEY"],
            api_secret=self.secrets["NSW_API_SECRET"],
            require_auth=require_auth,
        )
        self.vic = VicMockServer(
            self.fixtures_dir,
            consumer_id=self.secrets["VIC_CONSUMER_ID"],
            require_auth=require_auth,
        )
        self.qld = FppDirectMockServer(
            self.fixtures_dir / "qld_data.json",
            expected_token=self.secrets["QLD_SUBSCRIBER_TOKEN"],
            expected_geo_region_id=1,
            require_auth=require_auth,
        )
        self.sa = FppDirectMockServer(
            self.fixtures_dir / "sa_data.json",
            expected_token=self.secrets["SA_SUBSCRIBER_TOKEN"],
            expected_geo_region_id=4,
            require_auth=require_auth,
        )
        self.wa = WaMockServer(
            self.fixtures_dir, wa_require_browser_ua=wa_require_browser_ua
        )
        self.nt = NtMockServer(
            self.fixtures_dir,
            username=self.secrets["NT_USERNAME"],
            password=self.secrets["NT_TOKEN"],
            require_auth=require_auth,
        )
        self.tgp = TgpMockServer(self.fixtures_dir)
        self.hf = HfMockServer(
            expected_token=self.secrets["HF_TOKEN"], require_auth=require_auth
        )
        self._servers = [
            self.nsw,
            self.vic,
            self.qld,
            self.sa,
            self.wa,
            self.nt,
            self.tgp,
            self.hf,
        ]

    def __enter__(self) -> "MockFuelEnvironment":
        started: list[BaseMockServer] = []
        try:
            for srv in self._servers:
                srv.start()
                started.append(srv)
        except Exception:
            for srv in reversed(started):
                srv.stop()
            raise
        return self

    def __exit__(self, *exc: Any) -> None:
        for srv in reversed(self._servers):
            srv.stop()

    def env_vars(self) -> dict[str, str]:
        env = dict(self.secrets)
        tgp_url = f"{self.tgp.url}/pricing/terminal-gate-prices"
        env.update(
            {
                # TEST_INFRA.md canonical names
                "AU_FUEL_NSW_BASE_URL": self.nsw.url,
                "AU_FUEL_VIC_BASE_URL": self.vic.url,
                "AU_FUEL_QLD_BASE_URL": self.qld.url,
                "AU_FUEL_SA_BASE_URL": self.sa.url,
                "AU_FUEL_WA_BASE_URL": self.wa.url,
                "AU_FUEL_NT_BASE_URL": self.nt.url,
                "AU_FUEL_TGP_URL": tgp_url,
                "AU_FUEL_HF_BASE_URL": self.hf.url,
                # src/config.rs M1 aliases
                "NSW_FUEL_API_KEY": self.secrets["NSW_API_KEY"],
                "NSW_FUEL_API_SECRET": self.secrets["NSW_API_SECRET"],
                "NSW_FUEL_BASE_URL": self.nsw.url,
                "VIC_BASE_URL": self.vic.url,
                "QLD_FUEL_TOKEN": self.secrets["QLD_SUBSCRIBER_TOKEN"],
                "QLD_BASE_URL": self.qld.url,
                "SA_FUEL_TOKEN": self.secrets["SA_SUBSCRIBER_TOKEN"],
                "SA_BASE_URL": self.sa.url,
                "WA_BASE_URL": self.wa.url,
                "NT_BASE_URL": self.nt.url,
                "TGP_URL": tgp_url,
                "HF_BASE_URL": self.hf.url,
                "HF_REPO": self.secrets["HF_DATASET_REPO"],
            }
        )
        return env
