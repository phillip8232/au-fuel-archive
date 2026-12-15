#!/usr/bin/env python3
"""Spec-compliant mock collector used ONLY in --self-test mode to verify E2E assertions."""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import hashlib
import json
import math
import os
import re
import statistics
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from e2e.lib import parquet_codec, parquet_helper  # noqa: E402

SYDNEY_TZ = ZoneInfo("Australia/Sydney")
AWST_TZ = ZoneInfo("Australia/Perth")

ALL_STATES = ["NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT"]
LIVE_STATES = ["NSW", "TAS", "QLD", "SA", "NT"]
DAILY_STATES = ["WA", "VIC"]

CAPITAL_CITIES: list[tuple[str, str, str, tuple[float, float]]] = [
    ("Sydney", "sydney", "NSW", (-33.8688, 151.2093)),
    ("Melbourne", "melbourne", "VIC", (-37.8136, 144.9631)),
    ("Brisbane", "brisbane", "QLD", (-27.4698, 153.0251)),
    ("Perth", "perth", "WA", (-31.9505, 115.8605)),
    ("Adelaide", "adelaide", "SA", (-34.9285, 138.6007)),
    ("Hobart", "hobart", "TAS", (-42.8821, 147.3272)),
    ("Darwin", "darwin", "NT", (-12.4634, 130.8456)),
]
STATE_TO_CAPITAL = {st: city for city, _, st, _ in CAPITAL_CITIES}

_BRAND_MAP = {
    "ampol": "Ampol",
    "caltex": "Caltex",
    "bp": "BP",
    "shell": "Shell",
    "coles express": "Shell",
    "shell coles express": "Shell",
    "7-eleven": "7-Eleven",
    "7 eleven": "7-Eleven",
    "united": "United",
    "otr": "OTR",
    "x convenience": "X Convenience",
    "puma": "Puma",
    "mobil": "Mobil",
    "eg": "EG",
    "costco": "Costco",
    "metro": "Metro",
    "liberty": "Liberty",
}

_FUEL_MAP = {
    "U91": "U91",
    "ULP": "U91",
    "UNLEADED": "U91",
    "UNLEADED 91": "U91",
    "REGULAR UNLEADED": "U91",
    "E10": "E10",
    "ETHANOL 94": "E10",
    "E10 UNLEADED": "E10",
    "P95": "P95",
    "PULP": "P95",
    "PREMIUM 95": "P95",
    "PREMIUM UNLEADED": "P95",
    "PREMIUM UNLEADED 95": "P95",
    "P98": "P98",
    "98 RON": "P98",
    "PREMIUM 98": "P98",
    "PREMIUM UNLEADED 98": "P98",
    "DL": "DL",
    "DSL": "DL",
    "DIESEL": "DL",
    "PDL": "PDL",
    "PDSL": "PDL",
    "PREMIUM DIESEL": "PDL",
    "BRAND DIESEL": "PDL",
    "LPG": "LPG",
    "E85": "E85",
    "ETHANOL 85": "E85",
    "ADBLUE": "ADBLUE",
}


def normalize_brand(raw: str) -> str:
    cleaned = " ".join((raw or "").strip().split())
    if not cleaned:
        return "Independent"
    return _BRAND_MAP.get(cleaned.lower(), cleaned)


def normalize_fuel(raw: str) -> str | None:
    key = " ".join((raw or "").strip().upper().split())
    return _FUEL_MAP.get(key)


def validate_coords(raw_lat: Any, raw_lng: Any) -> tuple[float | None, float | None]:
    """Validate Australian station coordinates, matching src/normalize.rs::validate_coords."""
    if raw_lat is None or raw_lng is None:
        return None, None
    if isinstance(raw_lat, bool) or isinstance(raw_lng, bool):
        return None, None
    try:
        lat = float(raw_lat)
        lng = float(raw_lng)
    except (TypeError, ValueError):
        return None, None
    if not math.isfinite(lat) or not math.isfinite(lng):
        return None, None
    if lat == 0.0 or lng == 0.0:
        return None, None
    if -45.0 <= lat <= -9.0 and 112.0 <= lng <= 155.0:
        return lat, lng
    return None, None


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def classify_capital_city(
    state: str,
    suburb: str | None,
    postcode: str | None,
    lat: float | None,
    lng: float | None,
) -> str | None:
    capital = STATE_TO_CAPITAL.get(state)
    if not capital:
        return None
    lat, lng = validate_coords(lat, lng)
    if lat is not None and lng is not None:
        _, _, _, (clat, clng) = next(c for c in CAPITAL_CITIES if c[0] == capital)
        if _haversine_km(lat, lng, clat, clng) <= 65.0:
            return capital
        return None
    sub_low = (suburb or "").lower()
    if capital.lower() in sub_low:
        return capital
    if postcode:
        pc = postcode.strip()
        if state == "NSW" and pc.startswith("20"):
            return "Sydney"
        if state == "VIC" and pc.startswith("30"):
            return "Melbourne"
        if state == "QLD" and pc.startswith("40"):
            return "Brisbane"
        if state == "SA" and pc.startswith("50"):
            return "Adelaide"
        if state == "WA" and pc.startswith("60"):
            return "Perth"
        if state == "TAS" and pc.startswith("70"):
            return "Hobart"
        if state == "NT" and pc.startswith("08"):
            return "Darwin"
    return None


def _http_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    data: bytes | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as err:
        body = err.read() if err.fp else b""
        raise RuntimeError(f"HTTP {err.code} from {url}: {body.decode('utf-8', 'replace')}") from err


def _parse_iso_utc(text: str | None) -> str | None:
    if not text:
        return None
    s = text.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(s)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    else:
        parsed = parsed.astimezone(dt.timezone.utc)
    return parsed.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_vic_address(addr: str) -> tuple[str | None, str | None]:
    m = re.search(r",\s*([A-Za-z0-9\s\-']+?)\s+VIC\s+(\d{4})\b", addr or "", re.IGNORECASE)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    return None, None


def _require_env(primary: str, *aliases: str) -> str:
    for key in (primary, *aliases):
        val = os.environ.get(key)
        if val is not None and val != "":
            return val
    raise KeyError(primary)


def _get_env(primary: str, *aliases: str, default: str = "") -> str:
    for key in (primary, *aliases):
        val = os.environ.get(key)
        if val is not None and val != "":
            return val
    return default


# ---------------------------------------------------------------------------
# State Adapters (real HTTP calls to AU_FUEL_* endpoints)
# ---------------------------------------------------------------------------


def fetch_nsw_tas(states_to_fetch: list[str], inject_fault: str | None) -> tuple[list[dict], list[dict]]:
    base = _require_env("AU_FUEL_NSW_BASE_URL", "NSW_FUEL_BASE_URL").rstrip("/")
    api_key = _require_env("NSW_API_KEY", "NSW_FUEL_API_KEY")
    api_secret = _require_env("NSW_API_SECRET", "NSW_FUEL_API_SECRET")
    basic = base64.b64encode(f"{api_key}:{api_secret}".encode("utf-8")).decode("ascii")
    _, _, tok_bytes = _http_request(
        "GET",
        f"{base}/oauth/client_credential/accesstoken?grant_type=client_credentials",
        headers={"Authorization": f"Basic {basic}"},
    )
    tok = json.loads(tok_bytes.decode("utf-8"))["access_token"]

    req_ts = dt.datetime.now(SYDNEY_TZ).strftime("%d/%m/%Y %I:%M:%S %p")
    hdrs = {
        "Authorization": f"Bearer {tok}",
        "apikey": api_key,
        "transactionid": str(uuid.uuid4()),
        "requesttimestamp": req_ts,
    }
    # Optional LOV call
    _http_request("GET", f"{base}/FuelCheckRefData/v2/fuel/lovs", headers=hdrs)

    states_param = "|".join(states_to_fetch)
    _, _, price_bytes = _http_request(
        "GET",
        f"{base}/FuelPriceCheck/v2/fuel/prices?states={urllib.parse.quote(states_param)}",
        headers=hdrs,
    )
    payload = json.loads(price_bytes.decode("utf-8"))

    stations_by_code: dict[str, dict] = {}
    stations_out: list[dict] = []
    for st in payload.get("stations", []):
        st_state = str(st.get("state", "NSW")).upper()
        native_id = str(st.get("code") or st.get("stationid"))
        sid = (
            f"BAD_{st_state}_{native_id}"
            if inject_fault == "wrong_station_id"
            else f"{st_state}:{native_id}"
        )
        addr = str(st.get("address", ""))
        suburb = None
        postcode = None
        m = re.search(r",\s*([A-Za-z0-9\s\-']+?)\s+(?:NSW|TAS|ACT)\s+(\d{4})\b", addr)
        if m:
            suburb, postcode = m.group(1).strip(), m.group(2).strip()
        loc = st.get("location") or {}
        lat, lng = validate_coords(loc.get("latitude"), loc.get("longitude"))
        rec = {
            "station_id": sid,
            "state": st_state,
            "brand_normalized": normalize_brand(str(st.get("brand", ""))),
            "brand_raw": str(st.get("brand", "")),
            "name": str(st.get("name", "")),
            "address": addr,
            "suburb": suburb,
            "postcode": postcode,
            "lat": lat,
            "lng": lng,
        }
        stations_by_code[native_id] = rec
        stations_out.append(rec)

    prices_out: list[dict] = []
    for pr in payload.get("prices", []):
        code = str(pr.get("stationcode"))
        st_rec = stations_by_code.get(code)
        if not st_rec:
            continue
        fuel = normalize_fuel(str(pr.get("fueltype", "")))
        if not fuel:
            continue
        lu = pr.get("lastupdated")
        src_utc = None
        if lu:
            local_dt = dt.datetime.strptime(lu, "%d/%m/%Y %H:%M:%S").replace(
                tzinfo=SYDNEY_TZ
            )
            src_utc = local_dt.astimezone(dt.timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%S.%fZ"
            )
        prices_out.append(
            {
                "station_id": st_rec["station_id"],
                "state": st_rec["state"],
                "fuel_type": fuel,
                "price_cpl": float(pr["price"]),
                "source_updated_at_utc": src_utc,
            }
        )
    return stations_out, prices_out


def fetch_vic(inject_fault: str | None) -> tuple[list[dict], list[dict]]:
    base = _require_env("AU_FUEL_VIC_BASE_URL", "VIC_BASE_URL").rstrip("/")
    consumer_id = _require_env("VIC_CONSUMER_ID")
    hdrs = {
        "User-Agent": "au-fuel-archive-e2e/0.1",
        "x-consumer-id": consumer_id,
        "x-transactionid": str(uuid.uuid4()),
    }
    _, _, ref_bytes = _http_request(
        "GET", f"{base}/open-data/v1/fuel/reference-data/brands", headers=hdrs
    )
    brands_map = {
        b["id"]: b["name"]
        for b in json.loads(ref_bytes.decode("utf-8")).get("brands", [])
    }

    hdrs["x-transactionid"] = str(uuid.uuid4())
    _, _, price_bytes = _http_request(
        "GET", f"{base}/open-data/v1/fuel/prices", headers=hdrs
    )
    payload = json.loads(price_bytes.decode("utf-8"))

    stations_out: list[dict] = []
    prices_out: list[dict] = []
    for item in payload.get("fuelPriceDetails", []):
        fs = item.get("fuelStation", {})
        native_id = str(fs.get("id"))
        sid = (
            f"BAD_VIC_{native_id}"
            if inject_fault == "wrong_station_id"
            else f"VIC:{native_id}"
        )
        addr = str(fs.get("address", ""))
        suburb, postcode = _parse_vic_address(addr)
        brand_raw = brands_map.get(fs.get("brandId"), str(fs.get("brandId", "")))
        loc = fs.get("location") or {}
        lat, lng = validate_coords(loc.get("latitude"), loc.get("longitude"))
        stations_out.append(
            {
                "station_id": sid,
                "state": "VIC",
                "brand_normalized": normalize_brand(brand_raw),
                "brand_raw": brand_raw,
                "name": str(fs.get("name", "")),
                "address": addr,
                "suburb": suburb,
                "postcode": postcode,
                "lat": lat,
                "lng": lng,
            }
        )
        for fp in item.get("fuelPrices", []):
            if not fp.get("isAvailable", True) or fp.get("price") is None:
                continue
            price_cpl = float(fp["price"])
            if price_cpl <= 0:
                continue
            fuel = normalize_fuel(str(fp.get("fuelType", "")))
            if not fuel:
                continue
            prices_out.append(
                {
                    "station_id": sid,
                    "state": "VIC",
                    "fuel_type": fuel,
                    "price_cpl": price_cpl,
                    "source_updated_at_utc": _parse_iso_utc(fp.get("updatedAt")),
                }
            )
    return stations_out, prices_out


def fetch_fppdirect(
    state: str, geo_region_id: int, inject_fault: str | None
) -> tuple[list[dict], list[dict]]:
    base = _require_env(f"AU_FUEL_{state}_BASE_URL", f"{state}_BASE_URL").rstrip("/")
    token = _require_env(f"{state}_SUBSCRIBER_TOKEN", f"{state}_FUEL_TOKEN")
    hdrs = {"Authorization": f"FPDAPI SubscriberToken={token}"}

    _, _, b_bytes = _http_request("GET", f"{base}/Subscriber/GetCountryBrands?countryId=21", headers=hdrs)
    _, _, f_bytes = _http_request("GET", f"{base}/Subscriber/GetCountryFuelTypes?countryId=21", headers=hdrs)
    _, _, g_bytes = _http_request(
        "GET",
        f"{base}/Subscriber/GetCountryGeographicRegions?countryId=21",
        headers=hdrs,
    )
    _, _, s_bytes = _http_request(
        "GET",
        f"{base}/Subscriber/GetFullSiteDetails?countryId=21&geoRegionLevel=3&geoRegionId={geo_region_id}",
        headers=hdrs,
    )
    _, _, p_bytes = _http_request(
        "GET",
        f"{base}/Price/GetSitesPrices?countryId=21&geoRegionLevel=3&geoRegionId={geo_region_id}",
        headers=hdrs,
    )

    brands = {b["BrandId"]: b["Name"] for b in json.loads(b_bytes.decode("utf-8")).get("Brands", [])}
    fuels = {f["FuelId"]: f["Name"] for f in json.loads(f_bytes.decode("utf-8")).get("Fuels", [])}
    regions = {
        g["GeoRegionId"]: g["Name"]
        for g in json.loads(g_bytes.decode("utf-8")).get("GeographicRegions", [])
    }

    stations_out: list[dict] = []
    valid_sids: set[str] = set()
    for s in json.loads(s_bytes.decode("utf-8")).get("S", []):
        native_id = str(s["S"])
        sid = (
            f"BAD_{state}_{native_id}"
            if inject_fault == "wrong_station_id"
            else f"{state}:{native_id}"
        )
        valid_sids.add(native_id)
        brand_raw = brands.get(s.get("B"), "Independent")
        lat, lng = validate_coords(s.get("Lat"), s.get("Lng"))
        stations_out.append(
            {
                "station_id": sid,
                "state": state,
                "brand_normalized": normalize_brand(brand_raw),
                "brand_raw": brand_raw,
                "name": str(s.get("N", "")),
                "address": str(s.get("A", "")),
                "suburb": regions.get(s.get("G1")),
                "postcode": str(s["P"]) if s.get("P") else None,
                "lat": lat,
                "lng": lng,
            }
        )

    prices_out: list[dict] = []
    for sp in json.loads(p_bytes.decode("utf-8")).get("SitePrices", []):
        raw_price = sp.get("Price")
        if raw_price is None:
            continue
        raw_val = float(raw_price)
        if raw_val <= 0:
            continue
        if raw_val >= 9990 and inject_fault != "keep_sentinel_9999":
            continue
        native_id = str(sp["SiteId"])
        if native_id not in valid_sids:
            continue
        fuel = normalize_fuel(fuels.get(sp.get("FuelId"), ""))
        if not fuel:
            continue
        sid = (
            f"BAD_{state}_{native_id}"
            if inject_fault == "wrong_station_id"
            else f"{state}:{native_id}"
        )
        prices_out.append(
            {
                "station_id": sid,
                "state": state,
                "fuel_type": fuel,
                "price_cpl": round(raw_val / 10.0, 2),
                "source_updated_at_utc": _parse_iso_utc(sp.get("TransactionDateUtc")),
            }
        )
    return stations_out, prices_out


def fetch_wa(inject_fault: str | None) -> tuple[list[dict], list[dict]]:
    base = _require_env("AU_FUEL_WA_BASE_URL", "WA_BASE_URL").rstrip("/")
    product_map = {
        "1": "U91",
        "2": "P95",
        "4": "DL",
        "5": "LPG",
        "6": "P98",
        "10": "E85",
        "11": "PDL",
    }
    stations_by_id: dict[str, dict] = {}
    prices_out: list[dict] = []

    for prod_id, fuel_type in product_map.items():
        _, _, xml_bytes = _http_request(
            "GET",
            f"{base}/fuelwatch/fuelWatchRSS?Product={prod_id}&Day=today",
            headers={"User-Agent": "Mozilla/5.0 (compatible; au-fuel-archive/0.1)"},
        )
        root = ET.fromstring(xml_bytes.decode("utf-8"))
        channel = root.find("channel")
        if channel is None:
            continue
        for item in channel.findall("item"):
            trading_name = (item.findtext("trading-name") or "").strip()
            address = (item.findtext("address") or "").strip()
            location = (item.findtext("location") or "").strip()
            brand_raw = (item.findtext("brand") or "").strip()
            price_txt = (item.findtext("price") or "").strip()
            date_txt = (item.findtext("date") or "").strip()
            lat_txt = (item.findtext("latitude") or "").strip()
            lng_txt = (item.findtext("longitude") or "").strip()

            key_str = f"{trading_name.lower()}|{address.lower()}|{location.lower()}"
            native_id = hashlib.sha256(key_str.encode("utf-8")).hexdigest()[:16]
            sid = (
                f"BAD_WA_{native_id}"
                if inject_fault == "wrong_station_id"
                else f"WA:{native_id}"
            )
            if sid not in stations_by_id:
                lat, lng = validate_coords(lat_txt or None, lng_txt or None)
                stations_by_id[sid] = {
                    "station_id": sid,
                    "state": "WA",
                    "brand_normalized": normalize_brand(brand_raw),
                    "brand_raw": brand_raw,
                    "name": trading_name,
                    "address": f"{address}, {location}" if location else address,
                    "suburb": location.title() if location else None,
                    "postcode": None,
                    "lat": lat,
                    "lng": lng,
                }
            if price_txt:
                src_utc = None
                if date_txt:
                    awst_dt = dt.datetime.strptime(date_txt, "%Y-%m-%d").replace(
                        hour=6, tzinfo=AWST_TZ
                    )
                    src_utc = awst_dt.astimezone(dt.timezone.utc).strftime(
                        "%Y-%m-%dT%H:%M:%S.%fZ"
                    )
                prices_out.append(
                    {
                        "station_id": sid,
                        "state": "WA",
                        "fuel_type": fuel_type,
                        "price_cpl": float(price_txt),
                        "source_updated_at_utc": src_utc,
                    }
                )
    return list(stations_by_id.values()), prices_out


def fetch_nt(inject_fault: str | None) -> tuple[list[dict], list[dict]]:
    base = _require_env("AU_FUEL_NT_BASE_URL", "NT_BASE_URL").rstrip("/")
    username = _require_env("NT_USERNAME")
    password = _require_env("NT_TOKEN")
    form = urllib.parse.urlencode(
        {"grant_type": "password", "username": username, "password": password}
    ).encode("utf-8")
    _, _, tok_bytes = _http_request(
        "POST",
        f"{base}/api/token",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data=form,
    )
    token = json.loads(tok_bytes.decode("utf-8"))["access_token"]
    auth_hdr = {"Authorization": f"Bearer {token}"}

    _, _, ref_bytes = _http_request(
        "GET", f"{base}/api/v1/getReferenceData", headers=auth_hdr
    )
    ref_data = json.loads(ref_bytes.decode("utf-8"))
    outlets = ref_data.get("Outlets", [])

    stations_out: list[dict] = []
    outlet_ids: list[str] = []
    for o in outlets:
        native_id = str(o["FuelOutletIdentifier"])
        outlet_ids.append(native_id)
        sid = (
            f"BAD_NT_{native_id}"
            if inject_fault == "wrong_station_id"
            else f"NT:{native_id}"
        )
        brand_raw = str(o.get("Brand", ""))
        lat, lng = validate_coords(o.get("Latitude"), o.get("Longitude"))
        stations_out.append(
            {
                "station_id": sid,
                "state": "NT",
                "brand_normalized": normalize_brand(brand_raw),
                "brand_raw": brand_raw,
                "name": str(o.get("Name", "")),
                "address": str(o.get("Address", "")),
                "suburb": o.get("Suburb"),
                "postcode": str(o["Postcode"]) if o.get("Postcode") else None,
                "lat": lat,
                "lng": lng,
            }
        )

    chunk_size = 20 if inject_fault == "nt_over_chunk" else 10
    prices_out: list[dict] = []
    for idx in range(0, len(outlet_ids), chunk_size):
        chunk = outlet_ids[idx : idx + chunk_size]
        _, _, p_bytes = _http_request(
            "POST",
            f"{base}/api/v1/getFuelPrice/fuelOutletIdentifier",
            headers={**auth_hdr, "Content-Type": "application/json"},
            data=json.dumps({"FuelOutletIdentifier": chunk}).encode("utf-8"),
        )
        for entry in json.loads(p_bytes.decode("utf-8")):
            native_id = str(entry["FuelOutletIdentifier"])
            sid = (
                f"BAD_NT_{native_id}"
                if inject_fault == "wrong_station_id"
                else f"NT:{native_id}"
            )
            for af in entry.get("AvailableFuel", []):
                if not af.get("IsAvailable", True) or af.get("Price") is None:
                    continue
                fuel = normalize_fuel(str(af.get("FuelCode", "")))
                if not fuel:
                    continue
                prices_out.append(
                    {
                        "station_id": sid,
                        "state": "NT",
                        "fuel_type": fuel,
                        "price_cpl": float(af["Price"]),
                        "source_updated_at_utc": _parse_iso_utc(af.get("UpdatedAt")),
                    }
                )
    return stations_out, prices_out


class _TgpTableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.tables: list[dict[str, Any]] = []
        self._last_h2 = ""
        self._in_h2 = False
        self._in_table = False
        self._in_row = False
        self._in_cell = False
        self._cell_is_th = False
        self._cur_table: dict[str, Any] | None = None
        self._cur_row: list[str] = []
        self._cur_cell: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        if tag == "h2":
            self._in_h2 = True
            self._last_h2 = ""
        elif tag == "table" and "tgptable" in (attr_map.get("class") or ""):
            self._in_table = True
            self._cur_table = {"heading": self._last_h2.strip(), "headers": [], "rows": []}
        elif self._in_table and tag == "tr":
            self._in_row = True
            self._cur_row = []
        elif self._in_row and tag in ("th", "td"):
            self._in_cell = True
            self._cell_is_th = tag == "th"
            self._cur_cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "h2":
            self._in_h2 = False
        elif tag == "table" and self._in_table:
            if self._cur_table is not None:
                self.tables.append(self._cur_table)
            self._in_table = False
            self._cur_table = None
        elif tag == "tr" and self._in_row and self._cur_table is not None:
            if self._cur_row:
                if not self._cur_table["headers"]:
                    self._cur_table["headers"] = self._cur_row
                else:
                    self._cur_table["rows"].append(self._cur_row)
            self._in_row = False
        elif tag in ("th", "td") and self._in_cell:
            self._cur_row.append("".join(self._cur_cell).strip())
            self._in_cell = False

    def handle_data(self, data: str) -> None:
        if self._in_h2:
            self._last_h2 += data
        elif self._in_cell:
            self._cur_cell.append(data)


def _parse_aip_date(text: str) -> str:
    cleaned = re.sub(r"(\d+)(st|nd|rd|th)\b", r"\1", text.strip())
    for fmt in ("%A, %d %B %Y", "%d %B %Y", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(cleaned, fmt).date().isoformat()
        except ValueError:
            continue
    raise ValueError(f"Unrecognized AIP date header: {text!r}")


def fetch_tgp() -> list[dict[str, Any]]:
    url = _require_env("AU_FUEL_TGP_URL", "TGP_URL")
    _, _, html_bytes = _http_request(
        "GET",
        url,
        headers={"User-Agent": "Mozilla/5.0 (compatible; au-fuel-archive/0.1)"},
    )
    parser = _TgpTableParser()
    parser.feed(html_bytes.decode("utf-8"))
    if not parser.tables:
        raise RuntimeError("No .tgptable elements found in AIP TGP HTML")

    records: list[dict[str, Any]] = []
    for tbl in parser.tables:
        heading = tbl["heading"].lower()
        fuel_type = "DL" if "diesel" in heading else "U91"
        headers = tbl["headers"]
        date_cols = [_parse_aip_date(h) for h in headers[1:]]
        for row in tbl["rows"]:
            city = row[0].strip()
            for idx, d_str in enumerate(date_cols, start=1):
                if idx < len(row) and row[idx]:
                    records.append(
                        {
                            "date": d_str,
                            "terminal_city": city,
                            "fuel_type": fuel_type,
                            "tgp_cpl": float(row[idx]),
                            "source": "AIP",
                        }
                    )
    return records


# ---------------------------------------------------------------------------
# Delta Pipeline, Rollups, Status, and HF Sync
# ---------------------------------------------------------------------------


def _read_existing_rows(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    info = parquet_codec.read_parquet_metadata_and_rows(path, dump_rows=True)
    return info["rows"]


def _write_table(
    path: Path,
    schema: list[tuple[str, str, bool]],
    rows: list[dict[str, Any]],
    inject_fault: str | None,
) -> None:
    compression = "UNCOMPRESSED" if inject_fault == "missing_zstd" else "ZSTD"
    use_schema = list(schema)
    if inject_fault == "wrong_schema" and len(use_schema) > 1:
        use_schema = use_schema[:-1]
    parquet_codec.write_parquet(path, use_schema, rows, compression=compression)


def generate_rollups(
    data_dir: Path, rollups_dir: Path, inject_fault: str | None = None
) -> None:
    rollups_dir.mkdir(parents=True, exist_ok=True)
    (rollups_dir / "cities").mkdir(parents=True, exist_ok=True)

    stations_rows = _read_existing_rows(data_dir / "stations.parquet")
    stations_by_id = {r["station_id"]: r for r in stations_rows}

    tgp_rows = _read_existing_rows(data_dir / "tgp_daily.parquet")
    tgp_lookup: dict[tuple[str, str, str], float] = {}
    for tr in tgp_rows:
        tgp_lookup[(tr["date"], tr["terminal_city"], tr["fuel_type"])] = float(
            tr["tgp_cpl"]
        )

    latest_rows = _read_existing_rows(data_dir / "latest_state.parquet")
    event_rows: list[dict[str, Any]] = []
    pe_dir = data_dir / "price_events"
    if pe_dir.is_dir():
        for pfile in sorted(pe_dir.rglob("*.parquet")):
            event_rows.extend(_read_existing_rows(pfile))

    # Build daily snapshots from latest_state + price_events keyed by (city, date, fuel_type, station_id)
    snapshots: dict[tuple[str, str, str, str], float] = {}
    for ev in event_rows:
        st = stations_by_id.get(ev["station_id"])
        if not st:
            continue
        city = classify_capital_city(
            st["state"], st.get("suburb"), st.get("postcode"), st.get("lat"), st.get("lng")
        )
        if not city or ev["fuel_type"] not in ("U91", "E10", "DL"):
            continue
        date_str = str(ev["recorded_at_utc"])[:10]
        snapshots[(city, date_str, ev["fuel_type"], ev["station_id"])] = float(
            ev["price_cpl"]
        )

    for lr in latest_rows:
        st = stations_by_id.get(lr["station_id"])
        if not st:
            continue
        city = classify_capital_city(
            st["state"], st.get("suburb"), st.get("postcode"), st.get("lat"), st.get("lng")
        )
        if not city or lr["fuel_type"] not in ("U91", "E10", "DL"):
            continue
        date_str = str(lr["last_seen_utc"])[:10]
        snapshots[(city, date_str, lr["fuel_type"], lr["station_id"])] = float(
            lr["price_cpl"]
        )

    grouped: dict[tuple[str, str, str], list[float]] = {}
    for (city, date_str, fuel_type, _), price in snapshots.items():
        grouped.setdefault((city, date_str, fuel_type), []).append(price)

    now_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    dataset_url = (
        "https://huggingface.co/datasets/"
        + _get_env("HF_DATASET_REPO", "HF_REPO", default="au-fuel-archive/au-fuel-prices")
    )

    index_cities: list[dict[str, Any]] = []
    daily_series: list[dict[str, Any]] = []

    for city, slug, state, _ in CAPITAL_CITIES:
        city_days: list[dict[str, Any]] = []
        matching_keys = sorted(
            [k for k in grouped.keys() if k[0] == city], key=lambda k: (k[1], k[2])
        )
        for _, date_str, fuel_type in matching_keys:
            vals = sorted(grouped[(city, date_str, fuel_type)])
            med = round(float(statistics.median(vals)), 2)
            mn = round(min(vals), 2)
            mx = round(max(vals), 2)
            if inject_fault == "bad_rollup_math":
                mn = mx + 50.0
            tgp_fuel = "DL" if fuel_type == "DL" else "U91"
            tgp_val = tgp_lookup.get((date_str, city, tgp_fuel))
            if tgp_val is None:
                # Fallback to most recent TGP for that city & fuel
                city_tgps = sorted(
                    [
                        (d, v)
                        for (d, c, f), v in tgp_lookup.items()
                        if c == city and f == tgp_fuel
                    ]
                )
                if city_tgps:
                    tgp_val = city_tgps[-1][1]
            margin = round(med - tgp_val, 2) if tgp_val is not None else None
            day_entry = {
                "date": date_str,
                "fuel_type": fuel_type,
                "median_cpl": med,
                "min_cpl": mn,
                "max_cpl": mx,
                "station_count": len(vals),
                "tgp_cpl": tgp_val,
                "margin_median_cpl": margin,
            }
            city_days.append(day_entry)
            daily_series.append({"city": city, "slug": slug, "state": state, **day_entry})

        city_payload = {
            "city": city,
            "slug": slug,
            "state": state,
            "generated_at_utc": now_utc,
            "days": city_days,
        }
        (rollups_dir / "cities" / f"{slug}.json").write_text(
            json.dumps(city_payload, indent=2) + "\n", encoding="utf-8"
        )
        latest_date = max((d["date"] for d in city_days), default=None)
        index_cities.append(
            {
                "city": city,
                "slug": slug,
                "state": state,
                "file": f"cities/{slug}.json",
                "latest_date": latest_date,
                "days_count": len(city_days),
            }
        )

    (rollups_dir / "index.json").write_text(
        json.dumps(
            {
                "generated_at_utc": now_utc,
                "dataset_url": dataset_url,
                "fuels": ["U91", "E10", "DL"],
                "cities": index_cities,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    (rollups_dir / "daily.json").write_text(
        json.dumps({"generated_at_utc": now_utc, "series": daily_series}, indent=2)
        + "\n",
        encoding="utf-8",
    )


def _expand_states(spec: str) -> list[str]:
    trimmed = spec.strip()
    if not trimmed:
        raise ValueError(f"invalid state selection: {spec!r}")
    upper = trimmed.upper()
    if upper == "ALL":
        return list(ALL_STATES)
    if upper == "LIVE":
        return list(LIVE_STATES)
    if upper == "DAILY":
        return list(DAILY_STATES)
    out: list[str] = []
    valid_tokens = set(ALL_STATES) | {"TGP"}
    for raw_tok in upper.split(","):
        s = raw_tok.strip()
        if not s:
            raise ValueError(f"invalid state selection: {spec!r}")
        if s == "ALL":
            for st in ALL_STATES:
                if st not in out:
                    out.append(st)
        elif s == "LIVE":
            for st in LIVE_STATES:
                if st not in out:
                    out.append(st)
        elif s == "DAILY":
            for st in DAILY_STATES:
                if st not in out:
                    out.append(st)
        elif s in valid_tokens:
            if s not in out:
                out.append(s)
        else:
            raise ValueError(f"unknown state selection token {s!r} in {spec!r}")
    if not out:
        raise ValueError(f"invalid state selection: {spec!r}")
    return out


def cmd_collect(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir)
    rollups_dir = Path(args.rollups_dir)
    status_file = Path(args.status_file)
    data_dir.mkdir(parents=True, exist_ok=True)
    rollups_dir.mkdir(parents=True, exist_ok=True)
    status_file.parent.mkdir(parents=True, exist_ok=True)

    inject_fault = args.inject_fault
    requested_raw = _expand_states(args.states)
    with_tgp = args.with_tgp or ("TGP" in requested_raw)
    requested_states = [s for s in requested_raw if s != "TGP"]
    now_dt = dt.datetime.now(dt.timezone.utc)
    now_utc = now_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    now_status_utc = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    tasks: dict[str, Any] = {}
    results_by_state: dict[str, tuple[list[dict], list[dict]]] = {}
    errors_by_state: dict[str, str] = {}
    tgp_records: list[dict] = []
    tgp_error: str | None = None

    with ThreadPoolExecutor(max_workers=8) as pool:
        nsw_tas = [s for s in requested_states if s in ("NSW", "TAS")]
        if nsw_tas:
            tasks["NSW_TAS"] = pool.submit(fetch_nsw_tas, nsw_tas, inject_fault)
        if "VIC" in requested_states:
            tasks["VIC"] = pool.submit(fetch_vic, inject_fault)
        if "QLD" in requested_states:
            tasks["QLD"] = pool.submit(fetch_fppdirect, "QLD", 1, inject_fault)
        if "SA" in requested_states:
            tasks["SA"] = pool.submit(fetch_fppdirect, "SA", 4, inject_fault)
        if "WA" in requested_states:
            tasks["WA"] = pool.submit(fetch_wa, inject_fault)
        if "NT" in requested_states:
            tasks["NT"] = pool.submit(fetch_nt, inject_fault)
        if with_tgp:
            tasks["TGP"] = pool.submit(fetch_tgp)

        for key, fut in tasks.items():
            try:
                res = fut.result()
                if key == "TGP":
                    tgp_records = res
                elif key == "NSW_TAS":
                    sts, prs = res
                    for s in nsw_tas:
                        results_by_state[s] = (
                            [x for x in sts if x["state"] == s],
                            [x for x in prs if x["state"] == s],
                        )
                else:
                    results_by_state[key] = res
            except Exception as exc:
                if key == "TGP":
                    tgp_error = str(exc)
                elif key == "NSW_TAS":
                    for s in nsw_tas:
                        errors_by_state[s] = str(exc)
                else:
                    errors_by_state[key] = str(exc)

    # Load existing tables
    existing_stations = {
        r["station_id"]: r for r in _read_existing_rows(data_dir / "stations.parquet")
    }
    existing_latest_list = _read_existing_rows(data_dir / "latest_state.parquet")
    existing_latest: dict[tuple[str, str], dict] = {
        (r["station_id"], r["fuel_type"]): r for r in existing_latest_list
    }
    existing_tgp = {
        (r["date"], r["terminal_city"], r["fuel_type"]): r
        for r in _read_existing_rows(data_dir / "tgp_daily.parquet")
    }

    # Upsert stations
    for st_rows, _ in results_by_state.values():
        for st in st_rows:
            prev = existing_stations.get(st["station_id"])
            first_seen = prev["first_seen_utc"] if prev else now_utc
            lat, lng = validate_coords(st.get("lat"), st.get("lng"))
            existing_stations[st["station_id"]] = {
                **st,
                "lat": lat,
                "lng": lng,
                "first_seen_utc": first_seen,
                "last_seen_utc": now_utc,
            }

    # Diff price events & update latest_state (preserving skipped/failed states)
    if inject_fault == "clobber_skipped_state":
        new_latest: dict[tuple[str, str], dict] = {}
    else:
        new_latest = dict(existing_latest)

    changed_by_state: dict[str, int] = {s: 0 for s in requested_states}
    new_events_by_partition: dict[tuple[str, str, str], list[dict]] = {}

    for st_name, (_, pr_rows) in results_by_state.items():
        if inject_fault != "clobber_skipped_state":
            # Replace prior keys for succeeded state only if we got fresh observations
            pass
        for pr in pr_rows:
            key = (pr["station_id"], pr["fuel_type"])
            prev = existing_latest.get(key)
            changed = (
                inject_fault == "emit_unchanged_events"
                or prev is None
                or abs(float(pr["price_cpl"]) - float(prev["price_cpl"])) > 0.001
            )
            if changed:
                changed_by_state[st_name] = changed_by_state.get(st_name, 0) + 1
                year = now_utc[0:4]
                month = now_utc[5:7]
                part_key = (year, month, pr["state"])
                new_events_by_partition.setdefault(part_key, []).append(
                    {
                        "station_id": pr["station_id"],
                        "state": pr["state"],
                        "fuel_type": pr["fuel_type"],
                        "price_cpl": float(pr["price_cpl"]),
                        "recorded_at_utc": now_utc,
                        "source_updated_at_utc": pr["source_updated_at_utc"],
                    }
                )
            new_latest[key] = {
                "station_id": pr["station_id"],
                "state": pr["state"],
                "fuel_type": pr["fuel_type"],
                "price_cpl": float(pr["price_cpl"]),
                "source_updated_at_utc": pr["source_updated_at_utc"],
                "last_seen_utc": now_utc,
            }

    # Upsert TGP
    for tr in tgp_records:
        existing_tgp[(tr["date"], tr["terminal_city"], tr["fuel_type"])] = tr

    # Write Parquet outputs
    _write_table(
        data_dir / "stations.parquet",
        parquet_helper.STATIONS_SCHEMA,
        list(existing_stations.values()),
        inject_fault,
    )
    _write_table(
        data_dir / "latest_state.parquet",
        parquet_helper.LATEST_STATE_SCHEMA,
        list(new_latest.values()),
        inject_fault,
    )
    _write_table(
        data_dir / "tgp_daily.parquet",
        parquet_helper.TGP_DAILY_SCHEMA,
        list(existing_tgp.values()),
        inject_fault,
    )

    for (year, month, st_code), ev_rows in new_events_by_partition.items():
        part_path = (
            data_dir / "price_events" / f"year={year}" / f"month={month}" / f"state={st_code}.parquet"
        )
        prior_ev = _read_existing_rows(part_path)
        _write_table(
            part_path,
            parquet_helper.PRICE_EVENTS_SCHEMA,
            prior_ev + ev_rows,
            inject_fault,
        )

    # Update status.json preserving consecutive_failures for skipped states
    prior_status = {}
    if status_file.is_file():
        prior_status = json.loads(status_file.read_text(encoding="utf-8"))
    prior_adapters = prior_status.get("adapters", {})

    adapters_status: dict[str, dict[str, Any]] = {}
    for st_code in ALL_STATES:
        prev_a = prior_adapters.get(st_code, {})
        if st_code in results_by_state:
            st_rows, pr_rows = results_by_state[st_code]
            adapters_status[st_code] = {
                "state": st_code,
                "status": "ok",
                "station_count": len(st_rows),
                "price_count": len(pr_rows),
                "changed_events": changed_by_state.get(st_code, 0),
                "consecutive_failures": 0,
                "last_success_utc": now_status_utc,
                "last_error": None,
            }
        elif st_code in errors_by_state:
            adapters_status[st_code] = {
                "state": st_code,
                "status": "error",
                "station_count": 0,
                "price_count": 0,
                "changed_events": 0,
                "consecutive_failures": int(prev_a.get("consecutive_failures", 0)) + 1,
                "last_success_utc": prev_a.get("last_success_utc"),
                "last_error": errors_by_state[st_code],
            }
        elif st_code in prior_adapters:
            skipped_a = dict(prev_a)
            skipped_a["status"] = "skipped"
            adapters_status[st_code] = skipped_a

    if with_tgp:
        prev_tgp = prior_adapters.get("TGP", {})
        if tgp_error is None:
            adapters_status["TGP"] = {
                "state": "TGP",
                "status": "ok",
                "station_count": 7,
                "price_count": len(tgp_records),
                "changed_events": len(tgp_records),
                "consecutive_failures": 0,
                "last_success_utc": now_status_utc,
                "last_error": None,
            }
        else:
            adapters_status["TGP"] = {
                "state": "TGP",
                "status": "error",
                "station_count": 0,
                "price_count": 0,
                "changed_events": 0,
                "consecutive_failures": int(prev_tgp.get("consecutive_failures", 0)) + 1,
                "last_success_utc": prev_tgp.get("last_success_utc"),
                "last_error": tgp_error,
            }
    elif "TGP" in prior_adapters:
        skipped_tgp = dict(prior_adapters["TGP"])
        skipped_tgp["status"] = "skipped"
        adapters_status["TGP"] = skipped_tgp

    num_scheduled_ok = len(results_by_state) + (1 if with_tgp and tgp_error is None else 0)
    num_scheduled_err = len(errors_by_state) + (1 if with_tgp and tgp_error is not None else 0)

    if num_scheduled_err == 0:
        overall = "ok"
    elif num_scheduled_ok > 0:
        overall = "degraded"
    else:
        overall = "error"

    status_file.write_text(
        json.dumps(
            {
                "generated_at_utc": now_status_utc,
                "overall_status": overall,
                "adapters": adapters_status,
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    generate_rollups(data_dir, rollups_dir, inject_fault=inject_fault)

    if overall == "error":
        return 1
    if overall == "degraded" and inject_fault == "fail_on_partial":
        return 1
    return 0


def cmd_rollup(args: argparse.Namespace) -> int:
    generate_rollups(Path(args.data_dir), Path(args.rollups_dir), inject_fault=args.inject_fault)
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    p = Path(args.status_file)
    if not p.is_file():
        print(f"Missing status file: {p}", file=sys.stderr)
        return 1
    data = json.loads(p.read_text(encoding="utf-8"))
    print(json.dumps(data, indent=2))
    if args.fail_threshold is not None:
        breached = any(
            int(v.get("consecutive_failures", 0)) >= args.fail_threshold
            for v in data.get("adapters", {}).values()
        )
        if args.inject_fault == "bad_status_exit":
            return 0 if breached else 1
        return 1 if breached else 0
    return 0


def cmd_smoke(args: argparse.Namespace) -> int:
    targets = _expand_states(args.states)
    if "WA" in targets:
        fetch_wa(args.inject_fault)
    if "TGP" in targets:
        fetch_tgp()
    return 0


def cmd_hf_pull(args: argparse.Namespace) -> int:
    base = _require_env("AU_FUEL_HF_BASE_URL", "HF_BASE_URL").rstrip("/")
    repo = args.repo or _get_env("HF_DATASET_REPO", "HF_REPO", default="au-fuel-archive/au-fuel-prices")
    token = os.environ.get("HF_TOKEN", "")
    hdrs = {"Authorization": f"Bearer {token}"} if token else {}
    data_dir = Path(args.data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)

    _, _, tree_bytes = _http_request(
        "GET", f"{base}/api/datasets/{repo}/tree/main", headers=hdrs
    )
    items = json.loads(tree_bytes.decode("utf-8"))
    for it in items:
        if it.get("type") != "file":
            continue
        rel_path = it["path"]
        _, _, content = _http_request(
            "GET", f"{base}/datasets/{repo}/resolve/main/{rel_path}", headers=hdrs
        )
        dest = data_dir / rel_path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(content)
    return 0


def cmd_hf_push(args: argparse.Namespace) -> int:
    base = _require_env("AU_FUEL_HF_BASE_URL", "HF_BASE_URL").rstrip("/")
    repo = args.repo or _get_env("HF_DATASET_REPO", "HF_REPO", default="au-fuel-archive/au-fuel-prices")
    token = _require_env("HF_TOKEN")
    hdrs = {"Authorization": f"Bearer {token}"}

    upload_files: list[tuple[str, bytes]] = []
    data_dir = Path(args.data_dir)
    for fpath in sorted(data_dir.rglob("*")):
        if fpath.is_file():
            upload_files.append((fpath.relative_to(data_dir).as_posix(), fpath.read_bytes()))

    if args.rollups_dir:
        rdir = Path(args.rollups_dir)
        for fpath in sorted(rdir.rglob("*")):
            if fpath.is_file():
                upload_files.append((f"rollups/{fpath.relative_to(rdir).as_posix()}", fpath.read_bytes()))

    if args.status_file and Path(args.status_file).is_file():
        upload_files.append(("status.json", Path(args.status_file).read_bytes()))

    preupload_payload = {
        "files": [
            {
                "path": rel,
                "size": len(raw),
                "sample": base64.b64encode(raw[:512]).decode("ascii"),
                "oid": hashlib.sha256(raw).hexdigest(),
            }
            for rel, raw in upload_files
        ]
    }
    _, _, pre_bytes = _http_request(
        "POST",
        f"{base}/api/datasets/{repo}/preupload/main",
        headers={**hdrs, "Content-Type": "application/json"},
        data=json.dumps(preupload_payload).encode("utf-8"),
    )
    pre_resp = json.loads(pre_bytes.decode("utf-8"))

    raw_by_path = dict(upload_files)
    ndjson_lines = [
        json.dumps({"key": "header", "value": {"summary": "E2E automated sync"}})
    ]
    for finfo in pre_resp.get("files", []):
        rel = finfo["path"]
        raw = raw_by_path[rel]
        oid = finfo.get("oid") or hashlib.sha256(raw).hexdigest()
        upload_url = finfo.get("uploadUrl")
        if finfo.get("uploadMode") == "lfs" and upload_url:
            _http_request("PUT", upload_url, headers=hdrs, data=raw)
            ndjson_lines.append(
                json.dumps(
                    {
                        "key": "lfsFile",
                        "value": {"path": rel, "algo": "sha256", "oid": oid, "size": len(raw)},
                    }
                )
            )
        else:
            ndjson_lines.append(
                json.dumps(
                    {
                        "key": "file",
                        "value": {
                            "path": rel,
                            "encoding": "base64",
                            "content": base64.b64encode(raw).decode("ascii"),
                        },
                    }
                )
            )

    _http_request(
        "POST",
        f"{base}/api/datasets/{repo}/commit/main",
        headers={**hdrs, "Content-Type": "application/x-ndjson"},
        data=("\n".join(ndjson_lines) + "\n").encode("utf-8"),
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="au-fuel-collector")
    sub = parser.add_subparsers(dest="command", required=True)

    p_collect = sub.add_parser("collect")
    p_collect.add_argument("--states", default="ALL")
    p_collect.add_argument("--with-tgp", action="store_true")
    p_collect.add_argument("--data-dir", required=True)
    p_collect.add_argument("--rollups-dir", required=True)
    p_collect.add_argument("--status-file", required=True)
    p_collect.add_argument("--inject-fault", default=None)

    p_rollup = sub.add_parser("rollup")
    p_rollup.add_argument("--data-dir", required=True)
    p_rollup.add_argument("--rollups-dir", required=True)
    p_rollup.add_argument("--inject-fault", default=None)

    p_status = sub.add_parser("status")
    p_status.add_argument("--status-file", required=True)
    p_status.add_argument("--fail-threshold", type=int, default=None)
    p_status.add_argument("--inject-fault", default=None)

    p_smoke = sub.add_parser("smoke")
    p_smoke.add_argument("--states", default="WA,TGP")
    p_smoke.add_argument("--inject-fault", default=None)

    p_pull = sub.add_parser("hf-pull")
    p_pull.add_argument("--data-dir", required=True)
    p_pull.add_argument("--repo", default=None)
    p_pull.add_argument("--inject-fault", default=None)

    p_push = sub.add_parser("hf-push")
    p_push.add_argument("--data-dir", required=True)
    p_push.add_argument("--rollups-dir", default=None)
    p_push.add_argument("--status-file", default=None)
    p_push.add_argument("--repo", default=None)
    p_push.add_argument("--inject-fault", default=None)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "collect":
            return cmd_collect(args)
        if args.command == "rollup":
            return cmd_rollup(args)
        if args.command == "status":
            return cmd_status(args)
        if args.command == "smoke":
            return cmd_smoke(args)
        if args.command == "hf-pull":
            return cmd_hf_pull(args)
        if args.command == "hf-push":
            return cmd_hf_push(args)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 2


if __name__ == "__main__":
    sys.exit(main())
