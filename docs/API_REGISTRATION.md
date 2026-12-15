# 7-State Fuel API, TGP & Archive Registration Checklist

This guide covers developer registration for every upstream feed, Hugging Face Datasets storage, optional Zenodo archiving, and the exact GitHub Actions Secrets & environment variable mappings used by `au-fuel-collector` (`src/config.rs`) and `.github/workflows/*.yml`.

---

## 1. Upstream Feed Registration Checklist

| Jurisdiction / Service | Portal / Endpoint | Auth Mechanism | Cadence & Operational Notes |
|---|---|---|---|
| **NSW & TAS** (NSW FuelCheck V2) | `https://api.nsw.gov.au` (subscribe to **FuelCheck V2 API**) | OAuth2 Client Credentials (`NSW_FUEL_API_KEY` / `NSW_API_KEY`, `NSW_FUEL_API_SECRET` / `NSW_API_SECRET`) | Real-time. Free tier: 2,500 calls/month. Single subscription covers both `?states=NSW` and `?states=TAS`. Note: ACT stations returned in the NSW payload retain `state = "NSW"`. |
| **VIC** (Service Victoria Servo Saver) | `https://www.service.vic.gov.au` (Fair Fuel Open Data / Servo Saver API application) | Consumer header (`VIC_CONSUMER_ID` / `VIC_FUEL_CONSUMER_ID`) + `x-transactionid` + `User-Agent` | **~24h open-data lag**. Manual application approval required. Strict rate limit: **max 10 requests / 60s** (WAF enforces 1/2/5/10-minute windows). |
| **QLD** (Fuel Price Reporting) | `https://www.fuelpricesqld.com.au` (Data Consumer registration) | `FPDAPI SubscriberToken` (`QLD_FUEL_TOKEN` / `QLD_SUBSCRIBER_TOKEN`) | Real-time (`geoRegionId=1`). Prices returned in tenths of a cent; `9999` sentinel indicates unavailable. |
| **SA** (CBS SAFPIS) | `https://www.safuelpricinginformation.com.au` (Authorised Data Publisher registration) | `FPDAPI SubscriberToken` (`SA_FUEL_TOKEN` / `SA_SUBSCRIBER_TOKEN`) | Real-time (`geoRegionId=4`). Uses shared FPPDirect protocol (tenths of a cent, `9999` sentinel). |
| **WA** (FuelWatch) | `https://www.fuelwatch.wa.gov.au/fuelwatch/fuelWatchRSS` | **No API key required** (unauthenticated RSS/XML) | Daily 24h locked prices. `Day=tomorrow` is published at **14:30 AWST (06:30 UTC)**. |
| **NT** (MyFuel NT) | NT Consumer Affairs (`consumer@nt.gov.au`) Third-Party API access | OAuth2 password grant (`/api/token`) using `NT_USERNAME` + `NT_TOKEN` | Real-time. Outlet prices fetched in chunks of **<= 10** outlet IDs per `POST`; prices returned directly in cpl. |
| **AIP TGP** (Wholesale Benchmark) | `https://aip.com.au/pricing/terminal-gate-prices` | **No API key required** (unauthenticated HTML `.tgptable`) | Daily weekday updates only (`U91` and `DL` across 7 terminal cities). |
| **Hugging Face Datasets** | `https://huggingface.co/settings/tokens` (`write` scope) | Bearer token (`HF_TOKEN`) + target dataset repo (`HF_REPO`) | Stores `stations.parquet`, partitioned `price_events/`, `tgp_daily.parquet`, `latest_state.parquet`, `rollups/`, and `status.json`. |
| **Zenodo** *(optional)* | `https://zenodo.org/account/settings/applications/tokens/new/` (`deposit:write`, `deposit:actions`) | Bearer token (`ZENODO_TOKEN`) | Used by `release-zenodo.yml` on releases and annual Jan 1 snapshots. |

---

## 2. GitHub Actions Secrets & Environment Variable Mapping

Configure secrets under **Repository Settings -> Secrets and variables -> Actions**. The workflows bind both the primary `src/config.rs` environment variable names and common CI aliases using `${{ secrets.PRIMARY || secrets.ALIAS }}`.

| Required / Optional | GitHub Actions Secret (Primary or Alias) | Runtime Env Var (`src/config.rs`) | Used By |
|---|---|---|---|
| Required (Live) | `NSW_FUEL_API_KEY` or `NSW_API_KEY` | `NSW_FUEL_API_KEY` | `collect-live.yml` (`NSW`, `TAS`) |
| Required (Live) | `NSW_FUEL_API_SECRET` or `NSW_API_SECRET` | `NSW_FUEL_API_SECRET` | `collect-live.yml` (`NSW`, `TAS`) |
| Required (Daily) | `VIC_CONSUMER_ID` or `VIC_FUEL_CONSUMER_ID` | `VIC_CONSUMER_ID` | `collect-daily.yml` (`VIC`) |
| Required (Live) | `QLD_FUEL_TOKEN` or `QLD_SUBSCRIBER_TOKEN` | `QLD_FUEL_TOKEN` | `collect-live.yml` (`QLD`) |
| Required (Live) | `SA_FUEL_TOKEN` or `SA_SUBSCRIBER_TOKEN` | `SA_FUEL_TOKEN` | `collect-live.yml` (`SA`) |
| Required (Live) | `NT_USERNAME` or `NT_FUEL_USERNAME` | `NT_USERNAME` | `collect-live.yml` (`NT`) |
| Required (Live) | `NT_TOKEN` or `NT_FUEL_TOKEN` | `NT_TOKEN` | `collect-live.yml` (`NT`) |
| Required (Storage) | `HF_TOKEN` | `HF_TOKEN` | `collect-live.yml`, `collect-daily.yml`, `pages.yml`, `release-zenodo.yml` |
| Optional (Storage) | `HF_REPO` (default `au-fuel-archive/au-fuel-prices`) | `HF_REPO` | All collection/sync workflows |
| Optional (Archive) | `ZENODO_TOKEN` | `ZENODO_TOKEN` | `release-zenodo.yml` |

### Additional Runtime Overrides (`src/config.rs`)
- `WA_DAY`: `"today"` (default) or `"tomorrow"` (for runs after 14:30 AWST).
- `VIC_MIN_INTERVAL_MS`, `NT_CHUNK_SIZE`, `NT_CHUNK_DELAY_MS`: pacing knobs for rate-limited APIs.
- `NSW_FUEL_BASE_URL`, `VIC_BASE_URL`, `QLD_BASE_URL`, `SA_BASE_URL`, `WA_BASE_URL`, `NT_BASE_URL`, `TGP_URL`, `HF_BASE_URL`: endpoint overrides for mock testing.
- `AU_FUEL_CONNECT_TIMEOUT_SECS`, `AU_FUEL_REQUEST_TIMEOUT_SECS`, `AU_FUEL_ADAPTER_TIMEOUT_SECS`, `AU_FUEL_MAX_CONCURRENCY`, `AU_FUEL_RATE_LIMIT_BACKOFF_SECS`: runner & HTTP resilience tuning.
