# Architecture — Unified Australian Fuel Price & Cycle Archive

## 1. System Overview

`au-fuel-archive` is a compiled Rust collector (`au-fuel-collector`) paired with a change-only Apache Arrow/Parquet delta pipeline, Hugging Face Datasets remote storage, GitHub Actions hybrid orchestration, and a zero-CDN static GitHub Pages dashboard (`web/`).

```text
  7 State Adapters + AIP TGP
   ├─ NSW + TAS (FuelCheck V2 OAuth2)
   ├─ VIC (Service Victoria 24h open-data API)
   ├─ QLD & SA (FPPDirect SubscriberToken APIs)
   ├─ WA (FuelWatch RSS/XML, 24h locked)
   ├─ NT (MyFuel NT OAuth2 + chunked POST)
   └─ AIP TGP (Weekday terminal gate prices HTML)
            │
            ▼  tokio::JoinSet (parallel + timeout + error isolation)
      runner.rs + normalize.rs
            │
            ├──► status.json (adapter health & consecutive_failures)
            │
            ▼  diff against prior latest_state.parquet
     pipeline/delta.rs + parquet_io.rs (Arrow + Zstd)
            ├──► stations.parquet
            ├──► price_events/year=YYYY/month=MM/state=XX.parquet
            ├──► tgp_daily.parquet
            └──► latest_state.parquet
            │
            ▼
     pipeline/rollups.rs
            └──► rollups/{index.json, daily.json, cities/<slug>.json}
                      │
                      ├──► scripts/hf_sync.py -> Hugging Face Datasets (+ Zenodo)
                      └──► web/ -> GitHub Pages Dashboard
```

---

## 2. Canonical Arrow / Parquet Schemas (`Compression::ZSTD`)

1. **`stations.parquet`**:
   - `station_id: Utf8` (non-null, format `"{STATE}:{native_id}"`)
   - `state: Utf8` (non-null: `NSW | TAS | VIC | QLD | WA | SA | NT`)
   - `brand_normalized: Utf8` (non-null)
   - `brand_raw: Utf8` (non-null)
   - `name: Utf8` (non-null)
   - `address: Utf8` (non-null)
   - `suburb: Utf8` (nullable)
   - `postcode: Utf8` (nullable)
   - `lat: Float64` (nullable)
   - `lng: Float64` (nullable)
   - `first_seen_utc: Timestamp(Microsecond, Some("UTC"))` (non-null)
   - `last_seen_utc: Timestamp(Microsecond, Some("UTC"))` (non-null)

2. **`price_events/year=YYYY/month=MM/state=XX.parquet`**:
   - `station_id: Utf8` (non-null)
   - `state: Utf8` (non-null)
   - `fuel_type: Utf8` (non-null: `U91 | E10 | P95 | P98 | DL | PDL | LPG | E85 | ADBLUE`)
   - `price_cpl: Float64` (non-null, cents per litre)
   - `recorded_at_utc: Timestamp(Microsecond, Some("UTC"))` (non-null)
   - `source_updated_at_utc: Timestamp(Microsecond, Some("UTC"))` (nullable)

3. **`tgp_daily.parquet`**:
   - `date: Date32` (non-null)
   - `terminal_city: Utf8` (non-null)
   - `fuel_type: Utf8` (non-null: `U91 | DL`)
   - `tgp_cpl: Float64` (non-null)
   - `source: Utf8` (non-null)

4. **`latest_state.parquet`**:
   - `station_id: Utf8` (non-null)
   - `state: Utf8` (non-null)
   - `fuel_type: Utf8` (non-null)
   - `price_cpl: Float64` (non-null)
   - `source_updated_at_utc: Timestamp(Microsecond, Some("UTC"))` (nullable)
   - `last_seen_utc: Timestamp(Microsecond, Some("UTC"))` (non-null)

---

## 3. Change-Only Delta & Partial-Failure Isolation

1. **Pull Prior State**: Workflows pull `latest_state.parquet`, `stations.parquet`, `tgp_daily.parquet`, current-month `price_events/`, and `status.json` from Hugging Face via `scripts/hf_sync.py`.
2. **Isolated Parallel Collection**: `runner.rs` runs scheduled adapters concurrently with per-adapter timeouts. If one adapter fails, the remaining adapters still complete.
3. **Change-Only Diff**: Each observation `(station_id, fuel_type)` is compared against `latest_state.parquet`. Only new keys or price changes (`|new_price_cpl - old_price_cpl| > 0.001`) are appended to Hive-partitioned `price_events/year=YYYY/month=MM/state=XX.parquet`.
4. **State Preservation**: `latest_state.parquet` always refreshes `last_seen_utc` for active stations while preserving prior rows for unscheduled (`skipped`) or failed (`error`) jurisdictions.
5. **Failure Escalation**: `status.json` increments `consecutive_failures` on error and resets to `0` on success. Workflows run `au-fuel-collector status --fail-threshold 3` and open/update/close a GitHub Issue via `actions/github-script@v7`.

---

## 4. Rollups, Dashboard, Hugging Face & Zenodo

- **Capital-City Rollups**: `rollups/index.json`, `rollups/cities/<slug>.json`, and `rollups/daily.json` compute daily `median_cpl`, `min_cpl`, `max_cpl`, `station_count`, `tgp_cpl`, and `margin_median_cpl` for all 7 capital cities (`Sydney`, `Melbourne`, `Brisbane`, `Perth`, `Adelaide`, `Hobart`, `Darwin`) across `U91`, `E10`, and `DL`. Weekend/holiday and `E10` TGP/margin fields serialize explicitly as JSON `null`.
- **Static Dashboard (`web/`)**: Pure ES6 modules + responsive SVG chart with zero external CDN dependencies and relative `./` asset/data URLs so it operates identically on GitHub Pages project subpaths and local HTTP servers.
- **Annual Archive (`release-zenodo.yml`)**: Packages Parquet datasets, rollups, `DATA_LICENSE`, `ATTRIBUTION.md`, `CITATION.cff`, and `.zenodo.json` into a versioned `.tar.gz` + `.sha256` and optionally deposits to Zenodo when `ZENODO_TOKEN` is configured.
