# Unified Australian Fuel Price & Cycle Archive (`au-fuel-archive`)

A single compiled Rust collector (`au-fuel-collector`), change-only Apache Arrow/Parquet delta pipeline, Hugging Face Datasets sync, GitHub Actions hybrid scheduler, and zero-CDN static GitHub Pages price-cycle dashboard covering all **7 Australian jurisdictions** plus **AIP daily Terminal Gate Prices (TGP)**.

- **Dataset Repository:** `https://huggingface.co/datasets/au-fuel-archive/au-fuel-prices`
- **Dashboard:** `web/` (deployed via `.github/workflows/pages.yml`)
- **Architecture & Schemas:** [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- **API Registration & Secrets:** [`docs/API_REGISTRATION.md`](docs/API_REGISTRATION.md)

---

## Covered Jurisdictions & Wholesale Benchmark

| Scope | Source | Schedule | Auth |
|---|---|---|---|
| `NSW`, `TAS` | NSW FuelCheck V2 API | Every 3h (`collect-live.yml`) | OAuth2 Client Credentials |
| `QLD` | QLD Fuel Price Reporting (FPPDirect) | Every 3h (`collect-live.yml`) | `SubscriberToken` |
| `SA` | SA CBS SAFPIS (FPPDirect) | Every 3h (`collect-live.yml`) | `SubscriberToken` |
| `NT` | MyFuel NT API | Every 3h (`collect-live.yml`) | OAuth2 Password Grant |
| `VIC` | Service Victoria Servo Saver (24h lag) | Daily 07:00 UTC (`collect-daily.yml`) | `x-consumer-id` |
| `WA` | WA FuelWatch RSS/XML (24h locked) | Daily 07:00 UTC (`collect-daily.yml`) | Unauthenticated |
| `TGP` | AIP Terminal Gate Prices (weekdays, `U91`/`DL`) | Daily 07:00 UTC (`collect-daily.yml`) | Unauthenticated |

---

## Quickstart

### 1. Build & Test Rust Collector
```bash
cargo build --release
cargo test
```

### 2. Collector CLI Usage (`au-fuel-collector`)
```bash
# Collect live states (NSW, TAS, QLD, SA, NT) and update delta Parquet + status.json
./target/release/au-fuel-collector collect \
  --states LIVE \
  --data-dir ./data \
  --rollups-dir ./rollups \
  --status-file ./status.json

# Collect 24h states (VIC, WA) + AIP TGP and rebuild rollups
./target/release/au-fuel-collector collect \
  --states DAILY,TGP \
  --data-dir ./data \
  --rollups-dir ./rollups \
  --status-file ./status.json

# Recompute capital-city rollups from existing Parquet data
./target/release/au-fuel-collector rollup --data-dir ./data --rollups-dir ./rollups

# Check adapter health & consecutive-failure threshold
./target/release/au-fuel-collector status --status-file ./status.json --fail-threshold 3

# Optional read-only live smoke tests (unauthenticated feeds: WA FuelWatch + AIP TGP)
./target/release/au-fuel-collector smoke --states WA,TGP
cargo test --test live_smoke -- --ignored
```

### 3. Hugging Face Sync Helper (`scripts/hf_sync.py`)
```bash
# Pull latest Parquet state, rollups, and status.json (allows empty bootstrap repo)
python3 scripts/hf_sync.py pull \
  --repo au-fuel-archive/au-fuel-prices \
  --data-dir ./data \
  --rollups-dir ./rollups \
  --status-file ./status.json \
  --include-current-month \
  --allow-missing

# Dry-run push
python3 scripts/hf_sync.py push \
  --dry-run \
  --data-dir ./data \
  --rollups-dir ./rollups \
  --status-file ./status.json \
  --skip-if-no-token
```

### 4. Dashboard & Workflow Tests
```bash
# Preview static dashboard locally
python3 -m http.server 8080 --directory web

# Run Node 22 + headless Chromium CDP dashboard tests
node --test tests_web/web.test.mjs

# Validate GitHub Actions workflows, secrets coverage, and metadata
python3 tests_web/validate_workflows.py
```

---

## Dataset Artifacts (`au-fuel-archive/au-fuel-prices`)

- `stations.parquet`: Canonical station metadata (`station_id` = `{STATE}:{native_id}`)
- `price_events/year=YYYY/month=MM/state=XX.parquet`: Append-only Zstd Parquet price changes
- `tgp_daily.parquet`: Daily wholesale Terminal Gate Prices (`U91`, `DL`)
- `latest_state.parquet`: Current price snapshot per `(station_id, fuel_type)`
- `rollups/index.json`, `rollups/daily.json`, `rollups/cities/<slug>.json`: Compact capital-city aggregates
- `status.json`: Adapter health & `consecutive_failures` state

---

## Licensing & Attribution

- **Code:** Dual-licensed under [`LICENSE-MIT`](LICENSE-MIT) or [`LICENSE-APACHE`](LICENSE-APACHE) (`MIT OR Apache-2.0`).
- **Datasets & Rollups:** [`DATA_LICENSE`](DATA_LICENSE) (CC-BY 4.0 for derived schemas, rollups, and CC-BY jurisdictions; subject to WA *Petroleum Products Pricing Act 1983* and AIP TGP copyright terms).
- **Mandatory Upstream Notices:** See [`ATTRIBUTION.md`](ATTRIBUTION.md).
