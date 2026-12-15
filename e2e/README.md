# End-to-End Test Suite (`e2e/`)

Opaque-box, requirement-driven 4-tier E2E test suite for **Unified Australian Fuel Price & Cycle Archive (`au-fuel-archive`)**.

## Running Tests

```bash
# Real target mode (exercises target/release/au-fuel-collector, web/, .github/workflows/, docs)
python3 e2e/run_e2e.py --tier all --verbose

# Specific tier
python3 e2e/run_e2e.py --tier 1 --verbose

# Self-test mode (exercises mock_collector.py + fault-injection negative tests)
python3 e2e/run_e2e.py --self-test --verbose --json-report /tmp/e2e_m1_selftest.json
```

### CLI Options
- `--tier {1,2,3,4,all}`: Select test tier(s) to execute (`default: all`).
- `--self-test`: Run against `e2e/lib/mock_collector.py` and `e2e/lib/self_test_suite.py` (positive + negative fault-injection checks).
- `--bin <path>`: Override collector executable path.
- `--repo-root <path>`: Override repository root path.
- `--json-report <path>`: Write structured JSON summary report.
- `--verbose` / `-v`: Detailed unittest output.

Exit code is `0` **iff** all executed tests pass (`testsRun > 0`) and (in real mode) every requested tier has `> 0` tests.

## Environment Variable Contract

`MockFuelEnvironment` (`e2e/lib/mock_servers.py`) starts 8 ephemeral `127.0.0.1:0` HTTP servers and returns:
- **Endpoint overrides** (origin-only `*_BASE_URL`, full path for `AU_FUEL_TGP_URL`):
  - `AU_FUEL_NSW_BASE_URL`
  - `AU_FUEL_VIC_BASE_URL`
  - `AU_FUEL_QLD_BASE_URL`
  - `AU_FUEL_SA_BASE_URL`
  - `AU_FUEL_WA_BASE_URL`
  - `AU_FUEL_NT_BASE_URL`
  - `AU_FUEL_TGP_URL` (`http://127.0.0.1:<port>/pricing/terminal-gate-prices`)
  - `AU_FUEL_HF_BASE_URL`
- **Secrets / config**:
  - `NSW_API_KEY`, `NSW_API_SECRET`
  - `VIC_CONSUMER_ID`
  - `QLD_SUBSCRIBER_TOKEN`, `SA_SUBSCRIBER_TOKEN`
  - `NT_USERNAME`, `NT_TOKEN`
  - `HF_TOKEN`, `HF_DATASET_REPO`

`collector_driver.py` strips ambient `AU_FUEL_*` and state secret variables from the subprocess environment before applying test-specific overrides.

## Parquet Inspector (`e2e/parquet_inspect/`)

Standalone Rust crate (`arrow-array`, `arrow-schema`, `parquet` 60.2 with `zstd`) invoked via `e2e/lib/parquet_helper.py` to inspect `.parquet` files and verify Zstd compression, exact column names, Arrow types (`Utf8`, `Float64`, `Date32`, `Timestamp(Microsecond, Some("UTC"))`), nullability, and row contents.

`e2e/lib/parquet_codec.py` provides a pure-Python Thrift Compact Protocol + `zstandard` encoder/decoder used by `mock_collector.py` and as `--self-test` fallback if `cargo` is unavailable.

## Browser Harness & Selector Contract (`e2e/lib/web_harness.py`)

Serves `web/` on `127.0.0.1:0` with virtual `/rollups/*` and `/status.json` overlays and drives headless Chromium via Node v22 WebSocket CDP (`e2e/lib/_cdp_driver.mjs`).

Expected DOM selectors for interactive verification:
- City selector: `#city`, `select[name="city"]`, `[data-city-select]`, or `[data-city]` elements for all 7 capital cities (`Sydney`, `Melbourne`, `Brisbane`, `Perth`, `Adelaide`, `Hobart`, `Darwin`).
- Fuel selector: `#fuel`, `select[name="fuel"]`, `[data-fuel-select]`, or `[data-fuel]` elements for `U91`, `E10`, `DL`.
- Chart container: `svg`, `canvas`, or `[data-chart]`.
- Hugging Face link: `<a href="https://huggingface.co/datasets/...">`.

## Coverage Thresholds

- **Tier 1**: `>= 5` tests per feature (`>= 80` total across 16 features)
- **Tier 2**: `>= 5` tests per feature (`>= 80` total across 16 features)
- **Tier 3**: `>= 16` pairwise cross-feature combination tests
- **Tier 4**: `>= 8` multi-day real-world application scenarios
- **Total minimum**: `>= 184` tests
