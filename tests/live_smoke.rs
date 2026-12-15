//! Optional unauthenticated read-only live smoke tests against public feeds.
//!
//! These tests are marked `#[ignore]` so offline `cargo test` runs never fail
//! in CI or sandboxed environments. To execute them against live endpoints:
//!
//! ```bash
//! cargo test --test live_smoke -- --ignored --nocapture
//! ```

use std::collections::HashSet;
use std::sync::Arc;

use chrono::Utc;

use au_fuel_archive::adapters::tgp::AipTgpAdapter;
use au_fuel_archive::adapters::wa::WaAdapter;
use au_fuel_archive::adapters::{AdapterContext, FuelAdapter, TgpAdapter};
use au_fuel_archive::config::AppConfig;
use au_fuel_archive::model::{CapitalCity, FuelType, StateCode};

fn live_ctx() -> AdapterContext {
    let config = Arc::new(AppConfig::from_env());
    let http = config.build_http_client().expect("http client");
    AdapterContext {
        http,
        config,
        now_utc: Utc::now(),
    }
}

#[tokio::test]
#[ignore = "requires outbound network access"]
async fn live_smoke_wa_fuelwatch() {
    let out = WaAdapter::new()
        .fetch(&live_ctx())
        .await
        .expect("WA FuelWatch live fetch");

    assert!(!out.stations.is_empty(), "expected WA stations");
    assert!(!out.prices.is_empty(), "expected WA prices");
    assert!(out
        .stations
        .iter()
        .all(|s| s.state == StateCode::WA && s.station_id.starts_with("WA:")));
    assert!(out.prices.iter().any(|p| p.fuel_type == FuelType::U91));
    assert!(out.prices.iter().any(|p| p.fuel_type == FuelType::DL));
}

#[tokio::test]
#[ignore = "requires outbound network access"]
async fn live_smoke_aip_tgp() {
    let records = AipTgpAdapter::new()
        .fetch(&live_ctx())
        .await
        .expect("AIP TGP live fetch");

    assert!(!records.is_empty(), "expected AIP TGP records");
    let cities: HashSet<CapitalCity> = records.iter().map(|r| r.terminal_city).collect();
    assert_eq!(cities.len(), 7, "expected all 7 capital cities");
    assert!(records.iter().any(|r| r.fuel_type == FuelType::U91));
    assert!(records.iter().any(|r| r.fuel_type == FuelType::DL));
    assert!(records.iter().all(|r| r.tgp_cpl > 0.0 && r.source == "AIP"));
}
