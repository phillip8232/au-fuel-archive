use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{NaiveDate, TimeZone, Utc};

use au_fuel_archive::adapters::{
    AdapterContext, AdapterError, AdapterOutput, FuelAdapter, TgpAdapter,
};
use au_fuel_archive::config::{AppConfig, StateSelection};
use au_fuel_archive::model::{
    AdapterHealth, AdapterStatus, CapitalCity, FuelType, OverallStatus, RawPriceRecord, RunStatus,
    StateCode, StationRecord, TgpDailyRecord,
};
use au_fuel_archive::runner::run_collection;

fn make_ctx(timeout: Duration, now_utc: chrono::DateTime<Utc>) -> AdapterContext {
    let config = Arc::new(AppConfig::default().with_adapter_timeout(timeout));
    let http = config.build_http_client().expect("http client");
    AdapterContext {
        http,
        config,
        now_utc,
    }
}

fn sample_station(state: StateCode, native_id: &str, now: chrono::DateTime<Utc>) -> StationRecord {
    StationRecord {
        station_id: format!("{}:{}", state.as_str(), native_id),
        state,
        brand_normalized: "Ampol".to_string(),
        brand_raw: "Ampol".to_string(),
        name: format!("Ampol {native_id}"),
        address: "1 Main St".to_string(),
        suburb: Some("Testville".to_string()),
        postcode: Some("2000".to_string()),
        lat: Some(-33.87),
        lng: Some(151.21),
        first_seen_utc: now,
        last_seen_utc: now,
    }
}

fn sample_price(
    state: StateCode,
    native_id: &str,
    fuel_type: FuelType,
    price_cpl: f64,
    now: chrono::DateTime<Utc>,
) -> RawPriceRecord {
    RawPriceRecord {
        station_id: format!("{}:{}", state.as_str(), native_id),
        state,
        fuel_type,
        price_cpl,
        recorded_at_utc: now,
        source_updated_at_utc: Some(now),
    }
}

enum MockBehavior {
    Ok(AdapterOutput),
    Http503,
    RateLimited,
    MissingCredentials,
    Sleep(Duration),
    Panic(&'static str),
}

struct MockFuelAdapter {
    id: &'static str,
    states: &'static [StateCode],
    behavior: MockBehavior,
}

#[async_trait::async_trait]
impl FuelAdapter for MockFuelAdapter {
    fn id(&self) -> &'static str {
        self.id
    }

    fn states(&self) -> &'static [StateCode] {
        self.states
    }

    async fn fetch(&self, _ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError> {
        match &self.behavior {
            MockBehavior::Ok(out) => Ok(out.clone()),
            MockBehavior::Http503 => Err(AdapterError::Http {
                adapter: self.id.to_string(),
                status: Some(503),
                message: "service unavailable".to_string(),
            }),
            MockBehavior::RateLimited => Err(AdapterError::RateLimited {
                adapter: self.id.to_string(),
                retry_after_secs: Some(60),
                message: "429".to_string(),
            }),
            MockBehavior::MissingCredentials => Err(AdapterError::MissingCredentials {
                adapter: self.id.to_string(),
                missing: "TOKEN",
            }),
            MockBehavior::Sleep(dur) => {
                tokio::time::sleep(*dur).await;
                Ok(AdapterOutput::default())
            }
            MockBehavior::Panic(msg) => panic!("{msg}"),
        }
    }
}

struct MockTgpAdapter {
    fail_parse: bool,
}

#[async_trait::async_trait]
impl TgpAdapter for MockTgpAdapter {
    fn id(&self) -> &'static str {
        "tgp"
    }

    async fn fetch(&self, _ctx: &AdapterContext) -> Result<Vec<TgpDailyRecord>, AdapterError> {
        if self.fail_parse {
            Err(AdapterError::Parse {
                adapter: "tgp".to_string(),
                message: "missing .tgptable".to_string(),
            })
        } else {
            Ok(vec![TgpDailyRecord {
                date: NaiveDate::from_ymd_opt(2026, 12, 15).unwrap(),
                terminal_city: CapitalCity::Sydney,
                fuel_type: FuelType::U91,
                tgp_cpl: 185.2,
                source: "AIP".to_string(),
            }])
        }
    }
}

#[tokio::test]
async fn partial_failure_isolates_http_error_and_emits_healthy_peers() {
    let now = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
    let ctx = make_ctx(Duration::from_secs(2), now);

    let adapters: Vec<Arc<dyn FuelAdapter>> = vec![
        Arc::new(MockFuelAdapter {
            id: "nsw",
            states: &[StateCode::NSW],
            behavior: MockBehavior::Ok(AdapterOutput {
                stations: vec![sample_station(StateCode::NSW, "101", now)],
                prices: vec![sample_price(
                    StateCode::NSW,
                    "101",
                    FuelType::U91,
                    195.9,
                    now,
                )],
                warnings: vec![],
            }),
        }),
        Arc::new(MockFuelAdapter {
            id: "qld",
            states: &[StateCode::QLD],
            behavior: MockBehavior::Ok(AdapterOutput {
                stations: vec![sample_station(StateCode::QLD, "202", now)],
                prices: vec![sample_price(
                    StateCode::QLD,
                    "202",
                    FuelType::DL,
                    189.5,
                    now,
                )],
                warnings: vec![],
            }),
        }),
        Arc::new(MockFuelAdapter {
            id: "vic",
            states: &[StateCode::VIC],
            behavior: MockBehavior::Http503,
        }),
    ];

    let (batch, status) = run_collection(&ctx, &adapters, None, &StateSelection::all(), None).await;

    assert_eq!(batch.stations.len(), 2);
    assert_eq!(batch.prices.len(), 2);
    assert_eq!(status.overall_status, OverallStatus::Degraded);

    assert_eq!(status.adapters["NSW"].status, AdapterHealth::Ok);
    assert_eq!(status.adapters["NSW"].consecutive_failures, 0);
    assert_eq!(status.adapters["QLD"].status, AdapterHealth::Ok);
    assert_eq!(status.adapters["QLD"].consecutive_failures, 0);
    assert_eq!(status.adapters["VIC"].status, AdapterHealth::Error);
    assert_eq!(status.adapters["VIC"].consecutive_failures, 1);
    assert!(status.adapters["VIC"]
        .last_error
        .as_deref()
        .unwrap()
        .contains("503"));
}

#[tokio::test]
async fn timeout_and_panic_are_isolated_per_adapter() {
    let now = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
    let ctx = make_ctx(Duration::from_millis(50), now);

    let adapters: Vec<Arc<dyn FuelAdapter>> = vec![
        Arc::new(MockFuelAdapter {
            id: "nsw",
            states: &[StateCode::NSW],
            behavior: MockBehavior::Sleep(Duration::from_secs(5)),
        }),
        Arc::new(MockFuelAdapter {
            id: "sa",
            states: &[StateCode::SA],
            behavior: MockBehavior::Panic("simulated panic"),
        }),
        Arc::new(MockFuelAdapter {
            id: "wa",
            states: &[StateCode::WA],
            behavior: MockBehavior::Ok(AdapterOutput {
                stations: vec![sample_station(StateCode::WA, "303", now)],
                prices: vec![sample_price(
                    StateCode::WA,
                    "303",
                    FuelType::U91,
                    182.1,
                    now,
                )],
                warnings: vec![],
            }),
        }),
    ];

    let started = std::time::Instant::now();
    let (batch, status) = run_collection(&ctx, &adapters, None, &StateSelection::all(), None).await;
    assert!(started.elapsed() < Duration::from_secs(2));

    assert_eq!(batch.stations.len(), 1);
    assert_eq!(batch.stations[0].state, StateCode::WA);
    assert_eq!(status.overall_status, OverallStatus::Degraded);
    assert_eq!(status.adapters["WA"].status, AdapterHealth::Ok);
    assert_eq!(status.adapters["NSW"].status, AdapterHealth::Error);
    assert!(status.adapters["NSW"]
        .last_error
        .as_deref()
        .unwrap()
        .contains("timeout"));
    assert_eq!(status.adapters["SA"].status, AdapterHealth::Error);
    assert!(status.adapters["SA"]
        .last_error
        .as_deref()
        .unwrap()
        .contains("simulated panic"));
}

#[tokio::test]
async fn consecutive_failures_increment_and_reset_on_recovery() {
    let t0 = Utc.with_ymd_and_hms(2026, 12, 15, 1, 0, 0).unwrap();
    let t1 = Utc.with_ymd_and_hms(2026, 12, 15, 2, 0, 0).unwrap();
    let t2 = Utc.with_ymd_and_hms(2026, 12, 15, 3, 0, 0).unwrap();
    let t3 = Utc.with_ymd_and_hms(2026, 12, 15, 4, 0, 0).unwrap();

    let mut initial_adapters = BTreeMap::new();
    initial_adapters.insert(
        "NT".to_string(),
        AdapterStatus {
            state: "NT".to_string(),
            status: AdapterHealth::Ok,
            station_count: 10,
            price_count: 30,
            changed_events: 5,
            consecutive_failures: 0,
            last_success_utc: Some(t0),
            last_error: None,
        },
    );
    let prior_0 = RunStatus {
        generated_at_utc: t0,
        overall_status: OverallStatus::Ok,
        adapters: initial_adapters,
    };

    let failing_nt: Vec<Arc<dyn FuelAdapter>> = vec![Arc::new(MockFuelAdapter {
        id: "nt",
        states: &[StateCode::NT],
        behavior: MockBehavior::Http503,
    })];
    let selection = StateSelection::from_states([StateCode::NT], false);

    let (_, run1) = run_collection(
        &make_ctx(Duration::from_secs(2), t1),
        &failing_nt,
        None,
        &selection,
        Some(&prior_0),
    )
    .await;
    assert_eq!(run1.adapters["NT"].consecutive_failures, 1);
    assert_eq!(run1.adapters["NT"].last_success_utc, Some(t0));
    assert_eq!(run1.overall_status, OverallStatus::Error);

    let (_, run2) = run_collection(
        &make_ctx(Duration::from_secs(2), t2),
        &failing_nt,
        None,
        &selection,
        Some(&run1),
    )
    .await;
    assert_eq!(run2.adapters["NT"].consecutive_failures, 2);
    assert_eq!(run2.adapters["NT"].last_success_utc, Some(t0));

    let recovering_nt: Vec<Arc<dyn FuelAdapter>> = vec![Arc::new(MockFuelAdapter {
        id: "nt",
        states: &[StateCode::NT],
        behavior: MockBehavior::Ok(AdapterOutput {
            stations: vec![sample_station(StateCode::NT, "404", t3)],
            prices: vec![sample_price(StateCode::NT, "404", FuelType::DL, 205.0, t3)],
            warnings: vec![],
        }),
    })];

    let (_, run3) = run_collection(
        &make_ctx(Duration::from_secs(2), t3),
        &recovering_nt,
        None,
        &selection,
        Some(&run2),
    )
    .await;
    assert_eq!(run3.adapters["NT"].status, AdapterHealth::Ok);
    assert_eq!(run3.adapters["NT"].consecutive_failures, 0);
    assert_eq!(run3.adapters["NT"].last_success_utc, Some(t3));
    assert_eq!(run3.adapters["NT"].last_error, None);
    assert_eq!(run3.overall_status, OverallStatus::Ok);
}

#[tokio::test]
async fn skipped_adapters_preserve_prior_failures_and_do_not_degrade_run() {
    let t0 = Utc.with_ymd_and_hms(2026, 12, 15, 0, 0, 0).unwrap();
    let t1 = Utc.with_ymd_and_hms(2026, 12, 15, 3, 0, 0).unwrap();

    let mut prior_adapters = BTreeMap::new();
    prior_adapters.insert(
        "VIC".to_string(),
        AdapterStatus {
            state: "VIC".to_string(),
            status: AdapterHealth::Error,
            station_count: 0,
            price_count: 0,
            changed_events: 0,
            consecutive_failures: 2,
            last_success_utc: Some(t0),
            last_error: Some("429".to_string()),
        },
    );
    prior_adapters.insert(
        "WA".to_string(),
        AdapterStatus {
            state: "WA".to_string(),
            status: AdapterHealth::Ok,
            station_count: 500,
            price_count: 1500,
            changed_events: 20,
            consecutive_failures: 0,
            last_success_utc: Some(t0),
            last_error: None,
        },
    );
    let prior = RunStatus {
        generated_at_utc: t0,
        overall_status: OverallStatus::Degraded,
        adapters: prior_adapters,
    };

    let adapters: Vec<Arc<dyn FuelAdapter>> = vec![
        Arc::new(MockFuelAdapter {
            id: "nsw",
            states: &[StateCode::NSW],
            behavior: MockBehavior::Ok(AdapterOutput {
                stations: vec![sample_station(StateCode::NSW, "1", t1)],
                prices: vec![sample_price(StateCode::NSW, "1", FuelType::U91, 190.0, t1)],
                warnings: vec![],
            }),
        }),
        Arc::new(MockFuelAdapter {
            id: "qld",
            states: &[StateCode::QLD],
            behavior: MockBehavior::Ok(AdapterOutput {
                stations: vec![sample_station(StateCode::QLD, "2", t1)],
                prices: vec![sample_price(StateCode::QLD, "2", FuelType::E10, 188.0, t1)],
                warnings: vec![],
            }),
        }),
    ];

    let selection = StateSelection::from_states([StateCode::NSW, StateCode::QLD], false);
    let (_, status) = run_collection(
        &make_ctx(Duration::from_secs(2), t1),
        &adapters,
        None,
        &selection,
        Some(&prior),
    )
    .await;

    assert_eq!(status.overall_status, OverallStatus::Ok);
    assert_eq!(status.adapters["VIC"].status, AdapterHealth::Skipped);
    assert_eq!(status.adapters["VIC"].consecutive_failures, 2);
    assert_eq!(status.adapters["VIC"].last_error.as_deref(), Some("429"));
    assert_eq!(status.adapters["WA"].status, AdapterHealth::Skipped);
    assert_eq!(status.adapters["WA"].last_success_utc, Some(t0));
}

#[tokio::test]
async fn all_scheduled_adapters_failing_sets_overall_error() {
    let now = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
    let ctx = make_ctx(Duration::from_secs(2), now);

    let adapters: Vec<Arc<dyn FuelAdapter>> = vec![
        Arc::new(MockFuelAdapter {
            id: "qld",
            states: &[StateCode::QLD],
            behavior: MockBehavior::MissingCredentials,
        }),
        Arc::new(MockFuelAdapter {
            id: "sa",
            states: &[StateCode::SA],
            behavior: MockBehavior::RateLimited,
        }),
    ];

    let (batch, status) = run_collection(&ctx, &adapters, None, &StateSelection::all(), None).await;

    assert!(batch.stations.is_empty());
    assert!(batch.prices.is_empty());
    assert_eq!(status.overall_status, OverallStatus::Error);
    assert_eq!(status.adapters["QLD"].status, AdapterHealth::Error);
    assert_eq!(status.adapters["SA"].status, AdapterHealth::Error);
}

#[tokio::test]
async fn tgp_failure_does_not_block_fuel_adapters() {
    let now = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
    let ctx = make_ctx(Duration::from_secs(2), now);

    let adapters: Vec<Arc<dyn FuelAdapter>> = vec![Arc::new(MockFuelAdapter {
        id: "wa",
        states: &[StateCode::WA],
        behavior: MockBehavior::Ok(AdapterOutput {
            stations: vec![sample_station(StateCode::WA, "500", now)],
            prices: vec![sample_price(
                StateCode::WA,
                "500",
                FuelType::U91,
                179.9,
                now,
            )],
            warnings: vec![],
        }),
    })];
    let tgp: Arc<dyn TgpAdapter> = Arc::new(MockTgpAdapter { fail_parse: true });

    let selection = StateSelection::from_states([StateCode::WA], true);
    let (batch, status) = run_collection(&ctx, &adapters, Some(&tgp), &selection, None).await;

    assert_eq!(batch.stations.len(), 1);
    assert_eq!(batch.prices.len(), 1);
    assert!(batch.tgp_records.is_empty());
    assert_eq!(status.overall_status, OverallStatus::Degraded);
    assert_eq!(status.adapters["WA"].status, AdapterHealth::Ok);
    assert_eq!(status.adapters["TGP"].status, AdapterHealth::Error);
    assert_eq!(status.adapters["TGP"].consecutive_failures, 1);
}

#[tokio::test]
async fn multi_state_adapter_updates_all_covered_states_and_filters_subsets() {
    let now = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
    let ctx = make_ctx(Duration::from_secs(2), now);

    let ok_multi: Vec<Arc<dyn FuelAdapter>> = vec![Arc::new(MockFuelAdapter {
        id: "nsw_tas",
        states: &[StateCode::NSW, StateCode::TAS],
        behavior: MockBehavior::Ok(AdapterOutput {
            stations: vec![
                sample_station(StateCode::NSW, "10", now),
                sample_station(StateCode::NSW, "11", now),
                sample_station(StateCode::TAS, "20", now),
            ],
            prices: vec![
                sample_price(StateCode::NSW, "10", FuelType::U91, 192.0, now),
                sample_price(StateCode::NSW, "11", FuelType::E10, 189.0, now),
                sample_price(StateCode::NSW, "11", FuelType::DL, 199.0, now),
                sample_price(StateCode::TAS, "20", FuelType::U91, 201.0, now),
            ],
            warnings: vec![],
        }),
    })];

    let (batch, status) = run_collection(&ctx, &ok_multi, None, &StateSelection::all(), None).await;
    assert_eq!(batch.stations.len(), 3);
    assert_eq!(batch.prices.len(), 4);
    assert_eq!(status.overall_status, OverallStatus::Ok);
    assert_eq!(status.adapters["NSW"].station_count, 2);
    assert_eq!(status.adapters["NSW"].price_count, 3);
    assert_eq!(status.adapters["TAS"].station_count, 1);
    assert_eq!(status.adapters["TAS"].price_count, 1);

    // Subset selection (--states NSW) only records/keeps NSW and does not mark TAS as ok
    let nsw_only = StateSelection::from_states([StateCode::NSW], false);
    let (sub_batch, sub_status) =
        run_collection(&ctx, &ok_multi, None, &nsw_only, Some(&status)).await;
    assert_eq!(sub_batch.stations.len(), 2);
    assert_eq!(sub_batch.prices.len(), 3);
    assert_eq!(sub_status.adapters["NSW"].status, AdapterHealth::Ok);
    assert_eq!(sub_status.adapters["TAS"].status, AdapterHealth::Skipped);

    // Failure on multi-state adapter increments both NSW and TAS
    let fail_multi: Vec<Arc<dyn FuelAdapter>> = vec![Arc::new(MockFuelAdapter {
        id: "nsw_tas",
        states: &[StateCode::NSW, StateCode::TAS],
        behavior: MockBehavior::Http503,
    })];
    let (_, fail_status) = run_collection(
        &ctx,
        &fail_multi,
        None,
        &StateSelection::all(),
        Some(&status),
    )
    .await;
    assert_eq!(fail_status.overall_status, OverallStatus::Error);
    assert_eq!(fail_status.adapters["NSW"].status, AdapterHealth::Error);
    assert_eq!(fail_status.adapters["NSW"].consecutive_failures, 1);
    assert_eq!(fail_status.adapters["TAS"].status, AdapterHealth::Error);
    assert_eq!(fail_status.adapters["TAS"].consecutive_failures, 1);
}
