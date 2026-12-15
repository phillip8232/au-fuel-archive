use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::Value;
use tempfile::TempDir;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use au_fuel_archive::adapters::AdapterContext;
use au_fuel_archive::config::{AppConfig, StateSelection};
use au_fuel_archive::model::{
    AdapterHealth, AdapterStatus, CapitalCity, FuelType, LatestStateRecord, OverallStatus,
    PriceEventRecord, RawPriceRecord, RollupIndex, RunStatus, StateCode, StationRecord,
    TgpDailyRecord,
};
use au_fuel_archive::pipeline::delta::apply_delta;
use au_fuel_archive::pipeline::hf_sync::{hf_pull, hf_push};
use au_fuel_archive::pipeline::parquet_io::{
    append_price_events_partitioned, price_events_partition_path, read_all_price_events,
    read_latest_state, read_price_events, read_stations, read_tgp_daily, write_latest_state,
    write_price_events, write_stations, write_tgp_daily,
};
use au_fuel_archive::pipeline::rollups::generate_rollups;
use au_fuel_archive::pipeline::status::{read_status, write_status_atomic};
use au_fuel_archive::runner::RunnerBatch;

fn dt(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(y, m, d, hh, mm, ss).unwrap()
}

fn nd(y: i32, m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, d).unwrap()
}

#[allow(clippy::too_many_arguments)]
fn make_station(
    station_id: &str,
    state: StateCode,
    postcode: Option<&str>,
    lat: Option<f64>,
    lng: Option<f64>,
    address: &str,
    first_seen_utc: DateTime<Utc>,
    last_seen_utc: DateTime<Utc>,
) -> StationRecord {
    StationRecord {
        station_id: station_id.to_string(),
        state,
        brand_normalized: "Ampol".to_string(),
        brand_raw: "Ampol".to_string(),
        name: format!("Station {station_id}"),
        address: address.to_string(),
        suburb: Some("Test Suburb".to_string()),
        postcode: postcode.map(str::to_string),
        lat,
        lng,
        first_seen_utc,
        last_seen_utc,
    }
}

fn make_raw_price(
    station_id: &str,
    state: StateCode,
    fuel_type: FuelType,
    price_cpl: f64,
    recorded_at_utc: DateTime<Utc>,
    source_updated_at_utc: Option<DateTime<Utc>>,
) -> RawPriceRecord {
    RawPriceRecord {
        station_id: station_id.to_string(),
        state,
        fuel_type,
        price_cpl,
        recorded_at_utc,
        source_updated_at_utc,
    }
}

fn ok_status(now: DateTime<Utc>, keys: &[&str]) -> RunStatus {
    let mut adapters = BTreeMap::new();
    for &k in keys {
        adapters.insert(
            k.to_string(),
            AdapterStatus {
                state: k.to_string(),
                status: AdapterHealth::Ok,
                station_count: 1,
                price_count: 1,
                changed_events: 0,
                consecutive_failures: 0,
                last_success_utc: Some(now),
                last_error: None,
            },
        );
    }
    RunStatus {
        generated_at_utc: now,
        overall_status: OverallStatus::Ok,
        adapters,
    }
}

fn inspect_parquet_schema_and_zstd(path: &Path) -> (Vec<(String, DataType, bool)>, i64) {
    let file = File::open(path).expect("open parquet file");
    let meta_file = file.try_clone().expect("clone handle");
    let reader = SerializedFileReader::new(meta_file).expect("parse parquet metadata");
    let metadata = reader.metadata();
    let num_rows = metadata.file_metadata().num_rows();

    assert!(
        !metadata.row_groups().is_empty(),
        "expected non-empty row groups for {}",
        path.display()
    );
    for rg in metadata.row_groups() {
        for col in rg.columns() {
            assert!(
                matches!(col.compression(), Compression::ZSTD(_)),
                "column {} in {} is {:?}, expected ZSTD",
                col.column_path().string(),
                path.display(),
                col.compression()
            );
        }
    }

    let builder = ParquetRecordBatchReaderBuilder::try_new(file).expect("arrow parquet builder");
    let fields = builder
        .schema()
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
        .collect();
    (fields, num_rows)
}

#[test]
fn parquet_schemas_and_zstd_compression_match_exact_contract() {
    let dir = TempDir::new().unwrap();
    let t1 = dt(2026, 12, 15, 7, 0, 0);
    let t2 = dt(2026, 12, 15, 8, 30, 0);

    let stations_path = dir.path().join("stations.parquet");
    let mut st_null = make_station(
        "WA:abc123",
        StateCode::WA,
        None,
        None,
        None,
        "1 Test Rd Perth",
        t1,
        t2,
    );
    st_null.suburb = None;
    let stations = vec![
        make_station(
            "NSW:1001",
            StateCode::NSW,
            Some("2000"),
            Some(-33.8688),
            Some(151.2093),
            "100 George St, Sydney NSW 2000",
            t1,
            t2,
        ),
        st_null,
    ];
    write_stations(&stations_path, &stations).unwrap();
    let stations_back = read_stations(&stations_path).unwrap();
    assert_eq!(stations_back, stations);

    let (st_schema, st_rows) = inspect_parquet_schema_and_zstd(&stations_path);
    assert_eq!(st_rows, 2);
    assert_eq!(
        st_schema,
        vec![
            ("station_id".into(), DataType::Utf8, false),
            ("state".into(), DataType::Utf8, false),
            ("brand_normalized".into(), DataType::Utf8, false),
            ("brand_raw".into(), DataType::Utf8, false),
            ("name".into(), DataType::Utf8, false),
            ("address".into(), DataType::Utf8, false),
            ("suburb".into(), DataType::Utf8, true),
            ("postcode".into(), DataType::Utf8, true),
            ("lat".into(), DataType::Float64, true),
            ("lng".into(), DataType::Float64, true),
            (
                "first_seen_utc".into(),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false
            ),
            (
                "last_seen_utc".into(),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false
            ),
        ]
    );

    let events_path = price_events_partition_path(dir.path(), 2026, 12, StateCode::NSW);
    let events = vec![
        PriceEventRecord {
            station_id: "NSW:1001".to_string(),
            state: StateCode::NSW,
            fuel_type: FuelType::U91,
            price_cpl: 195.9,
            recorded_at_utc: t1,
            source_updated_at_utc: Some(t1),
        },
        PriceEventRecord {
            station_id: "NSW:1001".to_string(),
            state: StateCode::NSW,
            fuel_type: FuelType::DL,
            price_cpl: 204.5,
            recorded_at_utc: t2,
            source_updated_at_utc: None,
        },
    ];
    write_price_events(&events_path, &events).unwrap();
    assert_eq!(read_price_events(&events_path).unwrap(), events);

    let (ev_schema, ev_rows) = inspect_parquet_schema_and_zstd(&events_path);
    assert_eq!(ev_rows, 2);
    assert_eq!(
        ev_schema,
        vec![
            ("station_id".into(), DataType::Utf8, false),
            ("state".into(), DataType::Utf8, false),
            ("fuel_type".into(), DataType::Utf8, false),
            ("price_cpl".into(), DataType::Float64, false),
            (
                "recorded_at_utc".into(),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false
            ),
            (
                "source_updated_at_utc".into(),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true
            ),
        ]
    );

    let tgp_path = dir.path().join("tgp_daily.parquet");
    let tgp = vec![TgpDailyRecord {
        date: nd(2026, 12, 15),
        terminal_city: CapitalCity::Sydney,
        fuel_type: FuelType::U91,
        tgp_cpl: 189.2,
        source: "AIP".to_string(),
    }];
    write_tgp_daily(&tgp_path, &tgp).unwrap();
    assert_eq!(read_tgp_daily(&tgp_path).unwrap(), tgp);

    let (tgp_schema, tgp_rows) = inspect_parquet_schema_and_zstd(&tgp_path);
    assert_eq!(tgp_rows, 1);
    assert_eq!(
        tgp_schema,
        vec![
            ("date".into(), DataType::Date32, false),
            ("terminal_city".into(), DataType::Utf8, false),
            ("fuel_type".into(), DataType::Utf8, false),
            ("tgp_cpl".into(), DataType::Float64, false),
            ("source".into(), DataType::Utf8, false),
        ]
    );

    let latest_path = dir.path().join("latest_state.parquet");
    let latest = vec![LatestStateRecord {
        station_id: "NSW:1001".to_string(),
        state: StateCode::NSW,
        fuel_type: FuelType::U91,
        price_cpl: 195.9,
        source_updated_at_utc: None,
        last_seen_utc: t2,
    }];
    write_latest_state(&latest_path, &latest).unwrap();
    assert_eq!(read_latest_state(&latest_path).unwrap(), latest);

    let (ls_schema, ls_rows) = inspect_parquet_schema_and_zstd(&latest_path);
    assert_eq!(ls_rows, 1);
    assert_eq!(
        ls_schema,
        vec![
            ("station_id".into(), DataType::Utf8, false),
            ("state".into(), DataType::Utf8, false),
            ("fuel_type".into(), DataType::Utf8, false),
            ("price_cpl".into(), DataType::Float64, false),
            (
                "source_updated_at_utc".into(),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true
            ),
            (
                "last_seen_utc".into(),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false
            ),
        ]
    );

    // Missing files return empty Vec gracefully.
    assert!(read_stations(&dir.path().join("missing.parquet"))
        .unwrap()
        .is_empty());
    assert!(read_latest_state(&dir.path().join("missing.parquet"))
        .unwrap()
        .is_empty());
    assert!(read_tgp_daily(&dir.path().join("missing.parquet"))
        .unwrap()
        .is_empty());
    assert!(read_price_events(&dir.path().join("missing.parquet"))
        .unwrap()
        .is_empty());
}

#[test]
fn delta_diff_threshold_station_upsert_tgp_upsert_and_partition_dedup() {
    let dir = TempDir::new().unwrap();
    let t1 = dt(2026, 12, 15, 7, 0, 0);
    let t2 = dt(2026, 12, 15, 10, 0, 0);

    // Run 1: initial ingestion
    let batch1 = RunnerBatch {
        stations: vec![make_station(
            "NSW:1001",
            StateCode::NSW,
            Some("2000"),
            Some(-33.8688),
            Some(151.2093),
            "100 George St, Sydney NSW 2000",
            t1,
            t1,
        )],
        prices: vec![
            make_raw_price(
                "NSW:1001",
                StateCode::NSW,
                FuelType::U91,
                195.9,
                t1,
                Some(t1),
            ),
            make_raw_price(
                "NSW:1001",
                StateCode::NSW,
                FuelType::E10,
                193.9,
                t1,
                Some(t1),
            ),
            make_raw_price(
                "NSW:1001",
                StateCode::NSW,
                FuelType::DL,
                205.5,
                t1,
                Some(t1),
            ),
        ],
        tgp_records: vec![TgpDailyRecord {
            date: nd(2026, 12, 15),
            terminal_city: CapitalCity::Sydney,
            fuel_type: FuelType::U91,
            tgp_cpl: 185.0,
            source: "AIP".to_string(),
        }],
        warnings: Vec::new(),
    };
    let mut status1 = ok_status(t1, &["NSW", "TGP"]);
    let report1 = apply_delta(dir.path(), &batch1, &mut status1).unwrap();
    assert_eq!(report1.changed_events.len(), 3);
    assert_eq!(status1.adapters["NSW"].changed_events, 3);
    assert_eq!(status1.adapters["TGP"].changed_events, 1);

    // Run 2:
    // - U91 unchanged (0.0 diff) -> NOT emitted
    // - E10 tiny diff (0.0005 <= 0.001) -> NOT emitted
    // - DL changed (205.502, diff 0.002 > 0.001) -> emitted
    // - P95 brand-new fuel -> emitted
    // - Station metadata missing optional suburb/lat -> preserves prior suburb/lat + preserves first_seen_utc = t1
    let mut st2 = make_station(
        "NSW:1001",
        StateCode::NSW,
        Some("2000"),
        None,
        None,
        "100 George St, Sydney NSW 2000",
        t2,
        t2,
    );
    st2.suburb = None;
    let batch2 = RunnerBatch {
        stations: vec![st2],
        prices: vec![
            make_raw_price(
                "NSW:1001",
                StateCode::NSW,
                FuelType::U91,
                195.9,
                t2,
                Some(t2),
            ),
            make_raw_price(
                "NSW:1001",
                StateCode::NSW,
                FuelType::E10,
                193.9005,
                t2,
                Some(t2),
            ),
            make_raw_price(
                "NSW:1001",
                StateCode::NSW,
                FuelType::DL,
                205.502,
                t2,
                Some(t2),
            ),
            make_raw_price(
                "NSW:1001",
                StateCode::NSW,
                FuelType::P95,
                211.9,
                t2,
                Some(t2),
            ),
        ],
        tgp_records: vec![
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Sydney,
                fuel_type: FuelType::U91,
                tgp_cpl: 185.0, // unchanged
                source: "AIP".to_string(),
            },
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Sydney,
                fuel_type: FuelType::DL,
                tgp_cpl: 192.4, // new
                source: "AIP".to_string(),
            },
        ],
        warnings: Vec::new(),
    };
    let mut status2 = ok_status(t2, &["NSW", "TGP"]);
    let report2 = apply_delta(dir.path(), &batch2, &mut status2).unwrap();
    assert_eq!(report2.changed_events.len(), 2);
    assert_eq!(status2.adapters["NSW"].changed_events, 2);
    assert_eq!(status2.adapters["TGP"].changed_events, 1);

    let part_path = price_events_partition_path(dir.path(), 2026, 12, StateCode::NSW);
    assert!(part_path.exists());
    let all_events = read_all_price_events(dir.path()).unwrap();
    assert_eq!(all_events.len(), 5); // 3 from run1 + 2 from run2

    // Re-appending duplicate event with same (station_id, fuel_type, recorded_at_utc) deduplicates.
    append_price_events_partitioned(dir.path(), &report2.changed_events).unwrap();
    assert_eq!(read_all_price_events(dir.path()).unwrap().len(), 5);

    // latest_state updated last_seen_utc to t2 for all 4 fuels, and preserved 193.9005
    let latest = read_latest_state(&dir.path().join("latest_state.parquet")).unwrap();
    assert_eq!(latest.len(), 4);
    for rec in &latest {
        assert_eq!(rec.last_seen_utc, t2);
    }

    // stations.parquet preserved first_seen_utc = t1, updated last_seen_utc = t2, and kept suburb/lat
    let stations = read_stations(&dir.path().join("stations.parquet")).unwrap();
    assert_eq!(stations.len(), 1);
    assert_eq!(stations[0].first_seen_utc, t1);
    assert_eq!(stations[0].last_seen_utc, t2);
    assert_eq!(stations[0].suburb.as_deref(), Some("Test Suburb"));
    assert_eq!(stations[0].lat, Some(-33.8688));

    let tgp = read_tgp_daily(&dir.path().join("tgp_daily.parquet")).unwrap();
    assert_eq!(tgp.len(), 2);
}

#[test]
fn partial_failure_preserves_failed_and_skipped_states_in_latest_state() {
    let dir = TempDir::new().unwrap();
    let t1 = dt(2026, 12, 15, 6, 0, 0);
    let t2 = dt(2026, 12, 15, 9, 0, 0);

    let batch1 = RunnerBatch {
        stations: vec![
            make_station(
                "NSW:1",
                StateCode::NSW,
                Some("2000"),
                Some(-33.87),
                Some(151.21),
                "Sydney NSW 2000",
                t1,
                t1,
            ),
            make_station(
                "QLD:1",
                StateCode::QLD,
                Some("4000"),
                Some(-27.47),
                Some(153.02),
                "Brisbane QLD 4000",
                t1,
                t1,
            ),
            make_station(
                "WA:1",
                StateCode::WA,
                None,
                Some(-31.95),
                Some(115.86),
                "Perth WA",
                t1,
                t1,
            ),
        ],
        prices: vec![
            make_raw_price("NSW:1", StateCode::NSW, FuelType::U91, 185.0, t1, None),
            make_raw_price("QLD:1", StateCode::QLD, FuelType::U91, 190.0, t1, None),
            make_raw_price("WA:1", StateCode::WA, FuelType::U91, 175.0, t1, None),
        ],
        tgp_records: Vec::new(),
        warnings: Vec::new(),
    };
    let mut st1 = ok_status(t1, &["NSW", "QLD", "WA"]);
    apply_delta(dir.path(), &batch1, &mut st1).unwrap();

    // Run 2: NSW succeeds with new price; QLD fails (Error); WA is skipped (Skipped).
    // Even if batch2 somehow held a stray QLD price, delta MUST ignore non-Ok states.
    let batch2 = RunnerBatch {
        stations: vec![make_station(
            "NSW:1",
            StateCode::NSW,
            Some("2000"),
            Some(-33.87),
            Some(151.21),
            "Sydney NSW 2000",
            t2,
            t2,
        )],
        prices: vec![
            make_raw_price("NSW:1", StateCode::NSW, FuelType::U91, 199.9, t2, None),
            make_raw_price("QLD:1", StateCode::QLD, FuelType::U91, 999.0, t2, None),
        ],
        tgp_records: Vec::new(),
        warnings: Vec::new(),
    };

    let mut adapters2 = BTreeMap::new();
    adapters2.insert(
        "NSW".to_string(),
        AdapterStatus {
            state: "NSW".to_string(),
            status: AdapterHealth::Ok,
            station_count: 1,
            price_count: 1,
            changed_events: 0,
            consecutive_failures: 0,
            last_success_utc: Some(t2),
            last_error: None,
        },
    );
    adapters2.insert(
        "QLD".to_string(),
        AdapterStatus {
            state: "QLD".to_string(),
            status: AdapterHealth::Error,
            station_count: 0,
            price_count: 0,
            changed_events: 0,
            consecutive_failures: 1,
            last_success_utc: Some(t1),
            last_error: Some("HTTP 503".to_string()),
        },
    );
    adapters2.insert(
        "WA".to_string(),
        AdapterStatus {
            state: "WA".to_string(),
            status: AdapterHealth::Skipped,
            station_count: 0,
            price_count: 0,
            changed_events: 0,
            consecutive_failures: 0,
            last_success_utc: Some(t1),
            last_error: None,
        },
    );
    let mut st2 = RunStatus {
        generated_at_utc: t2,
        overall_status: OverallStatus::Degraded,
        adapters: adapters2,
    };

    let report2 = apply_delta(dir.path(), &batch2, &mut st2).unwrap();
    assert_eq!(report2.changed_events.len(), 1);
    assert_eq!(st2.adapters["NSW"].changed_events, 1);
    assert_eq!(st2.adapters["QLD"].changed_events, 0);
    assert_eq!(st2.adapters["WA"].changed_events, 0);

    let status_path = dir.path().join("status.json");
    write_status_atomic(&status_path, &st2).unwrap();
    let status_back = read_status(&status_path).unwrap().unwrap();
    assert_eq!(status_back, st2);

    let latest: HashMap<String, LatestStateRecord> =
        read_latest_state(&dir.path().join("latest_state.parquet"))
            .unwrap()
            .into_iter()
            .map(|r| (r.station_id.clone(), r))
            .collect();
    assert_eq!(latest.len(), 3);
    assert_eq!(latest["NSW:1"].price_cpl, 199.9);
    assert_eq!(latest["NSW:1"].last_seen_utc, t2);
    assert_eq!(latest["QLD:1"].price_cpl, 190.0);
    assert_eq!(latest["QLD:1"].last_seen_utc, t1);
    assert_eq!(latest["WA:1"].price_cpl, 175.0);
    assert_eq!(latest["WA:1"].last_seen_utc, t1);
}

#[test]
fn rollups_seven_capitals_utc_bucketing_latest_snapshot_e10_null_and_tgp_carry_forward() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    let rollups_dir = dir.path().join("rollups");

    // Prior month UTC date (23:00Z in Darwin = 08:30 next day ACST, MUST stay 2026-11-30!)
    let prev_utc = dt(2026, 11, 30, 23, 0, 0);
    // Weekend / current day (2026-12-12 Saturday) with Friday TGP (2026-12-11)
    let fri = nd(2026, 12, 11);
    let sat_utc = dt(2026, 12, 12, 5, 0, 0);

    let stations = vec![
        // Sydney (2 stations, even median) + 1 ACT station in NSW (excluded)
        make_station(
            "NSW:s1",
            StateCode::NSW,
            Some("2000"),
            Some(-33.87),
            Some(151.21),
            "1 George St, Sydney NSW 2000",
            prev_utc,
            sat_utc,
        ),
        make_station(
            "NSW:s2",
            StateCode::NSW,
            Some("2150"),
            Some(-33.81),
            Some(151.00),
            "2 Church St, Parramatta NSW 2150",
            prev_utc,
            sat_utc,
        ),
        make_station(
            "NSW:act",
            StateCode::NSW,
            Some("2601"),
            Some(-35.28),
            Some(149.13),
            "1 Northbourne Ave, Canberra ACT 2601",
            prev_utc,
            sat_utc,
        ),
        // Melbourne (3 stations, odd median) + 1 regional VIC (excluded)
        make_station(
            "VIC:m1",
            StateCode::VIC,
            Some("3000"),
            Some(-37.81),
            Some(144.96),
            "1 Bourke St, Melbourne VIC 3000",
            sat_utc,
            sat_utc,
        ),
        make_station(
            "VIC:m2",
            StateCode::VIC,
            Some("3182"),
            Some(-37.86),
            Some(144.98),
            "2 Barkly St, St Kilda VIC 3182",
            sat_utc,
            sat_utc,
        ),
        make_station(
            "VIC:m3",
            StateCode::VIC,
            Some("3121"),
            Some(-37.82),
            Some(145.00),
            "3 Swan St, Richmond VIC 3121",
            sat_utc,
            sat_utc,
        ),
        make_station(
            "VIC:reg",
            StateCode::VIC,
            Some("3550"),
            Some(-36.76),
            Some(144.28),
            "4 High St, Bendigo VIC 3550",
            sat_utc,
            sat_utc,
        ),
        // Brisbane
        make_station(
            "QLD:b1",
            StateCode::QLD,
            Some("4000"),
            Some(-27.47),
            Some(153.02),
            "1 Queen St, Brisbane QLD 4000",
            sat_utc,
            sat_utc,
        ),
        // Perth (no postcode, bbox coords) + zero-coord station (excluded)
        make_station(
            "WA:p1",
            StateCode::WA,
            None,
            Some(-31.95),
            Some(115.86),
            "1 St Georges Tce Perth",
            sat_utc,
            sat_utc,
        ),
        make_station(
            "WA:zero",
            StateCode::WA,
            None,
            Some(0.0),
            Some(0.0),
            "Nowhere WA",
            sat_utc,
            sat_utc,
        ),
        // Adelaide
        make_station(
            "SA:a1",
            StateCode::SA,
            Some("5000"),
            Some(-34.93),
            Some(138.60),
            "1 King William St, Adelaide SA 5000",
            sat_utc,
            sat_utc,
        ),
        // Hobart
        make_station(
            "TAS:h1",
            StateCode::TAS,
            Some("7000"),
            Some(-42.88),
            Some(147.33),
            "1 Elizabeth St, Hobart TAS 7000",
            sat_utc,
            sat_utc,
        ),
        // Darwin (23:00Z prev month + unchanged latest_state on sat_utc)
        make_station(
            "NT:d1",
            StateCode::NT,
            Some("0800"),
            Some(-12.46),
            Some(130.84),
            "1 Smith St, Darwin NT 0800",
            prev_utc,
            sat_utc,
        ),
    ];
    write_stations(&data_dir.join("stations.parquet"), &stations).unwrap();

    // Events:
    // - Darwin DL at 2026-11-30T23:00:00Z (189.9)
    // - Sydney U91 (180.0, 190.0 -> median 185.0) & E10 (178.0, 182.0 -> median 180.0) on 2026-12-12
    // - Melbourne U91 (180.0, 190.0, 210.0 -> median 190.0), plus regional VIC (999.0 excluded)
    // - Brisbane, Perth (zero-coord excluded), Adelaide, Hobart
    let events = vec![
        PriceEventRecord {
            station_id: "NT:d1".into(),
            state: StateCode::NT,
            fuel_type: FuelType::DL,
            price_cpl: 189.9,
            recorded_at_utc: prev_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "NSW:s1".into(),
            state: StateCode::NSW,
            fuel_type: FuelType::U91,
            price_cpl: 180.0,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "NSW:s2".into(),
            state: StateCode::NSW,
            fuel_type: FuelType::U91,
            price_cpl: 190.0,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "NSW:s1".into(),
            state: StateCode::NSW,
            fuel_type: FuelType::E10,
            price_cpl: 178.0,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "NSW:s2".into(),
            state: StateCode::NSW,
            fuel_type: FuelType::E10,
            price_cpl: 182.0,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "NSW:act".into(),
            state: StateCode::NSW,
            fuel_type: FuelType::U91,
            price_cpl: 999.9,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "VIC:m1".into(),
            state: StateCode::VIC,
            fuel_type: FuelType::U91,
            price_cpl: 180.0,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "VIC:m2".into(),
            state: StateCode::VIC,
            fuel_type: FuelType::U91,
            price_cpl: 210.0,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "VIC:m3".into(),
            state: StateCode::VIC,
            fuel_type: FuelType::U91,
            price_cpl: 190.0,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "VIC:reg".into(),
            state: StateCode::VIC,
            fuel_type: FuelType::U91,
            price_cpl: 999.9,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "QLD:b1".into(),
            state: StateCode::QLD,
            fuel_type: FuelType::U91,
            price_cpl: 195.5,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "WA:p1".into(),
            state: StateCode::WA,
            fuel_type: FuelType::U91,
            price_cpl: 179.9,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "WA:zero".into(),
            state: StateCode::WA,
            fuel_type: FuelType::U91,
            price_cpl: 999.9,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "SA:a1".into(),
            state: StateCode::SA,
            fuel_type: FuelType::U91,
            price_cpl: 188.8,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
        PriceEventRecord {
            station_id: "TAS:h1".into(),
            state: StateCode::TAS,
            fuel_type: FuelType::U91,
            price_cpl: 199.9,
            recorded_at_utc: sat_utc,
            source_updated_at_utc: None,
        },
    ];
    append_price_events_partitioned(&data_dir, &events).unwrap();

    // latest_state includes NT:d1 DL unchanged on sat_utc (NO sat_utc price_event for NT:d1!).
    let latest = vec![LatestStateRecord {
        station_id: "NT:d1".into(),
        state: StateCode::NT,
        fuel_type: FuelType::DL,
        price_cpl: 189.9,
        source_updated_at_utc: None,
        last_seen_utc: sat_utc,
    }];
    write_latest_state(&data_dir.join("latest_state.parquet"), &latest).unwrap();

    // TGP published on Friday 2026-12-11 (prior to Saturday 2026-12-12, after 2026-11-30).
    let tgp = vec![
        TgpDailyRecord {
            date: fri,
            terminal_city: CapitalCity::Sydney,
            fuel_type: FuelType::U91,
            tgp_cpl: 175.2,
            source: "AIP".to_string(),
        },
        TgpDailyRecord {
            date: fri,
            terminal_city: CapitalCity::Darwin,
            fuel_type: FuelType::DL,
            tgp_cpl: 184.4,
            source: "AIP".to_string(),
        },
    ];
    write_tgp_daily(&data_dir.join("tgp_daily.parquet"), &tgp).unwrap();

    let index: RollupIndex = generate_rollups(
        &data_dir,
        &rollups_dir,
        "custom-org/custom-fuel-repo",
        sat_utc,
    )
    .unwrap();
    assert_eq!(
        index.dataset_url,
        "https://huggingface.co/datasets/custom-org/custom-fuel-repo"
    );
    assert_eq!(
        index.fuels,
        vec![FuelType::U91, FuelType::E10, FuelType::DL]
    );
    assert_eq!(index.cities.len(), 7);

    // Check Sydney: even median (185.0), E10 null TGP/margin, U91 carries forward Friday TGP
    let sydney_val: Value =
        serde_json::from_str(&fs::read_to_string(rollups_dir.join("cities/sydney.json")).unwrap())
            .unwrap();
    let syd_days = sydney_val["days"].as_array().unwrap();
    assert_eq!(syd_days.len(), 2);
    // Ordered U91 then E10 on same date
    assert_eq!(syd_days[0]["fuel_type"], "U91");
    assert_eq!(syd_days[0]["median_cpl"], 185.0);
    assert_eq!(syd_days[0]["min_cpl"], 180.0);
    assert_eq!(syd_days[0]["max_cpl"], 190.0);
    assert_eq!(syd_days[0]["station_count"], 2);
    assert_eq!(syd_days[0]["tgp_cpl"], 175.2);
    assert_eq!(syd_days[0]["margin_median_cpl"], 9.8);

    assert_eq!(syd_days[1]["fuel_type"], "E10");
    assert_eq!(syd_days[1]["median_cpl"], 180.0);
    assert!(syd_days[1]["tgp_cpl"].is_null());
    assert!(syd_days[1]["margin_median_cpl"].is_null());

    // Check Melbourne: odd median 190.0, regional excluded
    let mel_val: Value = serde_json::from_str(
        &fs::read_to_string(rollups_dir.join("cities/melbourne.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(mel_val["days"][0]["station_count"], 3);
    assert_eq!(mel_val["days"][0]["median_cpl"], 190.0);

    // Check Darwin: 2026-11-30 (UTC date of 23:00Z!) has null TGP; 2026-12-12 (from latest_state) carries forward Friday TGP
    let dar_val: Value =
        serde_json::from_str(&fs::read_to_string(rollups_dir.join("cities/darwin.json")).unwrap())
            .unwrap();
    let dar_days = dar_val["days"].as_array().unwrap();
    assert_eq!(dar_days.len(), 2);
    assert_eq!(dar_days[0]["date"], "2026-11-30");
    assert!(dar_days[0]["tgp_cpl"].is_null());
    assert!(dar_days[0]["margin_median_cpl"].is_null());
    assert_eq!(dar_days[1]["date"], "2026-12-12");
    assert_eq!(dar_days[1]["tgp_cpl"], 184.4);
    assert_eq!(dar_days[1]["margin_median_cpl"], 5.5);

    // Check all 7 city files & daily.json exist and parse
    for city in CapitalCity::ALL {
        assert!(rollups_dir
            .join("cities")
            .join(format!("{}.json", city.slug()))
            .is_file());
    }
    let daily_val: Value =
        serde_json::from_str(&fs::read_to_string(rollups_dir.join("daily.json")).unwrap()).unwrap();
    assert!(daily_val["series"].as_array().unwrap().len() >= 9);
}

#[derive(Default)]
struct MockHfState {
    files: HashMap<String, Vec<u8>>,
    lfs_blobs: HashMap<String, Vec<u8>>,
    commits: Vec<String>,
    saw_batch_endpoint: bool,
}

#[tokio::test]
async fn hf_sync_cold_start_404_empty_upload_url_lfs_batch_and_no_token_leak() {
    let secret_token = "hf_super_secret_token_98765";
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    let rollups_dir = dir.path().join("rollups");
    let status_file = dir.path().join("status.json");

    // Seed local files to push
    let t1 = dt(2026, 12, 15, 7, 0, 0);
    let stations = vec![make_station(
        "WA:1",
        StateCode::WA,
        None,
        Some(-31.95),
        Some(115.86),
        "Perth WA",
        t1,
        t1,
    )];
    write_stations(&data_dir.join("stations.parquet"), &stations).unwrap();
    write_latest_state(
        &data_dir.join("latest_state.parquet"),
        &[LatestStateRecord {
            station_id: "WA:1".into(),
            state: StateCode::WA,
            fuel_type: FuelType::U91,
            price_cpl: 179.9,
            source_updated_at_utc: None,
            last_seen_utc: t1,
        }],
    )
    .unwrap();
    append_price_events_partitioned(
        &data_dir,
        &[PriceEventRecord {
            station_id: "WA:1".into(),
            state: StateCode::WA,
            fuel_type: FuelType::U91,
            price_cpl: 179.9,
            recorded_at_utc: t1,
            source_updated_at_utc: None,
        }],
    )
    .unwrap();
    generate_rollups(&data_dir, &rollups_dir, "org/repo", t1).unwrap();
    write_status_atomic(&status_file, &ok_status(t1, &["WA"])).unwrap();

    let server = MockServer::start().await;
    let mut cfg = AppConfig::default();
    cfg.hf.base_url = server.uri();
    cfg.hf.repo = "org/repo".to_string();
    cfg.hf.token = None;
    let http = cfg.build_http_client().unwrap();

    // 1. Missing token error when skip_if_no_token = false, and Ok(0) when true
    assert!(hf_push(
        &http,
        &cfg,
        None,
        &data_dir,
        Some(&rollups_dir),
        Some(&status_file),
        None,
        false
    )
    .await
    .is_err());
    assert_eq!(
        hf_push(
            &http,
            &cfg,
            None,
            &data_dir,
            Some(&rollups_dir),
            Some(&status_file),
            None,
            true
        )
        .await
        .unwrap(),
        0
    );

    // 2. hf-pull 404 cold start -> Ok(0)
    Mock::given(method("GET"))
        .and(path("/api/datasets/org/repo/tree/main"))
        .and(query_param("recursive", "true"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&server)
        .await;
    let pulled_404 = hf_pull(&http, &cfg, None, &dir.path().join("pull1"), None, None)
        .await
        .unwrap();
    assert_eq!(pulled_404, 0);

    // 3. hf-pull empty [] tree -> Ok(0)
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/datasets/org/repo/tree/main"))
        .and(query_param("recursive", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(Vec::<Value>::new()))
        .expect(1)
        .mount(&server)
        .await;
    let pulled_empty = hf_pull(&http, &cfg, None, &dir.path().join("pull2"), None, None)
        .await
        .unwrap();
    assert_eq!(pulled_empty, 0);

    // 4. hf-push error does NOT leak HF_TOKEN
    server.reset().await;
    cfg.hf.token = Some(secret_token.to_string());
    Mock::given(method("POST"))
        .and(path("/api/datasets/org/repo/preupload/main"))
        .respond_with(ResponseTemplate::new(401).set_body_string(format!("bad {secret_token}")))
        .mount(&server)
        .await;
    let err = hf_push(
        &http,
        &cfg,
        None,
        &data_dir,
        Some(&rollups_dir),
        Some(&status_file),
        Some("test commit"),
        false,
    )
    .await
    .unwrap_err();
    assert!(!err.to_string().contains(secret_token));

    // 5. Full hf-push + hf-pull roundtrip testing BOTH uploadUrl (parquet) & base64 (json)
    server.reset().await;
    let state = Arc::new(Mutex::new(MockHfState::default()));
    let base_uri = server.uri();

    {
        let base_uri = base_uri.clone();
        Mock::given(method("POST"))
            .and(path("/api/datasets/org/repo/preupload/main"))
            .and(header(
                "authorization",
                format!("Bearer {secret_token}").as_str(),
            ))
            .respond_with(move |req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                let mut out_files = Vec::new();
                for f in body["files"].as_array().unwrap() {
                    let fpath = f["path"].as_str().unwrap();
                    let oid = f["oid"].as_str().unwrap();
                    if fpath.ends_with(".parquet") {
                        out_files.push(serde_json::json!({
                            "path": fpath,
                            "uploadMode": "lfs",
                            "shouldIgnore": false,
                            "oid": oid,
                            "uploadUrl": format!("{base_uri}/api/datasets/org/repo/lfs/{oid}")
                        }));
                    } else {
                        out_files.push(serde_json::json!({
                            "path": fpath,
                            "uploadMode": "regular",
                            "shouldIgnore": false
                        }));
                    }
                }
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "files": out_files }))
            })
            .mount(&server)
            .await;
    }

    {
        let st = Arc::clone(&state);
        Mock::given(method("PUT"))
            .respond_with(move |req: &Request| {
                let path_str = req.url.path();
                if let Some(oid) = path_str.strip_prefix("/api/datasets/org/repo/lfs/") {
                    st.lock()
                        .unwrap()
                        .lfs_blobs
                        .insert(oid.to_string(), req.body.clone());
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({ "ok": true }))
                } else {
                    ResponseTemplate::new(404)
                }
            })
            .mount(&server)
            .await;
    }

    {
        let st = Arc::clone(&state);
        Mock::given(method("POST"))
            .and(path("/api/datasets/org/repo/commit/main"))
            .and(header(
                "authorization",
                format!("Bearer {secret_token}").as_str(),
            ))
            .respond_with(move |req: &Request| {
                let text = std::str::from_utf8(&req.body).unwrap();
                let mut guard = st.lock().unwrap();
                for line in text.lines().filter(|l| !l.trim().is_empty()) {
                    let obj: Value = serde_json::from_str(line).unwrap();
                    match obj["key"].as_str().unwrap() {
                        "header" => {
                            guard
                                .commits
                                .push(obj["value"]["summary"].as_str().unwrap().to_string());
                        }
                        "lfsFile" => {
                            let fpath = obj["value"]["path"].as_str().unwrap().to_string();
                            let oid = obj["value"]["oid"].as_str().unwrap();
                            let bytes = guard.lfs_blobs.get(oid).unwrap().clone();
                            guard.files.insert(fpath, bytes);
                        }
                        "file" => {
                            use base64::Engine;
                            let fpath = obj["value"]["path"].as_str().unwrap().to_string();
                            let b64 = obj["value"]["content"].as_str().unwrap();
                            let bytes = base64::engine::general_purpose::STANDARD
                                .decode(b64)
                                .unwrap();
                            guard.files.insert(fpath, bytes);
                        }
                        other => panic!("unexpected ndjson key {other}"),
                    }
                }
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "commitOid": "abc123" }))
            })
            .mount(&server)
            .await;
    }

    let pushed = hf_push(
        &http,
        &cfg,
        None,
        &data_dir,
        Some(&rollups_dir),
        Some(&status_file),
        Some("roundtrip commit"),
        false,
    )
    .await
    .unwrap();
    // stations, latest_state, 1 price_events partition, 9 rollup JSONs (7 cities + index + daily), status.json = 13
    assert_eq!(pushed, 13);
    assert_eq!(state.lock().unwrap().commits, vec!["roundtrip commit"]);

    // Mount tree & resolve for hf-pull
    {
        let st = Arc::clone(&state);
        Mock::given(method("GET"))
            .and(path("/api/datasets/org/repo/tree/main"))
            .and(query_param("recursive", "true"))
            .respond_with(move |_req: &Request| {
                let guard = st.lock().unwrap();
                let mut items: Vec<Value> = guard
                    .files
                    .iter()
                    .map(|(p, b)| {
                        serde_json::json!({
                            "type": "file",
                            "path": p,
                            "size": b.len(),
                        })
                    })
                    .collect();
                items.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
                ResponseTemplate::new(200).set_body_json(items)
            })
            .mount(&server)
            .await;
    }

    {
        let st = Arc::clone(&state);
        Mock::given(method("GET"))
            .respond_with(move |req: &Request| {
                let p = req.url.path();
                if let Some(rel) = p.strip_prefix("/datasets/org/repo/resolve/main/") {
                    let guard = st.lock().unwrap();
                    if let Some(bytes) = guard.files.get(rel) {
                        return ResponseTemplate::new(200).set_body_bytes(bytes.clone());
                    }
                }
                ResponseTemplate::new(404)
            })
            .mount(&server)
            .await;
    }

    let pull_data = dir.path().join("pulled_data");
    let pull_rollups = dir.path().join("pulled_rollups");
    let pull_status = dir.path().join("pulled_status.json");
    let pulled = hf_pull(
        &http,
        &cfg,
        None,
        &pull_data,
        Some(&pull_rollups),
        Some(&pull_status),
    )
    .await
    .unwrap();
    assert_eq!(pulled, 13);
    assert_eq!(
        read_stations(&pull_data.join("stations.parquet")).unwrap(),
        stations
    );
    assert!(pull_rollups.join("index.json").is_file());
    assert!(pull_status.is_file());

    // 6. Real HF Hub Git LFS batch fallback (uploadMode="lfs" WITHOUT uploadUrl)
    server.reset().await;
    let batch_state = Arc::new(Mutex::new(MockHfState::default()));
    let batch_uri = server.uri();

    Mock::given(method("POST"))
        .and(path("/api/datasets/org/repo/preupload/main"))
        .respond_with(|req: &Request| {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let out_files: Vec<Value> = body["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| {
                    let fpath = f["path"].as_str().unwrap();
                    let oid = f["oid"].as_str().unwrap();
                    serde_json::json!({
                        "path": fpath,
                        "uploadMode": "lfs",
                        "shouldIgnore": false,
                        "oid": oid
                    })
                })
                .collect();
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "files": out_files }))
        })
        .mount(&server)
        .await;

    {
        let st = Arc::clone(&batch_state);
        let uri = batch_uri.clone();
        Mock::given(method("POST"))
            .and(path("/datasets/org/repo.git/info/lfs/objects/batch"))
            .respond_with(move |req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                let oid = body["objects"][0]["oid"].as_str().unwrap();
                st.lock().unwrap().saw_batch_endpoint = true;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "transfer": "basic",
                    "objects": [{
                        "oid": oid,
                        "size": body["objects"][0]["size"],
                        "actions": {
                            "upload": {
                                "href": format!("{uri}/lfs-s3/{oid}"),
                                "header": {"x-amz-test": "1"}
                            }
                        }
                    }]
                }))
            })
            .mount(&server)
            .await;
    }

    {
        let st = Arc::clone(&batch_state);
        Mock::given(method("PUT"))
            .respond_with(move |req: &Request| {
                if let Some(oid) = req.url.path().strip_prefix("/lfs-s3/") {
                    st.lock()
                        .unwrap()
                        .lfs_blobs
                        .insert(oid.to_string(), req.body.clone());
                    ResponseTemplate::new(200)
                } else {
                    ResponseTemplate::new(404)
                }
            })
            .mount(&server)
            .await;
    }

    Mock::given(method("POST"))
        .and(path("/api/datasets/org/repo/commit/main"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
        .mount(&server)
        .await;

    let pushed_batch = hf_push(
        &http,
        &cfg,
        None,
        &data_dir,
        None,
        None,
        Some("lfs batch test"),
        false,
    )
    .await
    .unwrap();
    assert_eq!(pushed_batch, 3);
    assert!(batch_state.lock().unwrap().saw_batch_endpoint);

    // 7. Reject path traversal on hf-pull
    server.reset().await;
    Mock::given(method("GET"))
        .and(path("/api/datasets/org/repo/tree/main"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {"type": "file", "path": "../escape.parquet", "size": 10}
        ])))
        .mount(&server)
        .await;
    assert!(
        hf_pull(&http, &cfg, None, &dir.path().join("pull3"), None, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn cli_collect_rollup_smoke_status_exit_codes_against_mock_servers() {
    let bin = env!("CARGO_BIN_EXE_au-fuel-collector");
    let wa_xml = include_str!("fixtures/wa/product_1_today.xml");
    let tgp_html = include_str!("fixtures/tgp/aip_tgp.html");

    let wa_server = MockServer::start().await;
    let vic_server = MockServer::start().await;
    let tgp_server = MockServer::start().await;

    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string(wa_xml))
        .mount(&wa_server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&vic_server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string(tgp_html))
        .mount(&tgp_server)
        .await;

    let work = TempDir::new().unwrap();
    let data_dir = work.path().join("data");
    let rollups_dir = work.path().join("rollups");
    let status_file = work.path().join("status.json");

    // 1. Degraded collect (WA ok, VIC 503, TGP ok) -> MUST exit 0 and emit Parquet, rollups, status.json
    let collect_degraded = Command::new(bin)
        .args([
            "collect",
            "--states",
            "DAILY,TGP",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--rollups-dir",
            rollups_dir.to_str().unwrap(),
            "--status-file",
            status_file.to_str().unwrap(),
        ])
        .env("AU_FUEL_WA_BASE_URL", wa_server.uri())
        .env("AU_FUEL_VIC_BASE_URL", vic_server.uri())
        .env("AU_FUEL_TGP_URL", tgp_server.uri())
        .env("VIC_CONSUMER_ID", "test-vic")
        .env("HF_REPO", "test-org/test-fuel")
        .output()
        .unwrap();
    assert!(
        collect_degraded.status.success(),
        "degraded collect should exit 0, stderr: {}",
        String::from_utf8_lossy(&collect_degraded.stderr)
    );
    assert!(data_dir.join("stations.parquet").is_file());
    assert!(data_dir.join("latest_state.parquet").is_file());
    assert!(data_dir.join("tgp_daily.parquet").is_file());
    assert!(rollups_dir.join("index.json").is_file());
    assert!(status_file.is_file());

    let st: RunStatus = serde_json::from_str(&fs::read_to_string(&status_file).unwrap()).unwrap();
    assert_eq!(st.overall_status, OverallStatus::Degraded);
    assert_eq!(st.adapters["WA"].status, AdapterHealth::Ok);
    assert_eq!(st.adapters["VIC"].status, AdapterHealth::Error);
    assert_eq!(st.adapters["VIC"].consecutive_failures, 1);
    assert_eq!(st.adapters["TGP"].status, AdapterHealth::Ok);

    // 2. Rollup subcommand into new dir -> exits 0; missing data_dir -> exits non-zero
    let rollups_dir2 = work.path().join("rollups2");
    let rollup_ok = Command::new(bin)
        .args([
            "rollup",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--rollups-dir",
            rollups_dir2.to_str().unwrap(),
        ])
        .env("HF_DATASET_REPO", "alt-org/alt-repo")
        .output()
        .unwrap();
    assert!(rollup_ok.status.success());
    let idx2: Value =
        serde_json::from_str(&fs::read_to_string(rollups_dir2.join("index.json")).unwrap())
            .unwrap();
    assert_eq!(
        idx2["dataset_url"],
        "https://huggingface.co/datasets/alt-org/alt-repo"
    );

    let rollup_missing = Command::new(bin)
        .args([
            "rollup",
            "--data-dir",
            work.path().join("nonexistent").to_str().unwrap(),
            "--rollups-dir",
            rollups_dir2.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!rollup_missing.status.success());

    // 3. Smoke: WA ok + VIC 503 -> Degraded -> MUST exit non-zero! WA only -> exits 0!
    let smoke_degraded = Command::new(bin)
        .args(["smoke", "--states", "WA,VIC"])
        .env("AU_FUEL_WA_BASE_URL", wa_server.uri())
        .env("AU_FUEL_VIC_BASE_URL", vic_server.uri())
        .env("VIC_CONSUMER_ID", "test-vic")
        .output()
        .unwrap();
    assert!(!smoke_degraded.status.success());

    let smoke_ok = Command::new(bin)
        .args(["smoke", "--states", "WA,TGP"])
        .env("AU_FUEL_WA_BASE_URL", wa_server.uri())
        .env("AU_FUEL_TGP_URL", tgp_server.uri())
        .output()
        .unwrap();
    assert!(smoke_ok.status.success());

    // 4. All scheduled adapters fail -> OverallStatus::Error -> exits non-zero AND still writes status.json
    let collect_err = Command::new(bin)
        .args([
            "collect",
            "--states",
            "VIC",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--rollups-dir",
            rollups_dir.to_str().unwrap(),
            "--status-file",
            status_file.to_str().unwrap(),
        ])
        .env("AU_FUEL_VIC_BASE_URL", vic_server.uri())
        .env("VIC_CONSUMER_ID", "test-vic")
        .output()
        .unwrap();
    assert!(!collect_err.status.success());
    let st_err: RunStatus =
        serde_json::from_str(&fs::read_to_string(&status_file).unwrap()).unwrap();
    assert_eq!(st_err.overall_status, OverallStatus::Error);
    assert_eq!(st_err.adapters["VIC"].consecutive_failures, 2);

    // Unused imports guard for RunnerBatch/AdapterContext/StateSelection if needed
    let _ = std::any::type_name::<(AdapterContext, StateSelection, RunnerBatch)>();
}

#[test]
fn intra_batch_duplicate_prices_and_tgp_collapse_before_diffing() {
    let dir = TempDir::new().unwrap();
    let t1 = dt(2026, 12, 15, 6, 0, 0);
    let t2 = dt(2026, 12, 15, 9, 0, 0);
    let t3 = dt(2026, 12, 15, 12, 0, 0);

    let awst_today = dt(2026, 12, 14, 22, 0, 0); // 2026-12-15 06:00 AWST
    let awst_tomorrow = dt(2026, 12, 15, 22, 0, 0); // 2026-12-16 06:00 AWST

    // Run 1: seed initial state for NSW:dup (180.0) and TGP Sydney U91 (185.0)
    let batch1 = RunnerBatch {
        stations: vec![
            make_station(
                "NSW:dup",
                StateCode::NSW,
                Some("2000"),
                Some(-33.87),
                Some(151.21),
                "1 George St, Sydney NSW 2000",
                t1,
                t1,
            ),
            make_station(
                "NSW:multi",
                StateCode::NSW,
                Some("2000"),
                Some(-33.87),
                Some(151.21),
                "2 George St, Sydney NSW 2000",
                t1,
                t1,
            ),
        ],
        prices: vec![
            make_raw_price("NSW:dup", StateCode::NSW, FuelType::U91, 180.0, t1, None),
            make_raw_price("NSW:multi", StateCode::NSW, FuelType::U91, 180.0, t1, None),
        ],
        tgp_records: vec![TgpDailyRecord {
            date: nd(2026, 12, 15),
            terminal_city: CapitalCity::Sydney,
            fuel_type: FuelType::U91,
            tgp_cpl: 185.0,
            source: "AIP".to_string(),
        }],
        warnings: Vec::new(),
    };
    let mut st1 = ok_status(t1, &["NSW", "TGP"]);
    let rep1 = apply_delta(dir.path(), &batch1, &mut st1).unwrap();
    assert_eq!(rep1.changed_events.len(), 2);
    assert_eq!(read_all_price_events(dir.path()).unwrap().len(), 2);

    // Run 2:
    // - NSW:dup oscillates [185.0, 180.0] at identical t2 -> collapses to 180.0 -> 0 changes!
    // - NSW:multi has multi-timestamp backfill [t3: 190.0, t2: 185.0] out-of-order -> sorted chronologically (t2 then t3) -> 2 changes!
    // - WA:both has duplicate same-timestamp WA_DAY=both entries (today 173.3, tomorrow 169.9)
    //   and a second order-reversed test key (tomorrow before today) -> both pick tomorrow!
    // - TGP Sydney U91 oscillates [190.0, 185.0] -> collapses to 185.0 -> 0 TGP changes!
    let batch2 = RunnerBatch {
        stations: vec![
            make_station(
                "WA:both1",
                StateCode::WA,
                None,
                Some(-31.95),
                Some(115.86),
                "Perth WA",
                t2,
                t2,
            ),
            make_station(
                "WA:both2",
                StateCode::WA,
                None,
                Some(-31.95),
                Some(115.86),
                "Perth WA 2",
                t2,
                t2,
            ),
        ],
        prices: vec![
            make_raw_price("NSW:dup", StateCode::NSW, FuelType::U91, 185.0, t2, None),
            make_raw_price("NSW:dup", StateCode::NSW, FuelType::U91, 180.0, t2, None),
            make_raw_price("NSW:multi", StateCode::NSW, FuelType::U91, 190.0, t3, None),
            make_raw_price("NSW:multi", StateCode::NSW, FuelType::U91, 185.0, t2, None),
            make_raw_price(
                "WA:both1",
                StateCode::WA,
                FuelType::U91,
                173.3,
                t2,
                Some(awst_today),
            ),
            make_raw_price(
                "WA:both1",
                StateCode::WA,
                FuelType::U91,
                169.9,
                t2,
                Some(awst_tomorrow),
            ),
            make_raw_price(
                "WA:both2",
                StateCode::WA,
                FuelType::U91,
                169.9,
                t2,
                Some(awst_tomorrow),
            ),
            make_raw_price(
                "WA:both2",
                StateCode::WA,
                FuelType::U91,
                173.3,
                t2,
                Some(awst_today),
            ),
        ],
        tgp_records: vec![
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Sydney,
                fuel_type: FuelType::U91,
                tgp_cpl: 190.0,
                source: "AIP".to_string(),
            },
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Sydney,
                fuel_type: FuelType::U91,
                tgp_cpl: 185.0,
                source: "AIP".to_string(),
            },
        ],
        warnings: Vec::new(),
    };
    let mut st2 = ok_status(t2, &["NSW", "WA", "TGP"]);
    let rep2 = apply_delta(dir.path(), &batch2, &mut st2).unwrap();

    // NSW: 0 from NSW:dup + 2 from NSW:multi = 2
    assert_eq!(st2.adapters["NSW"].changed_events, 2);
    // WA: 1 per station = 2 (exact parity with persisted rows)
    assert_eq!(st2.adapters["WA"].changed_events, 2);
    assert_eq!(rep2.changed_events.len(), 4);
    assert_eq!(st2.adapters["TGP"].changed_events, 0);
    assert_eq!(rep2.tgp_changed_count, 0);

    let all_events = read_all_price_events(dir.path()).unwrap();
    // 2 initial + 4 new = 6 (exact parity!)
    assert_eq!(all_events.len(), 6);
    assert!(
        !all_events
            .iter()
            .any(|ev| ev.station_id == "NSW:dup" && ev.recorded_at_utc == t2),
        "oscillating duplicate should not emit spurious t2 event"
    );

    let latest: HashMap<String, LatestStateRecord> =
        read_latest_state(&dir.path().join("latest_state.parquet"))
            .unwrap()
            .into_iter()
            .map(|r| (r.station_id.clone(), r))
            .collect();
    assert_eq!(latest["NSW:dup"].price_cpl, 180.0);
    assert_eq!(latest["NSW:dup"].last_seen_utc, t2);
    assert_eq!(latest["NSW:multi"].price_cpl, 190.0);
    assert_eq!(latest["NSW:multi"].last_seen_utc, t3);
    assert_eq!(latest["WA:both1"].price_cpl, 169.9);
    assert_eq!(latest["WA:both2"].price_cpl, 169.9);

    // Run 3: repeat identical WA_DAY=both batch at t3 -> 0 changes!
    let batch3 = RunnerBatch {
        stations: Vec::new(),
        prices: vec![
            make_raw_price(
                "WA:both1",
                StateCode::WA,
                FuelType::U91,
                173.3,
                t3,
                Some(awst_today),
            ),
            make_raw_price(
                "WA:both1",
                StateCode::WA,
                FuelType::U91,
                169.9,
                t3,
                Some(awst_tomorrow),
            ),
            make_raw_price(
                "WA:both2",
                StateCode::WA,
                FuelType::U91,
                169.9,
                t3,
                Some(awst_tomorrow),
            ),
            make_raw_price(
                "WA:both2",
                StateCode::WA,
                FuelType::U91,
                173.3,
                t3,
                Some(awst_today),
            ),
        ],
        tgp_records: Vec::new(),
        warnings: Vec::new(),
    };
    let mut st3 = ok_status(t3, &["WA"]);
    let rep3 = apply_delta(dir.path(), &batch3, &mut st3).unwrap();
    assert_eq!(st3.adapters["WA"].changed_events, 0);
    assert!(rep3.changed_events.is_empty());
    assert_eq!(read_all_price_events(dir.path()).unwrap().len(), 6);
}

#[tokio::test]
async fn cli_wa_day_both_status_changed_events_matches_persisted_rows_and_repeat_is_zero() {
    let bin = env!("CARGO_BIN_EXE_au-fuel-collector");
    let wa_today = include_str!("fixtures/wa/product_1_today.xml");
    let wa_tomorrow = include_str!("fixtures/wa/product_1_tomorrow.xml");
    let empty_rss =
        r#"<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel></channel></rss>"#;

    let wa_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(query_param("Product", "1"))
        .and(query_param("Day", "today"))
        .respond_with(ResponseTemplate::new(200).set_body_string(wa_today))
        .mount(&wa_server)
        .await;
    Mock::given(method("GET"))
        .and(query_param("Product", "1"))
        .and(query_param("Day", "tomorrow"))
        .respond_with(ResponseTemplate::new(200).set_body_string(wa_tomorrow))
        .mount(&wa_server)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string(empty_rss))
        .mount(&wa_server)
        .await;

    let work = TempDir::new().unwrap();
    let data_dir = work.path().join("data");
    let rollups_dir = work.path().join("rollups");
    let status_file = work.path().join("status.json");

    let run1 = Command::new(bin)
        .args([
            "collect",
            "--states",
            "WA",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--rollups-dir",
            rollups_dir.to_str().unwrap(),
            "--status-file",
            status_file.to_str().unwrap(),
        ])
        .env("AU_FUEL_WA_BASE_URL", wa_server.uri())
        .env("WA_DAY", "both")
        .output()
        .unwrap();
    assert!(
        run1.status.success(),
        "WA_DAY=both collect failed: {}",
        String::from_utf8_lossy(&run1.stderr)
    );

    let st1: RunStatus = serde_json::from_str(&fs::read_to_string(&status_file).unwrap()).unwrap();
    let persisted1 = read_all_price_events(&data_dir).unwrap();
    assert_eq!(st1.adapters["WA"].changed_events, 2);
    assert_eq!(persisted1.len(), 2);
    assert_eq!(st1.adapters["WA"].changed_events, persisted1.len());

    // Repeat identical run -> 0 changed_events and still 2 persisted rows
    let run2 = Command::new(bin)
        .args([
            "collect",
            "--states",
            "WA",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--rollups-dir",
            rollups_dir.to_str().unwrap(),
            "--status-file",
            status_file.to_str().unwrap(),
        ])
        .env("AU_FUEL_WA_BASE_URL", wa_server.uri())
        .env("WA_DAY", "both")
        .output()
        .unwrap();
    assert!(run2.status.success());

    let st2: RunStatus = serde_json::from_str(&fs::read_to_string(&status_file).unwrap()).unwrap();
    let persisted2 = read_all_price_events(&data_dir).unwrap();
    assert_eq!(st2.adapters["WA"].changed_events, 0);
    assert_eq!(persisted2.len(), 2);
}

#[test]
fn delta_ieee754_boundary_at_0_001_ignores_exact_millicent_and_emits_0_0011() {
    let dir = TempDir::new().unwrap();
    let t1 = dt(2026, 12, 15, 7, 0, 0);
    let t2 = dt(2026, 12, 15, 8, 0, 0);

    let bases = [
        ("NSW:1", 1.0),
        ("NSW:2", 100.0),
        ("NSW:3", 180.0),
        ("NSW:4", 195.9),
        ("NSW:5", 195.9),
        ("NSW:6", 195.9),
    ];

    let batch1 = RunnerBatch {
        stations: bases
            .iter()
            .map(|(id, _)| {
                make_station(
                    id,
                    StateCode::NSW,
                    Some("2000"),
                    Some(-33.87),
                    Some(151.21),
                    "Sydney NSW 2000",
                    t1,
                    t1,
                )
            })
            .collect(),
        prices: bases
            .iter()
            .map(|(id, price)| make_raw_price(id, StateCode::NSW, FuelType::U91, *price, t1, None))
            .collect(),
        tgp_records: vec![
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Sydney,
                fuel_type: FuelType::U91,
                tgp_cpl: 195.9,
                source: "AIP".to_string(),
            },
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Melbourne,
                fuel_type: FuelType::U91,
                tgp_cpl: 195.9,
                source: "AIP".to_string(),
            },
        ],
        warnings: Vec::new(),
    };
    let mut st1 = ok_status(t1, &["NSW", "TGP"]);
    apply_delta(dir.path(), &batch1, &mut st1).unwrap();

    // Exact +0.001 at 1.0, 100.0, 180.0, 195.9 and +0.0009 at 195.9 MUST be ignored.
    // +0.0011 at 195.9 MUST be emitted.
    let batch2 = RunnerBatch {
        stations: Vec::new(),
        prices: vec![
            make_raw_price("NSW:1", StateCode::NSW, FuelType::U91, 1.001, t2, None),
            make_raw_price("NSW:2", StateCode::NSW, FuelType::U91, 100.001, t2, None),
            make_raw_price("NSW:3", StateCode::NSW, FuelType::U91, 180.001, t2, None),
            make_raw_price("NSW:4", StateCode::NSW, FuelType::U91, 195.901, t2, None),
            make_raw_price("NSW:5", StateCode::NSW, FuelType::U91, 195.9009, t2, None),
            make_raw_price("NSW:6", StateCode::NSW, FuelType::U91, 195.9011, t2, None),
        ],
        tgp_records: vec![
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Sydney,
                fuel_type: FuelType::U91,
                tgp_cpl: 195.901, // exact +0.001 -> ignored
                source: "AIP".to_string(),
            },
            TgpDailyRecord {
                date: nd(2026, 12, 15),
                terminal_city: CapitalCity::Melbourne,
                fuel_type: FuelType::U91,
                tgp_cpl: 195.9011, // +0.0011 -> emitted
                source: "AIP".to_string(),
            },
        ],
        warnings: Vec::new(),
    };
    let mut st2 = ok_status(t2, &["NSW", "TGP"]);
    let rep2 = apply_delta(dir.path(), &batch2, &mut st2).unwrap();

    let emitted_ids: Vec<&str> = rep2
        .changed_events
        .iter()
        .map(|ev| ev.station_id.as_str())
        .collect();
    assert_eq!(emitted_ids, vec!["NSW:6"]);
    assert_eq!(st2.adapters["NSW"].changed_events, 1);
    assert_eq!(rep2.tgp_changed_count, 1);
    assert_eq!(st2.adapters["TGP"].changed_events, 1);
}

#[tokio::test]
async fn hf_push_rejects_empty_or_mismatched_lfs_batch_objects() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    let t1 = dt(2026, 12, 15, 7, 0, 0);

    write_stations(
        &data_dir.join("stations.parquet"),
        &[make_station(
            "WA:1",
            StateCode::WA,
            None,
            Some(-31.95),
            Some(115.86),
            "Perth WA",
            t1,
            t1,
        )],
    )
    .unwrap();

    let server = MockServer::start().await;
    let mut cfg = AppConfig::default();
    cfg.hf.base_url = server.uri();
    cfg.hf.repo = "org/repo".to_string();
    cfg.hf.token = Some("hf_test_token".to_string());
    let http = cfg.build_http_client().unwrap();

    async fn mount_preupload_lfs(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/api/datasets/org/repo/preupload/main"))
            .respond_with(|req: &Request| {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                let out_files: Vec<Value> = body["files"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|f| {
                        serde_json::json!({
                            "path": f["path"],
                            "uploadMode": "lfs",
                            "shouldIgnore": false,
                            "oid": f["oid"]
                        })
                    })
                    .collect();
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "files": out_files }))
            })
            .mount(server)
            .await;
    }

    // Case 1: LFS batch returns HTTP 200 with objects: [] -> MUST error and NOT call commit!
    mount_preupload_lfs(&server).await;
    Mock::given(method("POST"))
        .and(path("/datasets/org/repo.git/info/lfs/objects/batch"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "transfer": "basic",
            "objects": []
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/datasets/org/repo/commit/main"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;

    let err_empty = hf_push(&http, &cfg, None, &data_dir, None, None, None, false)
        .await
        .unwrap_err();
    assert!(
        err_empty.to_string().contains("missing matching object"),
        "unexpected error: {err_empty}"
    );

    // Case 2: LFS batch returns non-matching OID -> MUST error and NOT call commit!
    server.reset().await;
    mount_preupload_lfs(&server).await;
    Mock::given(method("POST"))
        .and(path("/datasets/org/repo.git/info/lfs/objects/batch"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "transfer": "basic",
            "objects": [{
                "oid": "0000000000000000000000000000000000000000000000000000000000000000",
                "size": 123
            }]
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/datasets/org/repo/commit/main"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;

    let err_mismatch = hf_push(&http, &cfg, None, &data_dir, None, None, None, false)
        .await
        .unwrap_err();
    assert!(
        err_mismatch.to_string().contains("missing matching object"),
        "unexpected error: {err_mismatch}"
    );
}
