use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{NaiveDate, TimeZone, Utc};
use wiremock::matchers::{
    basic_auth, bearer_token, body_string_contains, header, header_exists, method, path,
    query_param,
};
use wiremock::{Mock, MockServer, ResponseTemplate};

use au_fuel_archive::adapters::nsw_tas::NswTasAdapter;
use au_fuel_archive::adapters::nt::NtAdapter;
use au_fuel_archive::adapters::qld::QldAdapter;
use au_fuel_archive::adapters::sa::SaAdapter;
use au_fuel_archive::adapters::tgp::{parse_aip_tgp_html, AipTgpAdapter};
use au_fuel_archive::adapters::vic::VicAdapter;
use au_fuel_archive::adapters::wa::WaAdapter;
use au_fuel_archive::adapters::{
    build_fuel_adapters, build_tgp_adapter, AdapterContext, AdapterError, FuelAdapter, TgpAdapter,
};
use au_fuel_archive::config::{AppConfig, StateSelection};
use au_fuel_archive::model::{AdapterHealth, CapitalCity, FuelType, OverallStatus, StateCode};
use au_fuel_archive::normalize;
use au_fuel_archive::runner::run_collection;

fn ctx_with_config(cfg: AppConfig) -> AdapterContext {
    let config = Arc::new(cfg);
    let http = config.build_http_client().expect("http client");
    AdapterContext {
        http,
        config,
        now_utc: Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap(),
    }
}

async fn mount_nsw_tas_mocks(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/oauth/client_credential/accesstoken"))
        .and(query_param("grant_type", "client_credentials"))
        .and(basic_auth("nsw-key", "nsw-secret"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/nsw_tas/oauth_token.json"),
            "application/json",
        ))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/FuelPriceCheck/v2/fuel/prices"))
        .and(query_param("states", "NSW|TAS"))
        .and(bearer_token("test-nsw-bearer-token"))
        .and(header("apikey", "nsw-key"))
        .and(header_exists("transactionid"))
        .and(header_exists("requesttimestamp"))
        .and(header("content-type", "application/json; charset=utf-8"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/nsw_tas/prices.json"),
            "application/json",
        ))
        .mount(server)
        .await;
}

async fn mount_vic_mocks(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/fuel/reference-data/brands"))
        .and(header("x-consumer-id", "vic-consumer"))
        .and(header_exists("x-transactionid"))
        .and(header_exists("user-agent"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(include_str!("fixtures/vic/brands.json"), "application/json"),
        )
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/fuel/prices"))
        .and(header("x-consumer-id", "vic-consumer"))
        .and(header_exists("x-transactionid"))
        .and(header_exists("user-agent"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(include_str!("fixtures/vic/prices.json"), "application/json"),
        )
        .mount(server)
        .await;
}

async fn mount_fpp_mocks(server: &MockServer, geo_region_id: &str, token: &str, dir: &str) {
    let auth_header = format!("FPDAPI SubscriberToken={token}");
    let (brands, fuels, regions, sites, prices) = match dir {
        "qld" => (
            include_str!("fixtures/qld/brands.json"),
            include_str!("fixtures/qld/fuels.json"),
            include_str!("fixtures/qld/regions.json"),
            include_str!("fixtures/qld/sites.json"),
            include_str!("fixtures/qld/prices.json"),
        ),
        "sa" => (
            include_str!("fixtures/sa/brands.json"),
            include_str!("fixtures/sa/fuels.json"),
            include_str!("fixtures/sa/regions.json"),
            include_str!("fixtures/sa/sites.json"),
            include_str!("fixtures/sa/prices.json"),
        ),
        _ => unreachable!(),
    };

    Mock::given(method("GET"))
        .and(path("/Subscriber/GetCountryBrands"))
        .and(query_param("countryId", "21"))
        .and(header("authorization", auth_header.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_raw(brands, "application/json"))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/Subscriber/GetCountryFuelTypes"))
        .and(query_param("countryId", "21"))
        .and(header("authorization", auth_header.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_raw(fuels, "application/json"))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/Subscriber/GetCountryGeographicRegions"))
        .and(query_param("countryId", "21"))
        .and(header("authorization", auth_header.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_raw(regions, "application/json"))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/Subscriber/GetFullSiteDetails"))
        .and(query_param("countryId", "21"))
        .and(query_param("geoRegionLevel", "3"))
        .and(query_param("geoRegionId", geo_region_id))
        .and(header("authorization", auth_header.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_raw(sites, "application/json"))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/Price/GetSitesPrices"))
        .and(query_param("countryId", "21"))
        .and(query_param("geoRegionLevel", "3"))
        .and(query_param("geoRegionId", geo_region_id))
        .and(header("authorization", auth_header.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_raw(prices, "application/json"))
        .mount(server)
        .await;
}

async fn mount_wa_mocks(server: &MockServer, day: &str) {
    Mock::given(method("GET"))
        .and(path("/fuelwatch/fuelWatchRSS"))
        .and(query_param("Product", "1"))
        .and(query_param("Day", day))
        .and(header_exists("user-agent"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/wa/product_1_today.xml"),
            "application/xml",
        ))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/fuelwatch/fuelWatchRSS"))
        .and(query_param("Product", "4"))
        .and(query_param("Day", day))
        .and(header_exists("user-agent"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/wa/product_4_today.xml"),
            "application/xml",
        ))
        .mount(server)
        .await;

    for prod in ["2", "5", "6", "10", "11"] {
        Mock::given(method("GET"))
            .and(path("/fuelwatch/fuelWatchRSS"))
            .and(query_param("Product", prod))
            .and(query_param("Day", day))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(include_str!("fixtures/wa/empty.xml"), "application/xml"),
            )
            .mount(server)
            .await;
    }
}

async fn mount_nt_mocks(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/api/token"))
        .and(header("content-type", "application/x-www-form-urlencoded"))
        .and(body_string_contains("grant_type=password"))
        .and(body_string_contains("username=nt-user"))
        .and(body_string_contains("password=nt-secret"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(include_str!("fixtures/nt/token.json"), "application/json"),
        )
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/api/v1/getReferenceData"))
        .and(bearer_token("test-nt-bearer-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(include_str!("fixtures/nt/ref.json"), "application/json"),
        )
        .mount(server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v1/getFuelPrice/fuelOutletIdentifier"))
        .and(bearer_token("test-nt-bearer-token"))
        .and(body_string_contains("NT01"))
        .and(body_string_contains("NT10"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/nt/prices_chunk1.json"),
            "application/json",
        ))
        .mount(server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v1/getFuelPrice/fuelOutletIdentifier"))
        .and(bearer_token("test-nt-bearer-token"))
        .and(body_string_contains("NT11"))
        .and(body_string_contains("NT12"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            include_str!("fixtures/nt/prices_chunk2.json"),
            "application/json",
        ))
        .mount(server)
        .await;
}

async fn mount_tgp_mock(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/pricing/terminal-gate-prices"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(include_str!("fixtures/tgp/aip_tgp.html"), "text/html"),
        )
        .mount(server)
        .await;
}

#[tokio::test]
async fn nsw_tas_adapter_fixture_roundtrip() {
    let server = MockServer::start().await;
    mount_nsw_tas_mocks(&server).await;

    let mut cfg = AppConfig::default();
    cfg.nsw_tas.api_key = Some("nsw-key".into());
    cfg.nsw_tas.api_secret = Some("nsw-secret".into());
    cfg.nsw_tas.base_url = server.uri();

    let out = NswTasAdapter::new()
        .fetch(&ctx_with_config(cfg))
        .await
        .unwrap();

    assert_eq!(out.stations.len(), 6);
    // 16 valid prices (B20, EV, 0.0, orphan 99999 filtered) -> 14 valid prices
    assert_eq!(out.prices.len(), 14);
    assert!(out
        .warnings
        .iter()
        .any(|w| w.contains("unknown stationcode") && w.contains("99999")));

    // Zero coords filtered
    let newcastle = out
        .stations
        .iter()
        .find(|s| s.station_id == "NSW:1002")
        .unwrap();
    assert_eq!(newcastle.lat, None);
    assert_eq!(newcastle.lng, None);

    // ACT-in-NSW keeps StateCode::NSW + accurate suburb/postcode so capital-city classifier excludes it from Sydney
    let braddon = out
        .stations
        .iter()
        .find(|s| s.station_id == "NSW:1003")
        .unwrap();
    assert_eq!(braddon.state, StateCode::NSW);
    assert_eq!(braddon.suburb.as_deref(), Some("Braddon"));
    assert_eq!(braddon.postcode.as_deref(), Some("2612"));
    assert_eq!(
        normalize::classify_capital_city(
            braddon.state,
            braddon.postcode.as_deref(),
            braddon.lat,
            braddon.lng,
            Some(&braddon.address),
        ),
        None
    );

    // TAS stations cleanly tagged as TAS
    let hobart = out
        .stations
        .iter()
        .find(|s| s.station_id == "TAS:7001")
        .unwrap();
    assert_eq!(hobart.state, StateCode::TAS);
    assert_eq!(hobart.brand_normalized, "Coles Express");

    // Australia/Sydney local timestamps converted to UTC (AEDT +11 vs AEST +10 + 12h PM)
    let aedt_u91 = out
        .prices
        .iter()
        .find(|p| p.station_id == "NSW:1001" && p.fuel_type == FuelType::U91)
        .unwrap();
    assert_eq!(
        aedt_u91.source_updated_at_utc,
        Some(Utc.with_ymd_and_hms(2026, 12, 14, 22, 30, 0).unwrap())
    );

    let pm_e10 = out
        .prices
        .iter()
        .find(|p| p.station_id == "NSW:1001" && p.fuel_type == FuelType::E10)
        .unwrap();
    assert_eq!(
        pm_e10.source_updated_at_utc,
        Some(Utc.with_ymd_and_hms(2026, 12, 15, 2, 20, 38).unwrap())
    );

    let aest_p95 = out
        .prices
        .iter()
        .find(|p| p.station_id == "NSW:1001" && p.fuel_type == FuelType::P95)
        .unwrap();
    assert_eq!(
        aest_p95.source_updated_at_utc,
        Some(Utc.with_ymd_and_hms(2026, 6, 14, 23, 30, 0).unwrap())
    );
}

#[tokio::test]
async fn vic_adapter_fixture_roundtrip_and_rate_limit() {
    let server = MockServer::start().await;
    mount_vic_mocks(&server).await;

    let mut cfg = AppConfig::default();
    cfg.vic.consumer_id = Some("vic-consumer".into());
    cfg.vic.base_url = server.uri();
    cfg.vic.min_interval_ms = 0;

    let out = VicAdapter::new()
        .fetch(&ctx_with_config(cfg))
        .await
        .unwrap();

    assert_eq!(out.stations.len(), 3);
    // Station 1: 8 valid fuels (B20, isAvailable=false, price=null skipped); Station 2: 1 valid (0.0 skipped); Station 3: 1 valid => 10
    assert_eq!(out.prices.len(), 10);

    let mel = out
        .stations
        .iter()
        .find(|s| s.station_id == "VIC:a019r00000iRqP0AA0")
        .unwrap();
    assert_eq!(mel.suburb.as_deref(), Some("Melbourne"));
    assert_eq!(mel.postcode.as_deref(), Some("3000"));
    assert_eq!(mel.brand_normalized, "7-Eleven");

    let st_kilda = out
        .stations
        .iter()
        .find(|s| s.station_id == "VIC:a019r00000iRqP1AA0")
        .unwrap();
    assert_eq!(st_kilda.suburb.as_deref(), Some("St Kilda"));
    assert_eq!(st_kilda.postcode.as_deref(), Some("3182"));
    assert_eq!(st_kilda.brand_normalized, "EG Ampol");

    let ocean_grove = out
        .stations
        .iter()
        .find(|s| s.station_id == "VIC:a019r00000iRqP2AA0")
        .unwrap();
    assert_eq!(ocean_grove.lat, None);
    assert_eq!(ocean_grove.lng, None);
    assert_eq!(
        normalize::classify_capital_city(
            ocean_grove.state,
            ocean_grove.postcode.as_deref(),
            ocean_grove.lat,
            ocean_grove.lng,
            Some(&ocean_grove.address),
        ),
        None
    );

    assert!(out
        .prices
        .iter()
        .any(|p| p.station_id == "VIC:a019r00000iRqP0AA0"
            && p.fuel_type == FuelType::DL
            && (p.price_cpl - 198.9).abs() < 1e-6));
    assert!(out
        .prices
        .iter()
        .any(|p| p.station_id == "VIC:a019r00000iRqP0AA0"
            && p.fuel_type == FuelType::PDL
            && (p.price_cpl - 207.9).abs() < 1e-6));

    // HTTP 429 with Retry-After exceeding adapter timeout returns RateLimited immediately
    let server_429 = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/fuel/reference-data/brands"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "120")
                .set_body_string("rate limit exceeded"),
        )
        .mount(&server_429)
        .await;

    let mut cfg_429 = AppConfig::default().with_adapter_timeout(Duration::from_secs(30));
    cfg_429.vic.consumer_id = Some("vic-consumer".into());
    cfg_429.vic.base_url = server_429.uri();
    cfg_429.vic.min_interval_ms = 0;

    let err = VicAdapter::new()
        .fetch(&ctx_with_config(cfg_429))
        .await
        .unwrap_err();
    match err {
        AdapterError::RateLimited {
            adapter,
            retry_after_secs,
            ..
        } => {
            assert_eq!(adapter, "vic");
            assert_eq!(retry_after_secs, Some(120));
        }
        other => panic!("expected RateLimited, got {other:?}"),
    }
}

#[tokio::test]
async fn qld_and_sa_fppdirect_fixture_roundtrip() {
    let qld_server = MockServer::start().await;
    mount_fpp_mocks(&qld_server, "1", "qld-token", "qld").await;

    let mut qld_cfg = AppConfig::default();
    qld_cfg.qld.token = Some("qld-token".into());
    qld_cfg.qld.base_url = qld_server.uri();

    let qld_out = QldAdapter::new()
        .fetch(&ctx_with_config(qld_cfg))
        .await
        .unwrap();
    assert_eq!(qld_out.stations.len(), 2);
    // 5 valid prices (9999, 9990, Opal, 0 filtered)
    assert_eq!(qld_out.prices.len(), 5);

    let bne = qld_out
        .stations
        .iter()
        .find(|s| s.station_id == "QLD:61001")
        .unwrap();
    assert_eq!(bne.suburb.as_deref(), Some("Fortitude Valley"));
    assert_eq!(bne.postcode.as_deref(), Some("4006"));

    let tsv = qld_out
        .stations
        .iter()
        .find(|s| s.station_id == "QLD:61002")
        .unwrap();
    assert_eq!(tsv.postcode.as_deref(), Some("4810")); // "N/A" cleaned -> fallback to parse_address
    assert_eq!(tsv.lat, None);
    assert_eq!(tsv.lng, None);

    let u91 = qld_out
        .prices
        .iter()
        .find(|p| p.station_id == "QLD:61001" && p.fuel_type == FuelType::U91)
        .unwrap();
    assert!((u91.price_cpl - 185.9).abs() < 1e-6);

    assert!(qld_out.prices.iter().any(|p| p.station_id == "QLD:61001"
        && p.fuel_type == FuelType::ADBLUE
        && (p.price_cpl - 149.5).abs() < 1e-6));

    // SA using "FuelTypes" alias key and geoRegionId=4
    let sa_server = MockServer::start().await;
    mount_fpp_mocks(&sa_server, "4", "sa-token", "sa").await;

    let mut sa_cfg = AppConfig::default();
    sa_cfg.sa.token = Some("sa-token".into());
    sa_cfg.sa.base_url = sa_server.uri();

    let sa_out = SaAdapter::new()
        .fetch(&ctx_with_config(sa_cfg))
        .await
        .unwrap();
    assert_eq!(sa_out.stations.len(), 2);
    assert_eq!(sa_out.prices.len(), 3); // 9999 filtered

    let otr = sa_out
        .stations
        .iter()
        .find(|s| s.station_id == "SA:51001")
        .unwrap();
    assert_eq!(otr.brand_normalized, "On the Run");
    assert_eq!(otr.suburb.as_deref(), Some("Prospect"));
    assert_eq!(otr.postcode.as_deref(), Some("5082"));

    let sa_u91 = sa_out
        .prices
        .iter()
        .find(|p| p.station_id == "SA:51001" && p.fuel_type == FuelType::U91)
        .unwrap();
    assert!((sa_u91.price_cpl - 192.5).abs() < 1e-6);
}

#[tokio::test]
async fn wa_fuelwatch_fixture_roundtrip_and_tomorrow_graceful_warning() {
    let server = MockServer::start().await;
    mount_wa_mocks(&server, "today").await;

    // Also mount empty tomorrow feed
    for prod in ["1", "2", "4", "5", "6", "10", "11"] {
        Mock::given(method("GET"))
            .and(path("/fuelwatch/fuelWatchRSS"))
            .and(query_param("Product", prod))
            .and(query_param("Day", "tomorrow"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(include_str!("fixtures/wa/empty.xml"), "application/xml"),
            )
            .mount(&server)
            .await;
    }

    let mut cfg = AppConfig::default();
    cfg.wa.base_url = format!("{}/fuelwatch/fuelWatchRSS", server.uri());
    cfg.wa.day = "today,tomorrow".into();

    let out = WaAdapter::new().fetch(&ctx_with_config(cfg)).await.unwrap();

    // 2 valid stations (Burk Landsdale deduplicated across U91 & DL; Vibe Bunbury; Atlas 0.0 filtered)
    assert_eq!(out.stations.len(), 2);
    assert_eq!(out.prices.len(), 3);
    assert!(out
        .warnings
        .iter()
        .any(|w| w.contains("Day=tomorrow") && w.contains("0 items")));

    let expected_native = normalize::hash_wa_native_id(
        "Burk",
        "Burk Landsdale & Co",
        "274 Gnangara Rd",
        "LANDSDALE",
    );
    let expected_id = format!("WA:{expected_native}");
    let burk = out
        .stations
        .iter()
        .find(|s| s.station_id == expected_id)
        .unwrap();
    assert_eq!(burk.name, "Burk Landsdale & Co");
    assert_eq!(burk.suburb.as_deref(), Some("Landsdale"));
    assert_eq!(burk.postcode, None);

    // 2026-12-15 06:00:00 AWST (+08:00) == 2026-12-14T22:00:00Z
    let lock_ts = Utc.with_ymd_and_hms(2026, 12, 14, 22, 0, 0).unwrap();
    assert!(out
        .prices
        .iter()
        .all(|p| p.source_updated_at_utc == Some(lock_ts)));

    let bunbury = out
        .stations
        .iter()
        .find(|s| s.suburb.as_deref() == Some("Bunbury"))
        .unwrap();
    assert_eq!(bunbury.lat, None);
    assert_eq!(bunbury.lng, None);
}

#[tokio::test]
async fn nt_adapter_chunks_over_10_and_case_insensitive_deser() {
    let server = MockServer::start().await;
    mount_nt_mocks(&server).await;

    let mut cfg = AppConfig::default();
    cfg.nt.username = Some("nt-user".into());
    cfg.nt.token = Some("nt-secret".into());
    cfg.nt.base_url = server.uri();
    cfg.nt.chunk_size = 10;
    cfg.nt.chunk_delay_ms = 0;

    let out = NtAdapter::new().fetch(&ctx_with_config(cfg)).await.unwrap();

    assert_eq!(out.stations.len(), 12);
    // NT01 (3 valid: ULP, DL, ADBLUE; LAF skipped) + NT02 (0: IsAvailable=false & 0.0) + NT03..NT12 (1 each = 10) => 13
    assert_eq!(out.prices.len(), 13);

    // Direct cpl pricing (not divided by 10)
    let nt01_u91 = out
        .prices
        .iter()
        .find(|p| p.station_id == "NT:NT01" && p.fuel_type == FuelType::U91)
        .unwrap();
    assert!((nt01_u91.price_cpl - 199.9).abs() < 1e-6);
    assert_eq!(nt01_u91.source_updated_at_utc, None);

    assert!(out.prices.iter().any(|p| p.station_id == "NT:NT01"
        && p.fuel_type == FuelType::ADBLUE
        && (p.price_cpl - 159.9).abs() < 1e-6));
    assert!(out.prices.iter().any(|p| p.station_id == "NT:NT11"
        && p.fuel_type == FuelType::U91
        && (p.price_cpl - 224.9).abs() < 1e-6));

    // Verify exact 2 chunked price POST requests were received
    let requests = server.received_requests().await.unwrap();
    let price_posts = requests
        .iter()
        .filter(|r| r.url.path() == "/api/v1/getFuelPrice/fuelOutletIdentifier")
        .count();
    assert_eq!(price_posts, 2);

    // Case-insensitive defensive JSON deserialization check
    let ci_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "AccessToken": "ci-token"
        })))
        .mount(&ci_server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v1/getReferenceData"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "brands": [{ "brandIdentifier": "B1", "brandName": "United" }],
            "fuels": [{ "fuelCode": "ulp", "fuelName": "Unleaded" }],
            "outlets": [{
                "fuelOutletIdentifier": "99",
                "fuelBrandIdentifier": "B1",
                "outletName": "United Test",
                "address": "1 Stuart Hwy, Darwin NT 0800",
                "suburb": "DARWIN",
                "postcode": "0800",
                "latitude": -12.46,
                "longitude": 130.84
            }]
        })))
        .mount(&ci_server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/v1/getFuelPrice/fuelOutletIdentifier"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([
            {
                "fuelOutletIdentifier": "99",
                "availableFuel": [
                    { "fuelCode": "ulp", "price": "195.4", "isAvailable": true }
                ]
            }
        ])))
        .mount(&ci_server)
        .await;

    let mut ci_cfg = AppConfig::default();
    ci_cfg.nt.username = Some("u".into());
    ci_cfg.nt.token = Some("p".into());
    ci_cfg.nt.base_url = ci_server.uri();
    ci_cfg.nt.chunk_delay_ms = 0;

    let ci_out = NtAdapter::new()
        .fetch(&ctx_with_config(ci_cfg))
        .await
        .unwrap();
    assert_eq!(ci_out.stations.len(), 1);
    assert_eq!(ci_out.stations[0].station_id, "NT:99");
    assert_eq!(ci_out.prices.len(), 1);
    assert!((ci_out.prices[0].price_cpl - 195.4).abs() < 1e-6);
}

#[tokio::test]
async fn aip_tgp_fixture_parses_all_7_capitals_and_handles_missing_cells() {
    let server = MockServer::start().await;
    mount_tgp_mock(&server).await;

    let mut cfg = AppConfig::default();
    cfg.tgp.url = format!("{}/pricing/terminal-gate-prices", server.uri());

    let records = AipTgpAdapter::new()
        .fetch(&ctx_with_config(cfg))
        .await
        .unwrap();

    // 7 capital cities * 5 weekdays * 2 fuels (U91 + DL) = 70 records
    assert_eq!(records.len(), 70);
    assert!(records.iter().all(|r| r.source == "AIP"));

    let cities: HashSet<CapitalCity> = records.iter().map(|r| r.terminal_city).collect();
    assert_eq!(cities.len(), 7);

    let syd_ulp = records
        .iter()
        .find(|r| {
            r.terminal_city == CapitalCity::Sydney
                && r.fuel_type == FuelType::U91
                && r.date == NaiveDate::from_ymd_opt(2026, 12, 9).unwrap()
        })
        .unwrap();
    assert!((syd_ulp.tgp_cpl - 189.2).abs() < 1e-6);

    // Inline HTML with "-" / "N/A" cells skipped cleanly
    let partial_html = r#"
    <h2>Petrol (ULP, cents per litre, inclusive of GST)</h2>
    <table class="tgptable">
      <tr><th>Location</th><th>Monday, 21st December 2026</th><th>Tuesday, 22nd December 2026</th></tr>
      <tr><td>Sydney</td><td>190.5</td><td>-</td></tr>
      <tr><td>Darwin</td><td>N/A</td><td>198.0</td></tr>
    </table>
    <h2>Diesel (cents per litre, inclusive of GST)</h2>
    <table class="tgptable">
      <tr><th>Location</th><th>Monday, 21st December 2026</th><th>Tuesday, 22nd December 2026</th></tr>
      <tr><td>Sydney</td><td>224.1</td><td>224.9</td></tr>
    </table>
    "#;
    let partial_recs = parse_aip_tgp_html(partial_html).unwrap();
    assert_eq!(partial_recs.len(), 4);

    // Malformed HTML returns AdapterError::Parse
    let bad = parse_aip_tgp_html("<html><body><p>no tables here</p></body></html>").unwrap_err();
    assert!(matches!(bad, AdapterError::Parse { .. }));
}

#[tokio::test]
async fn all_9_canonical_fuels_and_station_ids_covered() {
    let nsw_srv = MockServer::start().await;
    let qld_srv = MockServer::start().await;
    mount_nsw_tas_mocks(&nsw_srv).await;
    mount_fpp_mocks(&qld_srv, "1", "qld-token", "qld").await;

    let mut cfg = AppConfig::default();
    cfg.nsw_tas.api_key = Some("nsw-key".into());
    cfg.nsw_tas.api_secret = Some("nsw-secret".into());
    cfg.nsw_tas.base_url = nsw_srv.uri();
    cfg.qld.token = Some("qld-token".into());
    cfg.qld.base_url = qld_srv.uri();

    let ctx = ctx_with_config(cfg);
    let nsw_out = NswTasAdapter::new().fetch(&ctx).await.unwrap();
    let qld_out = QldAdapter::new().fetch(&ctx).await.unwrap();

    let mut seen_fuels: HashSet<FuelType> = HashSet::new();
    for p in nsw_out.prices.iter().chain(qld_out.prices.iter()) {
        seen_fuels.insert(p.fuel_type);
        let prefix = format!("{}:", p.state.as_str());
        assert!(p.station_id.starts_with(&prefix));
        assert!(p.station_id.len() > prefix.len());
    }

    for fuel in FuelType::ALL {
        assert!(seen_fuels.contains(&fuel), "missing fuel {fuel:?}");
    }
}

#[tokio::test]
async fn missing_credentials_returns_error_without_http() {
    let ctx = ctx_with_config(AppConfig::default());

    let nsw_err = NswTasAdapter::new().fetch(&ctx).await.unwrap_err();
    assert!(matches!(nsw_err, AdapterError::MissingCredentials { .. }));

    let vic_err = VicAdapter::new().fetch(&ctx).await.unwrap_err();
    assert!(matches!(vic_err, AdapterError::MissingCredentials { .. }));

    let qld_err = QldAdapter::new().fetch(&ctx).await.unwrap_err();
    assert!(matches!(qld_err, AdapterError::MissingCredentials { .. }));

    let sa_err = SaAdapter::new().fetch(&ctx).await.unwrap_err();
    assert!(matches!(sa_err, AdapterError::MissingCredentials { .. }));

    let nt_err = NtAdapter::new().fetch(&ctx).await.unwrap_err();
    assert!(matches!(nt_err, AdapterError::MissingCredentials { .. }));
}

#[tokio::test]
async fn runner_partial_failure_with_real_adapters() {
    let nsw_srv = MockServer::start().await;
    let vic_srv = MockServer::start().await;
    let qld_srv = MockServer::start().await;
    let wa_srv = MockServer::start().await;
    let sa_srv = MockServer::start().await;
    let nt_srv = MockServer::start().await;
    let tgp_srv = MockServer::start().await;

    mount_nsw_tas_mocks(&nsw_srv).await;
    // Simulate VIC outage (HTTP 503) while all 6 other states + TGP succeed
    Mock::given(method("GET"))
        .and(path("/fuel/reference-data/brands"))
        .respond_with(ResponseTemplate::new(503).set_body_string("upstream maintenance"))
        .mount(&vic_srv)
        .await;
    mount_fpp_mocks(&qld_srv, "1", "qld-token", "qld").await;
    mount_wa_mocks(&wa_srv, "today").await;
    mount_fpp_mocks(&sa_srv, "4", "sa-token", "sa").await;
    mount_nt_mocks(&nt_srv).await;
    mount_tgp_mock(&tgp_srv).await;

    let mut cfg = AppConfig::default();
    cfg.nsw_tas.api_key = Some("nsw-key".into());
    cfg.nsw_tas.api_secret = Some("nsw-secret".into());
    cfg.nsw_tas.base_url = nsw_srv.uri();
    cfg.vic.consumer_id = Some("vic-consumer".into());
    cfg.vic.base_url = vic_srv.uri();
    cfg.vic.min_interval_ms = 0;
    cfg.qld.token = Some("qld-token".into());
    cfg.qld.base_url = qld_srv.uri();
    cfg.wa.base_url = format!("{}/fuelwatch/fuelWatchRSS", wa_srv.uri());
    cfg.wa.day = "today".into();
    cfg.sa.token = Some("sa-token".into());
    cfg.sa.base_url = sa_srv.uri();
    cfg.nt.username = Some("nt-user".into());
    cfg.nt.token = Some("nt-secret".into());
    cfg.nt.base_url = nt_srv.uri();
    cfg.nt.chunk_delay_ms = 0;
    cfg.tgp.url = format!("{}/pricing/terminal-gate-prices", tgp_srv.uri());

    let ctx = ctx_with_config(cfg);
    let fuel_adapters = build_fuel_adapters();
    let tgp_adapter = build_tgp_adapter();

    let (batch, status) = run_collection(
        &ctx,
        &fuel_adapters,
        Some(&tgp_adapter),
        &StateSelection::all().with_tgp(true),
        None,
    )
    .await;

    assert_eq!(status.overall_status, OverallStatus::Degraded);
    assert_eq!(status.adapters["VIC"].status, AdapterHealth::Error);
    assert_eq!(status.adapters["VIC"].consecutive_failures, 1);

    for healthy in ["NSW", "TAS", "QLD", "WA", "SA", "NT", "TGP"] {
        assert_eq!(
            status.adapters[healthy].status,
            AdapterHealth::Ok,
            "{healthy} should be ok"
        );
        assert_eq!(status.adapters[healthy].consecutive_failures, 0);
    }

    assert!(!batch.stations.is_empty());
    assert!(!batch.prices.is_empty());
    assert_eq!(batch.tgp_records.len(), 70);

    for st in &batch.stations {
        let prefix = format!("{}:", st.state.as_str());
        assert!(st.station_id.starts_with(&prefix));
        assert_ne!(st.state, StateCode::VIC);
    }
}
