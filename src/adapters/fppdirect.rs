use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, NaiveDateTime, Utc};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::adapters::{
    check_response_status, clean_postcode, map_reqwest_error, maybe_title_case, AdapterContext,
    AdapterError, AdapterOutput,
};
use crate::config::FppDirectConfig;
use crate::model::{FuelType, RawPriceRecord, StateCode, StationRecord};
use crate::normalize;

const FPP_SENTINEL_MIN: f64 = 9990.0;

#[derive(Debug, Deserialize)]
struct BrandsResponse {
    #[serde(rename = "Brands", alias = "brands", default)]
    brands: Vec<FppBrand>,
}

#[derive(Debug, Deserialize)]
struct FppBrand {
    #[serde(rename = "BrandId", alias = "brandId")]
    brand_id: i32,
    #[serde(rename = "Name", alias = "name", default)]
    name: String,
}

#[derive(Debug, Deserialize)]
struct FuelsResponse {
    #[serde(rename = "Fuels", alias = "fuels", default)]
    fuels: Vec<FppFuel>,
    #[serde(rename = "FuelTypes", alias = "fuelTypes", default)]
    fuel_types: Vec<FppFuel>,
}

#[derive(Debug, Deserialize)]
struct FppFuel {
    #[serde(rename = "FuelId", alias = "fuelId")]
    fuel_id: i32,
    #[serde(rename = "Name", alias = "name", default)]
    name: String,
}

#[derive(Debug, Deserialize)]
struct RegionsResponse {
    #[serde(rename = "GeographicRegions", alias = "geographicRegions", default)]
    regions: Vec<FppRegion>,
}

#[derive(Debug, Deserialize)]
struct FppRegion {
    #[serde(rename = "GeoRegionId", alias = "geoRegionId")]
    geo_region_id: i32,
    #[serde(rename = "GeoRegionLevel", alias = "geoRegionLevel")]
    geo_region_level: i32,
    #[serde(rename = "Name", alias = "name", default)]
    name: String,
}

#[derive(Debug, Deserialize)]
struct SitesResponse {
    #[serde(rename = "S", alias = "s", alias = "Sites", default)]
    sites: Vec<FppSite>,
}

#[derive(Debug, Deserialize)]
struct FppSite {
    #[serde(rename = "S", alias = "s", deserialize_with = "deserialize_id_string")]
    site_id: String,
    #[serde(rename = "A", alias = "a", default)]
    address: Option<String>,
    #[serde(rename = "N", alias = "n", default)]
    name: Option<String>,
    #[serde(rename = "B", alias = "b", default)]
    brand_id: Option<i32>,
    #[serde(
        rename = "P",
        alias = "p",
        default,
        deserialize_with = "deserialize_opt_string_or_num"
    )]
    postcode: Option<String>,
    #[serde(rename = "G1", alias = "g1", default)]
    geo_region_1: Option<i32>,
    #[serde(rename = "Lat", alias = "Lt", alias = "lat", default)]
    lat: Option<f64>,
    #[serde(rename = "Lng", alias = "Ln", alias = "lng", default)]
    lng: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct PricesResponse {
    #[serde(rename = "SitePrices", alias = "sitePrices", default)]
    site_prices: Vec<FppSitePrice>,
}

#[derive(Debug, Deserialize)]
struct FppSitePrice {
    #[serde(
        rename = "SiteId",
        alias = "siteId",
        deserialize_with = "deserialize_id_string"
    )]
    site_id: String,
    #[serde(rename = "FuelId", alias = "fuelId")]
    fuel_id: i32,
    #[serde(rename = "TransactionDateUtc", alias = "transactionDateUtc", default)]
    transaction_date_utc: Option<String>,
    #[serde(rename = "Price", alias = "price", default)]
    price: Option<f64>,
}

fn deserialize_id_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    match val {
        Value::String(s) => Ok(s.trim().to_string()),
        Value::Number(n) => Ok(n.to_string()),
        other => Err(serde::de::Error::custom(format!(
            "expected string or number ID, got {other}"
        ))),
    }
}

fn deserialize_opt_string_or_num<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            let trimmed = s.trim().to_string();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            }
        }
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(_) => None,
    })
}

fn fallback_fuel_by_id(fuel_id: i32) -> Option<FuelType> {
    match fuel_id {
        2 => Some(FuelType::U91),
        3 => Some(FuelType::DL),
        4 => Some(FuelType::LPG),
        5 => Some(FuelType::P95),
        8 => Some(FuelType::P98),
        12 => Some(FuelType::E10),
        14 => Some(FuelType::PDL),
        19 => Some(FuelType::E85),
        _ => None,
    }
}

fn parse_fpp_utc_timestamp(raw: &str) -> Option<DateTime<Utc>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Some(ndt.and_utc());
        }
    }
    None
}

async fn get_fpp_json<T: for<'de> Deserialize<'de>>(
    ctx: &AdapterContext,
    adapter_id: &str,
    url: url::Url,
    token: &str,
) -> Result<T, AdapterError> {
    let timeout_secs = ctx.config.http_request_timeout.as_secs();
    let resp = ctx
        .http
        .get(url)
        .header(AUTHORIZATION, format!("FPDAPI SubscriberToken={token}"))
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "application/json")
        .send()
        .await
        .map_err(|err| map_reqwest_error(adapter_id, err, timeout_secs))?;

    let ok_resp = check_response_status(adapter_id, resp).await?;
    let body = ok_resp
        .text()
        .await
        .map_err(|err| map_reqwest_error(adapter_id, err, timeout_secs))?;

    serde_json::from_str(&body).map_err(|err| AdapterError::Parse {
        adapter: adapter_id.to_string(),
        message: format!("failed to parse FPPDirect JSON: {err}"),
    })
}

fn build_url(
    adapter_id: &str,
    base: &str,
    path: &str,
    params: &[(&str, &str)],
) -> Result<url::Url, AdapterError> {
    let full = format!("{}{}", base.trim_end_matches('/'), path);
    url::Url::parse_with_params(&full, params).map_err(|err| AdapterError::Parse {
        adapter: adapter_id.to_string(),
        message: format!("invalid FPPDirect URL {full:?}: {err}"),
    })
}

pub async fn fetch_fppdirect(
    ctx: &AdapterContext,
    adapter_id: &str,
    state: StateCode,
    cfg: &FppDirectConfig,
) -> Result<AdapterOutput, AdapterError> {
    let token = cfg
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AdapterError::MissingCredentials {
            adapter: adapter_id.to_string(),
            missing: match state {
                StateCode::QLD => "QLD_FUEL_TOKEN / QLD_SUBSCRIBER_TOKEN",
                StateCode::SA => "SA_FUEL_TOKEN / SA_SUBSCRIBER_TOKEN",
                _ => "FPPDIRECT_SUBSCRIBER_TOKEN",
            },
        })?;

    let geo_region_id_str = cfg.geo_region_id.to_string();
    let country_params = [("countryId", "21")];
    let region_params = [
        ("countryId", "21"),
        ("geoRegionLevel", "3"),
        ("geoRegionId", geo_region_id_str.as_str()),
    ];

    let brands_url = build_url(
        adapter_id,
        &cfg.base_url,
        "/Subscriber/GetCountryBrands",
        &country_params,
    )?;
    let fuels_url = build_url(
        adapter_id,
        &cfg.base_url,
        "/Subscriber/GetCountryFuelTypes",
        &country_params,
    )?;
    let regions_url = build_url(
        adapter_id,
        &cfg.base_url,
        "/Subscriber/GetCountryGeographicRegions",
        &country_params,
    )?;
    let sites_url = build_url(
        adapter_id,
        &cfg.base_url,
        "/Subscriber/GetFullSiteDetails",
        &region_params,
    )?;
    let prices_url = build_url(
        adapter_id,
        &cfg.base_url,
        "/Price/GetSitesPrices",
        &region_params,
    )?;

    let (brands_resp, fuels_resp, regions_resp, sites_resp, prices_resp) = tokio::try_join!(
        get_fpp_json::<BrandsResponse>(ctx, adapter_id, brands_url, token),
        get_fpp_json::<FuelsResponse>(ctx, adapter_id, fuels_url, token),
        get_fpp_json::<RegionsResponse>(ctx, adapter_id, regions_url, token),
        get_fpp_json::<SitesResponse>(ctx, adapter_id, sites_url, token),
        get_fpp_json::<PricesResponse>(ctx, adapter_id, prices_url, token),
    )?;

    let brands_map: HashMap<i32, String> = brands_resp
        .brands
        .into_iter()
        .map(|b| (b.brand_id, b.name.trim().to_string()))
        .collect();

    let raw_fuels = if !fuels_resp.fuels.is_empty() {
        fuels_resp.fuels
    } else {
        fuels_resp.fuel_types
    };
    let fuels_map: HashMap<i32, String> = raw_fuels
        .into_iter()
        .map(|f| (f.fuel_id, f.name.trim().to_string()))
        .collect();

    let suburbs_map: HashMap<i32, String> = regions_resp
        .regions
        .into_iter()
        .filter(|r| r.geo_region_level == 1)
        .filter_map(|r| {
            let formatted = maybe_title_case(&r.name);
            if formatted.is_empty() {
                None
            } else {
                Some((r.geo_region_id, formatted))
            }
        })
        .collect();

    let mut output = AdapterOutput::default();
    let mut stations_by_id: BTreeMap<String, StationRecord> = BTreeMap::new();
    let mut site_to_station_id: HashMap<String, String> = HashMap::new();

    for site in sites_resp.sites {
        let native_id = site.site_id.trim();
        if native_id.is_empty() {
            output
                .warnings
                .push(format!("{adapter_id}: skipped site with empty S id"));
            continue;
        }

        let station_id = normalize::format_station_id(state, native_id);
        site_to_station_id.insert(native_id.to_string(), station_id.clone());

        let brand_raw = site
            .brand_id
            .and_then(|id| brands_map.get(&id))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .unwrap_or("Independent")
            .to_string();
        let brand_normalized = normalize::normalize_brand(&brand_raw);

        let address = site.address.unwrap_or_default().trim().to_string();
        let name = site
            .name
            .map(|n| n.trim().to_string())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| brand_raw.clone());

        let parsed_addr = normalize::parse_address(&address);
        let postcode = clean_postcode(site.postcode.as_deref()).or(parsed_addr.postcode);
        let suburb = site
            .geo_region_1
            .and_then(|g1| suburbs_map.get(&g1).cloned())
            .or(parsed_addr.suburb);

        let (lat, lng) = match (site.lat, site.lng) {
            (Some(la), Some(ln)) => match normalize::validate_coords(la, ln) {
                Some((v_lat, v_lng)) => (Some(v_lat), Some(v_lng)),
                None => (None, None),
            },
            _ => (None, None),
        };

        stations_by_id
            .entry(station_id.clone())
            .or_insert_with(|| StationRecord {
                station_id,
                state,
                brand_normalized,
                brand_raw,
                name,
                address,
                suburb,
                postcode,
                lat,
                lng,
                first_seen_utc: ctx.now_utc,
                last_seen_utc: ctx.now_utc,
            });
    }

    for sp in prices_resp.site_prices {
        let Some(station_id) = site_to_station_id.get(sp.site_id.trim()).cloned() else {
            output.warnings.push(format!(
                "{adapter_id}: price referenced unknown site_id {:?}",
                sp.site_id
            ));
            continue;
        };

        let Some(raw_price) = sp.price else {
            continue;
        };
        if !raw_price.is_finite() || raw_price <= 0.0 || raw_price >= FPP_SENTINEL_MIN {
            continue;
        }

        let fuel_type = match fuels_map.get(&sp.fuel_id) {
            Some(name) => normalize::normalize_fuel_type(name),
            None => fallback_fuel_by_id(sp.fuel_id),
        };
        let Some(fuel_type) = fuel_type else {
            continue;
        };

        let price_cpl = ((raw_price / 10.0) * 100.0).round() / 100.0;
        let source_updated_at_utc = sp.transaction_date_utc.as_deref().and_then(|raw| {
            let parsed = parse_fpp_utc_timestamp(raw);
            if parsed.is_none() && !raw.trim().is_empty() {
                output.warnings.push(format!(
                    "{adapter_id}: unparseable TransactionDateUtc {raw:?} for {station_id}"
                ));
            }
            parsed
        });

        output.prices.push(RawPriceRecord {
            station_id,
            state,
            fuel_type,
            price_cpl,
            recorded_at_utc: ctx.now_utc,
            source_updated_at_utc,
        });
    }

    output.stations = stations_by_id.into_values().collect();
    Ok(output)
}
