use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use chrono::{DateTime, Utc};
use reqwest::header::{ACCEPT, USER_AGENT};
use serde::Deserialize;
use uuid::Uuid;

use crate::adapters::{
    check_response_status, clean_postcode, map_reqwest_error, parse_retry_after, truncate_utf8,
    AdapterContext, AdapterError, AdapterOutput, FuelAdapter,
};
use crate::model::{RawPriceRecord, StateCode, StationRecord};
use crate::normalize;

#[derive(Debug, Default, Clone, Copy)]
pub struct VicAdapter;

impl VicAdapter {
    pub fn new() -> Self {
        Self
    }
}

#[derive(Debug, Deserialize)]
struct VicBrandsResponse {
    #[serde(default)]
    brands: Vec<VicBrand>,
}

#[derive(Debug, Deserialize)]
struct VicBrand {
    #[serde(default)]
    id: String,
    #[serde(default)]
    name: String,
}

#[derive(Debug, Deserialize)]
struct VicPricesResponse {
    #[serde(rename = "fuelPriceDetails", default)]
    fuel_price_details: Vec<VicFuelPriceDetail>,
}

#[derive(Debug, Deserialize)]
struct VicFuelPriceDetail {
    #[serde(rename = "fuelStation")]
    fuel_station: Option<VicFuelStation>,
    #[serde(rename = "fuelPrices", default)]
    fuel_prices: Vec<VicFuelPriceItem>,
    #[serde(rename = "updatedAt", default)]
    updated_at: Option<String>,
}

#[derive(Debug, Deserialize)]
struct VicFuelStation {
    #[serde(default)]
    id: String,
    #[serde(default)]
    name: String,
    #[serde(rename = "brandId", default)]
    brand_id: Option<String>,
    #[serde(default)]
    address: String,
    #[serde(default)]
    location: Option<VicLocation>,
}

#[derive(Debug, Deserialize)]
struct VicLocation {
    #[serde(default)]
    latitude: Option<f64>,
    #[serde(default)]
    longitude: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct VicFuelPriceItem {
    #[serde(rename = "fuelType", default)]
    fuel_type: String,
    #[serde(default)]
    price: Option<f64>,
    #[serde(rename = "isAvailable", default)]
    is_available: bool,
    #[serde(rename = "updatedAt", default)]
    updated_at: Option<String>,
}

async fn send_vic_get(
    ctx: &AdapterContext,
    adapter_id: &str,
    consumer_id: &str,
    url: &str,
) -> Result<reqwest::Response, AdapterError> {
    let timeout_secs = ctx.config.http_request_timeout.as_secs();

    for attempt in 0..2 {
        let resp = ctx
            .http
            .get(url)
            .header(USER_AGENT, &ctx.config.vic.user_agent)
            .header("x-consumer-id", consumer_id)
            .header("x-transactionid", Uuid::new_v4().to_string())
            .header(ACCEPT, "application/json")
            .send()
            .await
            .map_err(|err| map_reqwest_error(adapter_id, err, timeout_secs))?;

        if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let retry_after = parse_retry_after(resp.headers());
            let wait_secs = retry_after.unwrap_or_else(|| ctx.config.rate_limit_backoff.as_secs());
            let body = resp.text().await.unwrap_or_default();
            let snippet = truncate_utf8(&body, 256);
            let message = if snippet.is_empty() {
                "rate limited by Service Victoria API".to_string()
            } else {
                snippet
            };

            let max_wait = ctx
                .config
                .adapter_timeout
                .saturating_sub(Duration::from_secs(5));
            if attempt == 0 && wait_secs > 0 && Duration::from_secs(wait_secs) < max_wait {
                tokio::time::sleep(Duration::from_secs(wait_secs)).await;
                continue;
            }

            return Err(AdapterError::RateLimited {
                adapter: adapter_id.to_string(),
                retry_after_secs: retry_after.or(Some(wait_secs)),
                message,
            });
        }

        return Ok(resp);
    }

    unreachable!("VIC loop always returns within 2 attempts")
}

#[async_trait::async_trait]
impl FuelAdapter for VicAdapter {
    fn id(&self) -> &'static str {
        "vic"
    }

    fn states(&self) -> &'static [StateCode] {
        &[StateCode::VIC]
    }

    async fn fetch(&self, ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError> {
        let consumer_id = ctx
            .config
            .vic
            .consumer_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::MissingCredentials {
                adapter: self.id().to_string(),
                missing: "VIC_CONSUMER_ID / VIC_FUEL_CONSUMER_ID",
            })?;

        let timeout_secs = ctx.config.http_request_timeout.as_secs();
        let base = ctx.config.vic.base_url.trim_end_matches('/');
        let mut output = AdapterOutput::default();

        let brands_url = format!("{base}/fuel/reference-data/brands");
        let brands_resp = send_vic_get(ctx, self.id(), consumer_id, &brands_url).await?;
        let mut brands_map: HashMap<String, String> = HashMap::new();

        if brands_resp.status() == reqwest::StatusCode::NOT_FOUND {
            output.warnings.push(
                "vic: /fuel/reference-data/brands returned 404; continuing with fallback brand IDs"
                    .to_string(),
            );
        } else {
            let brands_ok = check_response_status(self.id(), brands_resp).await?;
            let brands_body = brands_ok
                .text()
                .await
                .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;
            let parsed_brands: VicBrandsResponse =
                serde_json::from_str(&brands_body).map_err(|err| AdapterError::Parse {
                    adapter: self.id().to_string(),
                    message: format!("failed to parse VIC brands JSON: {err}"),
                })?;

            for b in parsed_brands.brands {
                let id = b.id.trim();
                let name = b.name.trim();
                if !id.is_empty() && !name.is_empty() {
                    brands_map.insert(id.to_string(), name.to_string());
                }
            }
        }

        if ctx.config.vic.min_interval_ms > 0 {
            tokio::time::sleep(Duration::from_millis(ctx.config.vic.min_interval_ms)).await;
        }

        let prices_url = format!("{base}/fuel/prices");
        let prices_resp = send_vic_get(ctx, self.id(), consumer_id, &prices_url).await?;
        let prices_ok = check_response_status(self.id(), prices_resp).await?;
        let prices_body = prices_ok
            .text()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let payload: VicPricesResponse =
            serde_json::from_str(&prices_body).map_err(|err| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: format!("failed to parse VIC prices JSON: {err}"),
            })?;

        let mut stations_by_id: BTreeMap<String, StationRecord> = BTreeMap::new();

        for detail in payload.fuel_price_details {
            let Some(station) = detail.fuel_station else {
                output
                    .warnings
                    .push("vic: skipped fuelPriceDetails entry without fuelStation".to_string());
                continue;
            };

            let native_id = station.id.trim();
            if native_id.is_empty() {
                output
                    .warnings
                    .push("vic: skipped station with empty id".to_string());
                continue;
            }

            let station_id = normalize::format_station_id(StateCode::VIC, native_id);
            let brand_raw = station
                .brand_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|bid| {
                    brands_map
                        .get(bid)
                        .cloned()
                        .or_else(|| Some(bid.to_string()))
                })
                .unwrap_or_else(|| "Independent".to_string());
            let brand_normalized = normalize::normalize_brand(&brand_raw);

            let address = station.address.trim().to_string();
            let name = {
                let trimmed = station.name.trim();
                if trimmed.is_empty() {
                    brand_raw.clone()
                } else {
                    trimmed.to_string()
                }
            };

            let parsed_addr = normalize::parse_address(&address);
            let postcode = clean_postcode(parsed_addr.postcode.as_deref());
            let (lat, lng) = station
                .location
                .and_then(|loc| match (loc.latitude, loc.longitude) {
                    (Some(la), Some(ln)) => normalize::validate_coords(la, ln),
                    _ => None,
                })
                .map(|(la, ln)| (Some(la), Some(ln)))
                .unwrap_or((None, None));

            stations_by_id
                .entry(station_id.clone())
                .or_insert_with(|| StationRecord {
                    station_id: station_id.clone(),
                    state: StateCode::VIC,
                    brand_normalized,
                    brand_raw,
                    name,
                    address,
                    suburb: parsed_addr.suburb,
                    postcode,
                    lat,
                    lng,
                    first_seen_utc: ctx.now_utc,
                    last_seen_utc: ctx.now_utc,
                });

            let detail_updated_at = detail.updated_at.as_deref();
            for item in detail.fuel_prices {
                if !item.is_available {
                    continue;
                }
                let Some(price_cpl) = item.price else {
                    continue;
                };
                if !price_cpl.is_finite() || price_cpl <= 0.0 {
                    continue;
                }
                let Some(fuel_type) = normalize::normalize_fuel_type(&item.fuel_type) else {
                    continue;
                };

                let source_updated_at_utc = item
                    .updated_at
                    .as_deref()
                    .or(detail_updated_at)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.with_timezone(&Utc));

                output.prices.push(RawPriceRecord {
                    station_id: station_id.clone(),
                    state: StateCode::VIC,
                    fuel_type,
                    price_cpl,
                    recorded_at_utc: ctx.now_utc,
                    source_updated_at_utc,
                });
            }
        }

        output.stations = stations_by_id.into_values().collect();
        Ok(output)
    }
}
