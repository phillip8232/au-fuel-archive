use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use chrono::{DateTime, Utc};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde_json::{Map, Value};

use crate::adapters::{
    check_response_status, clean_postcode, map_reqwest_error, maybe_title_case, AdapterContext,
    AdapterError, AdapterOutput, FuelAdapter,
};
use crate::model::{FuelType, RawPriceRecord, StateCode, StationRecord};
use crate::normalize;

const NT_SENTINEL_MIN: f64 = 9990.0;

#[derive(Debug, Default, Clone, Copy)]
pub struct NtAdapter;

impl NtAdapter {
    pub fn new() -> Self {
        Self
    }
}

fn get_ci<'a>(obj: &'a Map<String, Value>, candidates: &[&str]) -> Option<&'a Value> {
    for &candidate in candidates {
        if let Some((_, val)) = obj
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(candidate))
        {
            return Some(val);
        }
    }
    None
}

fn val_as_string(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn val_as_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn val_as_bool(val: &Value) -> Option<bool> {
    match val {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        Value::Number(n) => n.as_i64().map(|v| v != 0),
        _ => None,
    }
}

#[async_trait::async_trait]
impl FuelAdapter for NtAdapter {
    fn id(&self) -> &'static str {
        "nt"
    }

    fn states(&self) -> &'static [StateCode] {
        &[StateCode::NT]
    }

    async fn fetch(&self, ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError> {
        let username = ctx
            .config
            .nt
            .username
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::MissingCredentials {
                adapter: self.id().to_string(),
                missing: "NT_USERNAME",
            })?;

        let password = ctx
            .config
            .nt
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::MissingCredentials {
                adapter: self.id().to_string(),
                missing: "NT_TOKEN / NT_PASSWORD",
            })?;

        let timeout_secs = ctx.config.http_request_timeout.as_secs();
        let base = ctx.config.nt.base_url.trim_end_matches('/');

        let form_body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "password")
            .append_pair("username", username)
            .append_pair("password", password)
            .finish();

        let token_resp = ctx
            .http
            .post(format!("{base}/api/token"))
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(ACCEPT, "application/json")
            .body(form_body)
            .send()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let token_ok = check_response_status(self.id(), token_resp).await?;
        let token_body = token_ok
            .text()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let token_val: Value =
            serde_json::from_str(&token_body).map_err(|err| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: format!("failed to parse NT token JSON: {err}"),
            })?;

        let access_token = token_val
            .as_object()
            .and_then(|obj| get_ci(obj, &["access_token", "AccessToken"]))
            .and_then(val_as_string)
            .ok_or_else(|| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: "NT token response missing access_token".to_string(),
            })?;

        let ref_resp = ctx
            .http
            .get(format!("{base}/api/v1/getReferenceData"))
            .header(AUTHORIZATION, format!("Bearer {access_token}"))
            .header(ACCEPT, "application/json")
            .send()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let ref_ok = check_response_status(self.id(), ref_resp).await?;
        let ref_body = ref_ok
            .text()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let ref_val: Value =
            serde_json::from_str(&ref_body).map_err(|err| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: format!("failed to parse NT reference data JSON: {err}"),
            })?;

        let ref_obj = ref_val.as_object().ok_or_else(|| AdapterError::Parse {
            adapter: self.id().to_string(),
            message: "NT reference data root is not a JSON object".to_string(),
        })?;

        let mut brands_map: HashMap<String, String> = HashMap::new();
        if let Some(brands_arr) = get_ci(ref_obj, &["Brands"]).and_then(Value::as_array) {
            for item in brands_arr {
                if let Some(obj) = item.as_object() {
                    if let (Some(id), Some(name)) = (
                        get_ci(obj, &["BrandIdentifier", "BrandId", "Id"]).and_then(val_as_string),
                        get_ci(obj, &["BrandName", "Name"]).and_then(val_as_string),
                    ) {
                        brands_map.insert(id, name);
                    }
                }
            }
        }

        let mut fuels_map: HashMap<String, FuelType> = HashMap::new();
        if let Some(fuels_arr) = get_ci(ref_obj, &["Fuels", "FuelTypes"]).and_then(Value::as_array)
        {
            for item in fuels_arr {
                if let Some(obj) = item.as_object() {
                    if let Some(code) =
                        get_ci(obj, &["FuelCode", "Code", "FuelType", "Id"]).and_then(val_as_string)
                    {
                        let name = get_ci(obj, &["FuelName", "Description", "Name"])
                            .and_then(val_as_string);
                        let mapped = normalize::normalize_fuel_type(&code)
                            .or_else(|| name.as_deref().and_then(normalize::normalize_fuel_type));
                        if let Some(ft) = mapped {
                            fuels_map.insert(code.to_ascii_uppercase(), ft);
                        }
                    }
                }
            }
        }

        let mut output = AdapterOutput::default();
        let mut stations_by_id: BTreeMap<String, StationRecord> = BTreeMap::new();
        let mut ordered_outlet_ids: Vec<String> = Vec::new();
        let mut outlet_to_station_id: HashMap<String, String> = HashMap::new();

        let outlets_arr = get_ci(ref_obj, &["Outlets", "FuelOutlets"])
            .and_then(Value::as_array)
            .ok_or_else(|| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: "NT reference data missing Outlets array".to_string(),
            })?;

        for item in outlets_arr {
            let Some(obj) = item.as_object() else {
                continue;
            };
            let Some(outlet_id) = get_ci(obj, &["FuelOutletIdentifier", "OutletIdentifier", "Id"])
                .and_then(val_as_string)
            else {
                output
                    .warnings
                    .push("nt: skipped outlet missing FuelOutletIdentifier".to_string());
                continue;
            };

            let station_id = normalize::format_station_id(StateCode::NT, &outlet_id);
            if !outlet_to_station_id.contains_key(&outlet_id) {
                ordered_outlet_ids.push(outlet_id.clone());
                outlet_to_station_id.insert(outlet_id.clone(), station_id.clone());
            }

            let brand_raw = get_ci(obj, &["FuelBrandIdentifier", "BrandIdentifier", "BrandId"])
                .and_then(val_as_string)
                .and_then(|bid| brands_map.get(&bid).cloned())
                .or_else(|| get_ci(obj, &["BrandName", "Brand"]).and_then(val_as_string))
                .unwrap_or_else(|| "Independent".to_string());
            let brand_normalized = normalize::normalize_brand(&brand_raw);

            let name = get_ci(obj, &["OutletName", "Name"])
                .and_then(val_as_string)
                .unwrap_or_else(|| brand_raw.clone());
            let address = get_ci(obj, &["Address"])
                .and_then(val_as_string)
                .unwrap_or_default();

            let parsed_addr = normalize::parse_address(&address);
            let postcode = clean_postcode(
                get_ci(obj, &["Postcode", "PostCode"])
                    .and_then(val_as_string)
                    .as_deref(),
            )
            .or(parsed_addr.postcode);
            let suburb = get_ci(obj, &["Suburb"])
                .and_then(val_as_string)
                .map(|s| maybe_title_case(&s))
                .filter(|s| !s.is_empty())
                .or(parsed_addr.suburb);

            let (lat, lng) = match (
                get_ci(obj, &["Latitude", "Lat"]).and_then(val_as_f64),
                get_ci(obj, &["Longitude", "Lng", "Lon"]).and_then(val_as_f64),
            ) {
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
                    state: StateCode::NT,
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

        let chunk_size = ctx.config.nt.chunk_size.clamp(1, 10);
        let prices_url = format!("{base}/api/v1/getFuelPrice/fuelOutletIdentifier");

        for (idx, chunk) in ordered_outlet_ids.chunks(chunk_size).enumerate() {
            if idx > 0 && ctx.config.nt.chunk_delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(ctx.config.nt.chunk_delay_ms)).await;
            }

            let resp = ctx
                .http
                .post(&prices_url)
                .header(AUTHORIZATION, format!("Bearer {access_token}"))
                .header(ACCEPT, "application/json")
                .json(&serde_json::json!({ "FuelOutletIdentifier": chunk }))
                .send()
                .await
                .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

            let ok_resp = check_response_status(self.id(), resp).await?;
            let body = ok_resp
                .text()
                .await
                .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

            let val: Value = serde_json::from_str(&body).map_err(|err| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: format!("failed to parse NT fuel price JSON: {err}"),
            })?;

            let outlets_prices = val.as_array().ok_or_else(|| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: "NT fuel price response is not a JSON array".to_string(),
            })?;

            for entry in outlets_prices {
                let Some(entry_obj) = entry.as_object() else {
                    continue;
                };
                let Some(outlet_id) = get_ci(
                    entry_obj,
                    &["FuelOutletIdentifier", "OutletIdentifier", "Id"],
                )
                .and_then(val_as_string) else {
                    continue;
                };

                let Some(station_id) = outlet_to_station_id.get(&outlet_id).cloned() else {
                    output.warnings.push(format!(
                        "nt: price response referenced unknown outlet {outlet_id:?}"
                    ));
                    continue;
                };

                let Some(fuels) = get_ci(entry_obj, &["AvailableFuel", "AvailableFuels", "Fuels"])
                    .and_then(Value::as_array)
                else {
                    continue;
                };

                for fuel_val in fuels {
                    let Some(fuel_obj) = fuel_val.as_object() else {
                        continue;
                    };

                    if get_ci(fuel_obj, &["IsAvailable", "Available"]).and_then(val_as_bool)
                        == Some(false)
                    {
                        continue;
                    }

                    let Some(price_cpl) =
                        get_ci(fuel_obj, &["Price", "PriceCpl"]).and_then(val_as_f64)
                    else {
                        continue;
                    };
                    if !price_cpl.is_finite() || price_cpl <= 0.0 || price_cpl >= NT_SENTINEL_MIN {
                        continue;
                    }

                    let Some(fuel_code) =
                        get_ci(fuel_obj, &["FuelCode", "Code", "FuelType"]).and_then(val_as_string)
                    else {
                        continue;
                    };

                    let fuel_type = fuels_map
                        .get(&fuel_code.to_ascii_uppercase())
                        .copied()
                        .or_else(|| normalize::normalize_fuel_type(&fuel_code));
                    let Some(fuel_type) = fuel_type else {
                        continue;
                    };

                    let source_updated_at_utc = get_ci(
                        fuel_obj,
                        &["LastUpdated", "UpdatedAt", "TransactionDateUtc"],
                    )
                    .and_then(val_as_string)
                    .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
                    .map(|dt| dt.with_timezone(&Utc));

                    output.prices.push(RawPriceRecord {
                        station_id: station_id.clone(),
                        state: StateCode::NT,
                        fuel_type,
                        price_cpl,
                        recorded_at_utc: ctx.now_utc,
                        source_updated_at_utc,
                    });
                }
            }
        }

        output.stations = stations_by_id.into_values().collect();
        Ok(output)
    }
}
