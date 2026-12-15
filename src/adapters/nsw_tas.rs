use std::collections::{BTreeMap, HashMap};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use chrono::{DateTime, LocalResult, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Australia::Sydney;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::adapters::{
    check_response_status, clean_postcode, map_reqwest_error, AdapterContext, AdapterError,
    AdapterOutput, FuelAdapter,
};
use crate::model::{RawPriceRecord, StateCode, StationRecord};
use crate::normalize;

#[derive(Debug, Default, Clone, Copy)]
pub struct NswTasAdapter;

impl NswTasAdapter {
    pub fn new() -> Self {
        Self
    }
}

#[derive(Debug, Deserialize)]
struct NswTokenResponse {
    #[serde(default)]
    access_token: String,
}

#[derive(Debug, Deserialize)]
struct NswPricesPayload {
    #[serde(default)]
    stations: Vec<NswStation>,
    #[serde(default)]
    prices: Vec<NswPrice>,
}

#[derive(Debug, Deserialize)]
struct NswLocation {
    #[serde(default)]
    latitude: Option<f64>,
    #[serde(default)]
    longitude: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct NswStation {
    #[serde(default)]
    stationid: Option<Value>,
    #[serde(default)]
    code: Option<Value>,
    #[serde(default)]
    brand: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    address: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    location: Option<NswLocation>,
}

#[derive(Debug, Deserialize)]
struct NswPrice {
    #[serde(default)]
    stationcode: Option<Value>,
    #[serde(default)]
    fueltype: Option<String>,
    #[serde(default)]
    price: Option<f64>,
    #[serde(default)]
    lastupdated: Option<String>,
}

fn json_value_to_string(val: Option<&Value>) -> Option<String> {
    match val? {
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

fn resolve_nsw_tas_state(
    raw_state: Option<&str>,
    state_hint: Option<&str>,
    pc: Option<&str>,
) -> StateCode {
    if let Some(raw) = raw_state.map(str::trim).filter(|s| !s.is_empty()) {
        match raw.to_ascii_uppercase().as_str() {
            "TAS" => return StateCode::TAS,
            "NSW" | "ACT" => return StateCode::NSW,
            _ => {}
        }
    }

    if let Some(hint) = state_hint {
        if hint.eq_ignore_ascii_case("TAS") {
            return StateCode::TAS;
        }
        if hint.eq_ignore_ascii_case("NSW") || hint.eq_ignore_ascii_case("ACT") {
            return StateCode::NSW;
        }
    }

    if let Some(pc_val) = pc.and_then(|s| s.parse::<u16>().ok()) {
        if (7000..=7999).contains(&pc_val) {
            return StateCode::TAS;
        }
    }

    StateCode::NSW
}

fn parse_nsw_lastupdated(raw: &str) -> Option<DateTime<Utc>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }

    let naive = [
        "%d/%m/%Y %H:%M:%S",
        "%d/%m/%Y %I:%M:%S %p",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ]
    .iter()
    .find_map(|fmt| NaiveDateTime::parse_from_str(trimmed, fmt).ok())?;

    match Sydney.from_local_datetime(&naive) {
        LocalResult::Single(dt) => Some(dt.with_timezone(&Utc)),
        LocalResult::Ambiguous(early, _) => Some(early.with_timezone(&Utc)),
        LocalResult::None => None,
    }
}

#[async_trait::async_trait]
impl FuelAdapter for NswTasAdapter {
    fn id(&self) -> &'static str {
        "nsw_tas"
    }

    fn states(&self) -> &'static [StateCode] {
        &[StateCode::NSW, StateCode::TAS]
    }

    async fn fetch(&self, ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError> {
        let api_key = ctx
            .config
            .nsw_tas
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::MissingCredentials {
                adapter: self.id().to_string(),
                missing: "NSW_FUEL_API_KEY / NSW_API_KEY",
            })?;

        let api_secret = ctx
            .config
            .nsw_tas
            .api_secret
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::MissingCredentials {
                adapter: self.id().to_string(),
                missing: "NSW_FUEL_API_SECRET / NSW_API_SECRET",
            })?;

        let timeout_secs = ctx.config.http_request_timeout.as_secs();
        let base = ctx.config.nsw_tas.base_url.trim_end_matches('/');

        let token_url = url::Url::parse_with_params(
            &format!("{base}/oauth/client_credential/accesstoken"),
            &[("grant_type", "client_credentials")],
        )
        .map_err(|err| AdapterError::Parse {
            adapter: self.id().to_string(),
            message: format!("invalid NSW OAuth URL: {err}"),
        })?;

        let basic = STANDARD.encode(format!("{api_key}:{api_secret}"));
        let token_resp = ctx
            .http
            .get(token_url)
            .header(AUTHORIZATION, format!("Basic {basic}"))
            .header(ACCEPT, "application/json")
            .send()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let token_ok = check_response_status(self.id(), token_resp).await?;
        let token_body = token_ok
            .text()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let token_parsed: NswTokenResponse =
            serde_json::from_str(&token_body).map_err(|err| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: format!("failed to parse NSW OAuth token JSON: {err}"),
            })?;

        let access_token = token_parsed.access_token.trim();
        if access_token.is_empty() {
            return Err(AdapterError::Parse {
                adapter: self.id().to_string(),
                message: "NSW OAuth response returned empty access_token".to_string(),
            });
        }

        let prices_url = url::Url::parse_with_params(
            &format!("{base}/FuelPriceCheck/v2/fuel/prices"),
            &[("states", "NSW|TAS")],
        )
        .map_err(|err| AdapterError::Parse {
            adapter: self.id().to_string(),
            message: format!("invalid NSW prices URL: {err}"),
        })?;

        let tx_id = Uuid::new_v4().to_string();
        let req_ts = ctx.now_utc.format("%d/%m/%Y %I:%M:%S %p").to_string();

        let prices_resp = ctx
            .http
            .get(prices_url)
            .header(AUTHORIZATION, format!("Bearer {access_token}"))
            .header("apikey", api_key)
            .header("transactionid", tx_id)
            .header("requesttimestamp", req_ts)
            .header(CONTENT_TYPE, "application/json; charset=utf-8")
            .header(ACCEPT, "application/json")
            .send()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let prices_ok = check_response_status(self.id(), prices_resp).await?;
        let prices_body = prices_ok
            .text()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let payload: NswPricesPayload =
            serde_json::from_str(&prices_body).map_err(|err| AdapterError::Parse {
                adapter: self.id().to_string(),
                message: format!("failed to parse NSW prices JSON: {err}"),
            })?;

        let mut output = AdapterOutput::default();
        let mut stations_by_id: BTreeMap<String, StationRecord> = BTreeMap::new();
        let mut code_lookup: HashMap<String, (StateCode, String)> = HashMap::new();

        for st in payload.stations {
            let code = json_value_to_string(st.code.as_ref());
            let stationid = json_value_to_string(st.stationid.as_ref());
            let Some(native_code) = code.clone().or_else(|| stationid.clone()) else {
                output
                    .warnings
                    .push("nsw_tas: skipped station missing code/stationid".to_string());
                continue;
            };

            let address = st.address.unwrap_or_default().trim().to_string();
            let parsed = normalize::parse_address(&address);
            let postcode = clean_postcode(parsed.postcode.as_deref());
            let state = resolve_nsw_tas_state(
                st.state.as_deref(),
                parsed.state_hint.as_deref(),
                postcode.as_deref(),
            );
            let station_id = normalize::format_station_id(state, &native_code);

            let brand_raw = st
                .brand
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Independent")
                .to_string();
            let brand_normalized = normalize::normalize_brand(&brand_raw);

            let name = st
                .name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&brand_raw)
                .to_string();

            let (lat, lng) = st
                .location
                .and_then(|loc| match (loc.latitude, loc.longitude) {
                    (Some(la), Some(ln)) => normalize::validate_coords(la, ln),
                    _ => None,
                })
                .map(|(la, ln)| (Some(la), Some(ln)))
                .unwrap_or((None, None));

            if let Some(c) = code {
                code_lookup.insert(c, (state, station_id.clone()));
            }
            if let Some(sid) = stationid {
                code_lookup
                    .entry(sid)
                    .or_insert_with(|| (state, station_id.clone()));
            }

            stations_by_id
                .entry(station_id.clone())
                .or_insert_with(|| StationRecord {
                    station_id,
                    state,
                    brand_normalized,
                    brand_raw,
                    name,
                    address,
                    suburb: parsed.suburb,
                    postcode,
                    lat,
                    lng,
                    first_seen_utc: ctx.now_utc,
                    last_seen_utc: ctx.now_utc,
                });
        }

        for price in payload.prices {
            let Some(station_code) = json_value_to_string(price.stationcode.as_ref()) else {
                output
                    .warnings
                    .push("nsw_tas: skipped price missing stationcode".to_string());
                continue;
            };

            let Some((state, station_id)) = code_lookup.get(&station_code).cloned() else {
                output.warnings.push(format!(
                    "nsw_tas: price referenced unknown stationcode {station_code:?}"
                ));
                continue;
            };

            let Some(raw_fuel) = price.fueltype.as_deref() else {
                continue;
            };
            let Some(fuel_type) = normalize::normalize_fuel_type(raw_fuel) else {
                continue;
            };

            let Some(price_cpl) = price.price else {
                continue;
            };
            if !price_cpl.is_finite() || price_cpl <= 0.0 {
                continue;
            }

            let source_updated_at_utc = price.lastupdated.as_deref().and_then(|raw| {
                let parsed = parse_nsw_lastupdated(raw);
                if parsed.is_none() && !raw.trim().is_empty() {
                    output.warnings.push(format!(
                        "nsw_tas: unparseable lastupdated {raw:?} for {station_id}"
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
}
