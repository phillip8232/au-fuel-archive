use std::collections::BTreeMap;

use chrono::{DateTime, LocalResult, NaiveDate, TimeZone, Utc};
use chrono_tz::Australia::Perth;
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::header::{ACCEPT, USER_AGENT};

use crate::adapters::{
    check_response_status, map_reqwest_error, AdapterContext, AdapterError, AdapterOutput,
    FuelAdapter,
};
use crate::model::{FuelType, RawPriceRecord, StateCode, StationRecord};
use crate::normalize;

const WA_PRODUCTS: [(u8, FuelType); 7] = [
    (1, FuelType::U91),
    (2, FuelType::P95),
    (4, FuelType::DL),
    (5, FuelType::LPG),
    (6, FuelType::P98),
    (10, FuelType::E85),
    (11, FuelType::PDL),
];

#[derive(Debug, Default, Clone, Copy)]
pub struct WaAdapter;

impl WaAdapter {
    pub fn new() -> Self {
        Self
    }
}

#[derive(Debug, Default)]
struct WaRssItem {
    brand: String,
    trading_name: String,
    location: String,
    address: String,
    latitude: String,
    longitude: String,
    date: String,
    price: String,
}

fn parse_wa_days(raw: &str) -> Result<Vec<String>, AdapterError> {
    let mut days = Vec::new();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(vec!["today".to_string()]);
    }

    for token in trimmed.split(',') {
        let lower = token.trim().to_ascii_lowercase();
        if lower.is_empty() {
            continue;
        }
        match lower.as_str() {
            "both" => {
                for d in ["today", "tomorrow"] {
                    if !days.iter().any(|existing| existing == d) {
                        days.push(d.to_string());
                    }
                }
            }
            "today" | "tomorrow" | "yesterday" => {
                if !days.iter().any(|existing| existing == &lower) {
                    days.push(lower);
                }
            }
            _ => {
                return Err(AdapterError::Parse {
                    adapter: "wa".to_string(),
                    message: format!("invalid WA_DAY value {raw:?}"),
                });
            }
        }
    }

    if days.is_empty() {
        days.push("today".to_string());
    }
    Ok(days)
}

fn parse_wa_rss_items(xml: &str) -> Result<Vec<WaRssItem>, AdapterError> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(false);

    let mut items = Vec::new();
    let mut open_depth: usize = 0;
    let mut seen_rss = false;
    let mut seen_channel = false;
    let mut in_item = false;
    let mut current_tag: Option<String> = None;
    let mut text_buf = String::new();
    let mut current_item = WaRssItem::default();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = e.local_name().as_ref().to_owned();
                open_depth += 1;
                if name == "rss" {
                    seen_rss = true;
                } else if name == "channel" {
                    seen_channel = true;
                } else if name == "item" {
                    in_item = true;
                    current_item = WaRssItem::default();
                    current_tag = None;
                    text_buf.clear();
                } else if in_item {
                    current_tag = Some(name);
                    text_buf.clear();
                }
            }
            Ok(Event::Text(e)) => {
                if in_item && current_tag.is_some() {
                    let content = e.xml10_content();
                    text_buf.push_str(content.as_ref());
                }
            }
            Ok(Event::CData(e)) => {
                if in_item && current_tag.is_some() {
                    text_buf.push_str(e.as_ref());
                }
            }
            Ok(Event::GeneralRef(e)) => {
                if in_item && current_tag.is_some() {
                    if let Some(ch) = e.resolve_char_ref().map_err(|err| AdapterError::Parse {
                        adapter: "wa".to_string(),
                        message: format!("invalid XML char ref in WA RSS: {err}"),
                    })? {
                        text_buf.push(ch);
                    } else {
                        let ref_name = e.xml10_content();
                        if let Some(resolved) = quick_xml::escape::resolve_xml_entity(&ref_name) {
                            text_buf.push_str(resolved);
                        } else {
                            text_buf.push('&');
                            text_buf.push_str(ref_name.as_ref());
                            text_buf.push(';');
                        }
                    }
                }
            }
            Ok(Event::End(e)) => {
                let name = e.local_name().as_ref().to_owned();
                if open_depth == 0 {
                    return Err(AdapterError::Parse {
                        adapter: "wa".to_string(),
                        message: format!("unexpected closing XML tag </{name}> in WA RSS"),
                    });
                }
                open_depth -= 1;
                if name == "item" {
                    if in_item {
                        items.push(std::mem::take(&mut current_item));
                    }
                    in_item = false;
                    current_tag = None;
                    text_buf.clear();
                } else if in_item && current_tag.as_deref() == Some(name.as_str()) {
                    let val = text_buf.trim().to_string();
                    match name.as_str() {
                        "brand" => current_item.brand = val,
                        "trading-name" => current_item.trading_name = val,
                        "location" => current_item.location = val,
                        "address" => current_item.address = val,
                        "latitude" => current_item.latitude = val,
                        "longitude" => current_item.longitude = val,
                        "date" => current_item.date = val,
                        "price" => current_item.price = val,
                        _ => {}
                    }
                    current_tag = None;
                    text_buf.clear();
                }
            }
            Ok(Event::Eof) => break,
            Err(err) => {
                return Err(AdapterError::Parse {
                    adapter: "wa".to_string(),
                    message: format!("malformed WA FuelWatch XML: {err}"),
                });
            }
            _ => {}
        }
    }

    if open_depth != 0 || in_item {
        return Err(AdapterError::Parse {
            adapter: "wa".to_string(),
            message: "truncated or unclosed XML element in WA FuelWatch RSS".to_string(),
        });
    }

    if !seen_rss || !seen_channel {
        return Err(AdapterError::Parse {
            adapter: "wa".to_string(),
            message: "WA FuelWatch response is not a valid <rss><channel> document".to_string(),
        });
    }

    Ok(items)
}

fn parse_wa_lock_utc(date_str: &str) -> Option<DateTime<Utc>> {
    let trimmed = date_str.trim();
    if trimmed.is_empty() {
        return None;
    }
    let date = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").ok()?;
    let naive = date.and_hms_opt(6, 0, 0)?;
    match Perth.from_local_datetime(&naive) {
        LocalResult::Single(dt) => Some(dt.with_timezone(&Utc)),
        LocalResult::Ambiguous(early, _) => Some(early.with_timezone(&Utc)),
        LocalResult::None => None,
    }
}

#[async_trait::async_trait]
impl FuelAdapter for WaAdapter {
    fn id(&self) -> &'static str {
        "wa"
    }

    fn states(&self) -> &'static [StateCode] {
        &[StateCode::WA]
    }

    async fn fetch(&self, ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError> {
        let days = parse_wa_days(&ctx.config.wa.day)?;
        let has_today = days.iter().any(|d| d == "today");
        let timeout_secs = ctx.config.http_request_timeout.as_secs();
        let base = ctx.config.wa.base_url.trim_end_matches('?');

        let mut output = AdapterOutput::default();
        let mut stations_by_id: BTreeMap<String, StationRecord> = BTreeMap::new();

        for day in &days {
            let mut tomorrow_items_for_day = 0usize;

            for &(product_id, fuel_type) in &WA_PRODUCTS {
                let prod_str = product_id.to_string();
                let url = url::Url::parse_with_params(
                    base,
                    &[("Product", prod_str.as_str()), ("Day", day.as_str())],
                )
                .map_err(|err| AdapterError::Parse {
                    adapter: self.id().to_string(),
                    message: format!("invalid WA FuelWatch URL: {err}"),
                })?;

                let resp = match ctx
                    .http
                    .get(url)
                    .header(USER_AGENT, &ctx.config.wa.user_agent)
                    .header(
                        ACCEPT,
                        "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
                    )
                    .send()
                    .await
                {
                    Ok(r) => r,
                    Err(err) => {
                        let mapped = map_reqwest_error(self.id(), err, timeout_secs);
                        if day == "tomorrow" && has_today {
                            output.warnings.push(format!(
                                "wa: Day=tomorrow Product={product_id} skipped ({mapped})"
                            ));
                            continue;
                        }
                        return Err(mapped);
                    }
                };

                let ok_resp = match check_response_status(self.id(), resp).await {
                    Ok(r) => r,
                    Err(err) => {
                        if day == "tomorrow" && has_today {
                            output.warnings.push(format!(
                                "wa: Day=tomorrow Product={product_id} unavailable ({err})"
                            ));
                            continue;
                        }
                        return Err(err);
                    }
                };

                let xml = match ok_resp.text().await {
                    Ok(text) => text,
                    Err(err) => {
                        let mapped = map_reqwest_error(self.id(), err, timeout_secs);
                        if day == "tomorrow" && has_today {
                            output.warnings.push(format!(
                                "wa: Day=tomorrow Product={product_id} body read failed ({mapped})"
                            ));
                            continue;
                        }
                        return Err(mapped);
                    }
                };

                let items = match parse_wa_rss_items(&xml) {
                    Ok(items) => items,
                    Err(err) => {
                        if day == "tomorrow" && has_today {
                            output.warnings.push(format!(
                                "wa: Day=tomorrow Product={product_id} parse failed ({err})"
                            ));
                            continue;
                        }
                        return Err(err);
                    }
                };

                if day == "tomorrow" {
                    tomorrow_items_for_day += items.len();
                }

                for item in items {
                    let Ok(price_cpl) = item.price.trim().parse::<f64>() else {
                        continue;
                    };
                    if !price_cpl.is_finite() || price_cpl <= 0.0 {
                        continue;
                    }

                    // Hash raw trimmed fields BEFORE title-casing location for deterministic IDs.
                    let native_id = normalize::hash_wa_native_id(
                        &item.brand,
                        &item.trading_name,
                        &item.address,
                        &item.location,
                    );
                    let station_id = normalize::format_station_id(StateCode::WA, &native_id);

                    let brand_raw = if item.brand.trim().is_empty() {
                        "Independent".to_string()
                    } else {
                        item.brand.trim().to_string()
                    };
                    let brand_normalized = normalize::normalize_brand(&brand_raw);

                    let name = if item.trading_name.trim().is_empty() {
                        brand_raw.clone()
                    } else {
                        item.trading_name.trim().to_string()
                    };

                    let suburb = (!item.location.trim().is_empty())
                        .then(|| normalize::title_case_suburb(&item.location));

                    let (lat, lng) = match (
                        item.latitude.trim().parse::<f64>(),
                        item.longitude.trim().parse::<f64>(),
                    ) {
                        (Ok(la), Ok(ln)) => match normalize::validate_coords(la, ln) {
                            Some((v_lat, v_lng)) => (Some(v_lat), Some(v_lng)),
                            None => (None, None),
                        },
                        _ => (None, None),
                    };

                    stations_by_id
                        .entry(station_id.clone())
                        .or_insert_with(|| StationRecord {
                            station_id: station_id.clone(),
                            state: StateCode::WA,
                            brand_normalized,
                            brand_raw,
                            name,
                            address: item.address.trim().to_string(),
                            suburb,
                            postcode: None,
                            lat,
                            lng,
                            first_seen_utc: ctx.now_utc,
                            last_seen_utc: ctx.now_utc,
                        });

                    let source_updated_at_utc = parse_wa_lock_utc(&item.date);
                    if source_updated_at_utc.is_none() && !item.date.trim().is_empty() {
                        output.warnings.push(format!(
                            "wa: unparseable <date> {:?} for {station_id}",
                            item.date
                        ));
                    }

                    output.prices.push(RawPriceRecord {
                        station_id,
                        state: StateCode::WA,
                        fuel_type,
                        price_cpl,
                        recorded_at_utc: ctx.now_utc,
                        source_updated_at_utc,
                    });
                }
            }

            if day == "tomorrow" && has_today && tomorrow_items_for_day == 0 {
                output.warnings.push(
                    "wa: Day=tomorrow feed returned 0 items (likely before 14:30 AWST publication)"
                        .to_string(),
                );
            }
        }

        output.stations = stations_by_id.into_values().collect();
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_wa_rss_rejects_truncated_and_non_rss_payloads() {
        assert!(parse_wa_rss_items("<rss><channel><item><title>unclosed").is_err());
        assert!(parse_wa_rss_items("<html><body>503 Service Unavailable</body></html>").is_err());
        assert!(parse_wa_rss_items("").is_err());
        assert_eq!(
            parse_wa_rss_items(
                r#"<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><title>Empty</title></channel></rss>"#
            )
            .expect("valid empty rss should parse")
            .len(),
            0
        );
    }
}
