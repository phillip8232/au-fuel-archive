use std::str::FromStr;
use std::sync::LazyLock;

use chrono::NaiveDate;
use regex::Regex;
use reqwest::header::{ACCEPT, USER_AGENT};
use scraper::{Html, Selector};

use crate::adapters::{
    check_response_status, map_reqwest_error, AdapterContext, AdapterError, TgpAdapter,
};
use crate::model::{CapitalCity, FuelType, TgpDailyRecord};

static ORDINAL_DAY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(\d{1,2})(?:st|nd|rd|th)\b").expect("valid regex"));

#[derive(Debug, Default, Clone, Copy)]
pub struct AipTgpAdapter;

impl AipTgpAdapter {
    pub fn new() -> Self {
        Self
    }
}

fn collapse_ws(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn parse_aip_date_header(raw: &str) -> Option<NaiveDate> {
    let collapsed = collapse_ws(raw);
    if collapsed.is_empty() {
        return None;
    }

    let cleaned = ORDINAL_DAY_RE.replace_all(&collapsed, "$1");
    for fmt in ["%A, %d %B %Y", "%A %d %B %Y", "%d %B %Y", "%Y-%m-%d"] {
        if let Ok(date) = NaiveDate::parse_from_str(cleaned.trim(), fmt) {
            return Some(date);
        }
    }
    None
}

pub fn parse_aip_tgp_html(html: &str) -> Result<Vec<TgpDailyRecord>, AdapterError> {
    let doc = Html::parse_document(html);
    let node_sel = Selector::parse("h2, table.tgptable").expect("valid selector");
    let tr_sel = Selector::parse("tr").expect("valid selector");
    let th_sel = Selector::parse("th").expect("valid selector");
    let td_sel = Selector::parse("td").expect("valid selector");

    let mut records = Vec::new();
    let mut pending_fuel: Option<FuelType> = None;
    let mut table_idx: usize = 0;

    for el in doc.select(&node_sel) {
        let tag_name = el.value().name();
        if tag_name == "h2" {
            let heading = collapse_ws(&el.text().collect::<String>()).to_ascii_lowercase();
            if heading.contains("diesel") {
                pending_fuel = Some(FuelType::DL);
            } else if heading.contains("petrol") || heading.contains("ulp") {
                pending_fuel = Some(FuelType::U91);
            }
            continue;
        }

        if tag_name == "table" {
            let fuel_type = match pending_fuel.take() {
                Some(ft) => ft,
                None if table_idx == 0 => FuelType::U91,
                None if table_idx == 1 => FuelType::DL,
                None => continue,
            };
            table_idx += 1;

            let mut col_dates: Vec<(usize, NaiveDate)> = Vec::new();
            for row in el.select(&tr_sel) {
                let ths: Vec<_> = row.select(&th_sel).collect();
                if !ths.is_empty() && col_dates.is_empty() {
                    for (idx, th) in ths.iter().enumerate() {
                        let text = th.text().collect::<String>();
                        if let Some(date) = parse_aip_date_header(&text) {
                            col_dates.push((idx, date));
                        }
                    }
                    continue;
                }

                if col_dates.is_empty() {
                    continue;
                }

                let tds: Vec<_> = row.select(&td_sel).collect();
                if tds.is_empty() {
                    continue;
                }

                let city_text = collapse_ws(&tds[0].text().collect::<String>());
                let Ok(terminal_city) = CapitalCity::from_str(&city_text) else {
                    continue;
                };

                for &(col_idx, date) in &col_dates {
                    let Some(cell) = tds.get(col_idx) else {
                        continue;
                    };
                    let raw_val = collapse_ws(&cell.text().collect::<String>()).replace(',', "");
                    let trimmed = raw_val.trim();
                    if trimmed.is_empty()
                        || matches!(
                            trimmed.to_ascii_lowercase().as_str(),
                            "-" | "–" | "—" | "n/a" | "na"
                        )
                    {
                        continue;
                    }

                    let Ok(tgp_cpl) = trimmed.parse::<f64>() else {
                        continue;
                    };
                    if !tgp_cpl.is_finite() || tgp_cpl <= 0.0 {
                        continue;
                    }

                    records.push(TgpDailyRecord {
                        date,
                        terminal_city,
                        fuel_type,
                        tgp_cpl,
                        source: "AIP".to_string(),
                    });
                }
            }
        }
    }

    if table_idx == 0 {
        return Err(AdapterError::Parse {
            adapter: "tgp".to_string(),
            message: "no <table class=\"tgptable\"> elements found in AIP HTML".to_string(),
        });
    }

    if records.is_empty() {
        return Err(AdapterError::Parse {
            adapter: "tgp".to_string(),
            message: "parsed 0 TGP records from AIP HTML tables".to_string(),
        });
    }

    Ok(records)
}

#[async_trait::async_trait]
impl TgpAdapter for AipTgpAdapter {
    fn id(&self) -> &'static str {
        "tgp"
    }

    async fn fetch(&self, ctx: &AdapterContext) -> Result<Vec<TgpDailyRecord>, AdapterError> {
        let timeout_secs = ctx.config.http_request_timeout.as_secs();
        let resp = ctx
            .http
            .get(&ctx.config.tgp.url)
            .header(USER_AGENT, &ctx.config.tgp.user_agent)
            .header(ACCEPT, "text/html,application/xhtml+xml")
            .send()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        let ok_resp = check_response_status(self.id(), resp).await?;
        let html = ok_resp
            .text()
            .await
            .map_err(|err| map_reqwest_error(self.id(), err, timeout_secs))?;

        parse_aip_tgp_html(&html)
    }
}
