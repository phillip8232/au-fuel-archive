use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use chrono::{DateTime, NaiveDate, Utc};

use crate::model::{
    CapitalCity, CityDailyRollup, CityRollupFile, DailyRollupEntry, DailyRollupFile, FuelType,
    RollupCitySummary, RollupIndex,
};
use crate::normalize::classify_capital_city;
use crate::pipeline::{parquet_io, PipelineError};

type SnapshotKey = (CapitalCity, NaiveDate, FuelType, String);
type SnapshotMap = HashMap<SnapshotKey, (DateTime<Utc>, f64)>;

fn round2(val: f64) -> f64 {
    let r = (val * 100.0).round() / 100.0;
    if r == -0.0 {
        0.0
    } else {
        r
    }
}

fn is_dashboard_fuel(fuel: FuelType) -> bool {
    matches!(fuel, FuelType::U91 | FuelType::E10 | FuelType::DL)
}

fn lookup_tgp_for_day(
    tgp_map: &HashMap<(CapitalCity, FuelType), BTreeMap<NaiveDate, f64>>,
    city: CapitalCity,
    fuel_type: FuelType,
    day_date: NaiveDate,
) -> Option<f64> {
    if fuel_type == FuelType::E10 {
        return None;
    }
    tgp_map
        .get(&(city, fuel_type))
        .and_then(|by_date| by_date.range(..=day_date).next_back())
        .map(|(_, &val)| val)
}

pub fn generate_rollups(
    data_dir: &Path,
    rollups_dir: &Path,
    hf_repo: &str,
    now_utc: DateTime<Utc>,
) -> Result<RollupIndex, PipelineError> {
    let stations = parquet_io::read_stations(&data_dir.join("stations.parquet"))?;
    let mut station_city: HashMap<String, CapitalCity> = HashMap::with_capacity(stations.len());
    for st in stations {
        if let Some(city) = classify_capital_city(
            st.state,
            st.postcode.as_deref(),
            st.lat,
            st.lng,
            Some(st.address.as_str()),
        ) {
            station_city.insert(st.station_id, city);
        }
    }

    let price_events = parquet_io::read_all_price_events(data_dir)?;
    let latest_state = parquet_io::read_latest_state(&data_dir.join("latest_state.parquet"))?;
    let tgp_records = parquet_io::read_tgp_daily(&data_dir.join("tgp_daily.parquet"))?;

    // Build daily per-station snapshots strictly bucketed by UTC date.
    // Key: (city, utc_date, fuel_type, station_id) -> (timestamp, price_cpl)
    let mut snapshots: SnapshotMap = HashMap::new();

    for ev in price_events {
        if !is_dashboard_fuel(ev.fuel_type) || !ev.price_cpl.is_finite() {
            continue;
        }
        let Some(&city) = station_city.get(&ev.station_id) else {
            continue;
        };
        let utc_date = ev.recorded_at_utc.date_naive();
        let key = (city, utc_date, ev.fuel_type, ev.station_id);
        match snapshots.get_mut(&key) {
            Some((ts, price)) => {
                if ev.recorded_at_utc >= *ts {
                    *ts = ev.recorded_at_utc;
                    *price = ev.price_cpl;
                }
            }
            None => {
                snapshots.insert(key, (ev.recorded_at_utc, ev.price_cpl));
            }
        }
    }

    for ls in latest_state {
        if !is_dashboard_fuel(ls.fuel_type) || !ls.price_cpl.is_finite() {
            continue;
        }
        let Some(&city) = station_city.get(&ls.station_id) else {
            continue;
        };
        let utc_date = ls.last_seen_utc.date_naive();
        let key = (city, utc_date, ls.fuel_type, ls.station_id);
        match snapshots.get_mut(&key) {
            Some((ts, price)) => {
                if ls.last_seen_utc >= *ts {
                    *ts = ls.last_seen_utc;
                    *price = ls.price_cpl;
                }
            }
            None => {
                snapshots.insert(key, (ls.last_seen_utc, ls.price_cpl));
            }
        }
    }

    // Group snapshot prices by (city, date, fuel_type).
    // BTreeMap keeps (date, fuel_type) naturally sorted ascending (U91 < E10 < DL).
    let mut grouped_by_city: HashMap<CapitalCity, BTreeMap<(NaiveDate, FuelType), Vec<f64>>> =
        HashMap::new();
    for ((city, date, fuel_type, _station_id), (_ts, price)) in snapshots {
        grouped_by_city
            .entry(city)
            .or_default()
            .entry((date, fuel_type))
            .or_default()
            .push(price);
    }

    let mut tgp_by_city_fuel: HashMap<(CapitalCity, FuelType), BTreeMap<NaiveDate, f64>> =
        HashMap::new();
    for rec in tgp_records {
        if rec.tgp_cpl.is_finite() {
            tgp_by_city_fuel
                .entry((rec.terminal_city, rec.fuel_type))
                .or_default()
                .insert(rec.date, rec.tgp_cpl);
        }
    }

    let cities_dir = rollups_dir.join("cities");
    std::fs::create_dir_all(&cities_dir)?;

    let mut city_summaries = Vec::with_capacity(CapitalCity::ALL.len());
    let mut daily_series = Vec::new();

    for city in CapitalCity::ALL {
        let mut days = Vec::new();
        if let Some(by_day_fuel) = grouped_by_city.get(&city) {
            for (&(date, fuel_type), raw_prices) in by_day_fuel {
                if raw_prices.is_empty() {
                    continue;
                }
                let mut prices = raw_prices.clone();
                prices.sort_by(f64::total_cmp);
                let n = prices.len();
                let min_cpl = round2(prices[0]);
                let max_cpl = round2(prices[n - 1]);
                let median_raw = if n % 2 == 1 {
                    prices[n / 2]
                } else {
                    (prices[n / 2 - 1] + prices[n / 2]) / 2.0
                };
                let median_cpl = round2(median_raw);

                let (tgp_cpl, margin_median_cpl) =
                    match lookup_tgp_for_day(&tgp_by_city_fuel, city, fuel_type, date) {
                        Some(raw_tgp) => {
                            let tgp = round2(raw_tgp);
                            let margin = round2(median_cpl - tgp);
                            (Some(tgp), Some(margin))
                        }
                        None => (None, None),
                    };

                days.push(CityDailyRollup {
                    date,
                    fuel_type,
                    median_cpl,
                    min_cpl,
                    max_cpl,
                    station_count: n,
                    tgp_cpl,
                    margin_median_cpl,
                });
            }
        }

        for day in &days {
            daily_series.push(DailyRollupEntry {
                city,
                slug: city.slug().to_string(),
                state: city.state(),
                date: day.date,
                fuel_type: day.fuel_type,
                median_cpl: day.median_cpl,
                min_cpl: day.min_cpl,
                max_cpl: day.max_cpl,
                station_count: day.station_count,
                tgp_cpl: day.tgp_cpl,
                margin_median_cpl: day.margin_median_cpl,
            });
        }

        let latest_date = days.iter().map(|d| d.date).max();
        let days_count = days.len();

        let city_file = CityRollupFile {
            city,
            slug: city.slug().to_string(),
            state: city.state(),
            generated_at_utc: now_utc,
            days,
        };
        let mut city_json = serde_json::to_string_pretty(&city_file)?;
        city_json.push('\n');
        parquet_io::atomic_write_bytes(
            &cities_dir.join(format!("{}.json", city.slug())),
            city_json.as_bytes(),
        )?;

        city_summaries.push(RollupCitySummary {
            city,
            slug: city.slug().to_string(),
            state: city.state(),
            file: format!("cities/{}.json", city.slug()),
            latest_date,
            days_count,
        });
    }

    let daily_file = DailyRollupFile {
        generated_at_utc: now_utc,
        series: daily_series,
    };
    let mut daily_json = serde_json::to_string_pretty(&daily_file)?;
    daily_json.push('\n');
    parquet_io::atomic_write_bytes(&rollups_dir.join("daily.json"), daily_json.as_bytes())?;

    let clean_repo = hf_repo.trim().trim_matches('/');
    let repo_path = if clean_repo.is_empty() {
        "au-fuel-archive/au-fuel-prices"
    } else {
        clean_repo
    };
    let index = RollupIndex {
        generated_at_utc: now_utc,
        dataset_url: format!("https://huggingface.co/datasets/{repo_path}"),
        fuels: FuelType::DASHBOARD_FUELS.to_vec(),
        cities: city_summaries,
    };
    let mut index_json = serde_json::to_string_pretty(&index)?;
    index_json.push('\n');
    parquet_io::atomic_write_bytes(&rollups_dir.join("index.json"), index_json.as_bytes())?;

    Ok(index)
}
