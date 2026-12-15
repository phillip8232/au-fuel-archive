use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use chrono::NaiveDate;

use crate::model::{
    AdapterHealth, CapitalCity, FuelType, LatestStateRecord, PriceEventRecord, RawPriceRecord,
    RunStatus, StateCode, StationRecord, TgpDailyRecord,
};
use crate::pipeline::{parquet_io, PipelineError};
use crate::runner::RunnerBatch;

pub const PRICE_DIFF_THRESHOLD_CPL: f64 = 0.001;
pub const PRICE_DIFF_EPSILON_CPL: f64 = 1e-9;

type PriceBatchKey = (String, FuelType, i64);
type RankedPrice<'a> = (Option<i64>, usize, &'a RawPriceRecord);

#[inline]
fn price_exceeds_threshold(new_price: f64, prev_price: f64) -> bool {
    (new_price - prev_price).abs() > PRICE_DIFF_THRESHOLD_CPL + PRICE_DIFF_EPSILON_CPL
}

#[derive(Debug, Clone, Default)]
pub struct DeltaReport {
    pub changed_events: Vec<PriceEventRecord>,
    pub changed_events_by_state: BTreeMap<StateCode, usize>,
    pub tgp_changed_count: usize,
    pub written_partitions: Vec<PathBuf>,
}

pub fn apply_delta(
    data_dir: &Path,
    batch: &RunnerBatch,
    run_status: &mut RunStatus,
) -> Result<DeltaReport, PipelineError> {
    std::fs::create_dir_all(data_dir)?;

    let succeeded_states: BTreeSet<StateCode> = StateCode::ALL
        .iter()
        .copied()
        .filter(|state| {
            run_status
                .adapters
                .get(state.as_str())
                .is_some_and(|entry| entry.status == AdapterHealth::Ok)
        })
        .collect();

    let tgp_succeeded = run_status
        .adapters
        .get("TGP")
        .is_some_and(|entry| entry.status == AdapterHealth::Ok);

    // 1. Load prior latest_state.parquet and diff active prices for succeeded states.
    let latest_path = data_dir.join("latest_state.parquet");
    let prior_latest = parquet_io::read_latest_state(&latest_path)?;
    let mut latest_map: BTreeMap<(String, FuelType), LatestStateRecord> = prior_latest
        .into_iter()
        .map(|rec| ((rec.station_id.clone(), rec.fuel_type), rec))
        .collect();

    let mut changed_events = Vec::new();
    let mut changed_events_by_state: BTreeMap<StateCode, usize> = BTreeMap::new();

    // Collapse same-timestamp intra-batch duplicates (same station_id, fuel_type, recorded_at_utc)
    // before diffing against latest_map so status.changed_events matches persisted price_events
    // rows and oscillating intra-batch values do not emit spurious events.
    // Prefer newest source_updated_at_utc (e.g., WA_DAY=both picks tomorrow over today),
    // breaking ties by later slice index.
    let mut collapsed_prices: BTreeMap<PriceBatchKey, RankedPrice<'_>> = BTreeMap::new();
    for (idx, price) in batch.prices.iter().enumerate() {
        if !succeeded_states.contains(&price.state) || !price.price_cpl.is_finite() {
            continue;
        }
        let recorded_micros = parquet_io::dt_to_micros(price.recorded_at_utc);
        let key = (price.station_id.clone(), price.fuel_type, recorded_micros);
        let rank = (
            price.source_updated_at_utc.map(parquet_io::dt_to_micros),
            idx,
        );
        match collapsed_prices.get_mut(&key) {
            Some(existing) => {
                if (existing.0, existing.1) < rank {
                    *existing = (rank.0, rank.1, price);
                }
            }
            None => {
                collapsed_prices.insert(key, (rank.0, rank.1, price));
            }
        }
    }

    let mut dedup_prices: Vec<&RawPriceRecord> = collapsed_prices
        .into_values()
        .map(|(_, _, price)| price)
        .collect();
    dedup_prices.sort_by(|a, b| {
        parquet_io::dt_to_micros(a.recorded_at_utc)
            .cmp(&parquet_io::dt_to_micros(b.recorded_at_utc))
            .then_with(|| a.station_id.cmp(&b.station_id))
            .then_with(|| a.fuel_type.cmp(&b.fuel_type))
    });

    for price in dedup_prices {
        let key = (price.station_id.clone(), price.fuel_type);
        let is_changed = match latest_map.get(&key) {
            None => true,
            Some(prev) => price_exceeds_threshold(price.price_cpl, prev.price_cpl),
        };

        if is_changed {
            changed_events.push(price.to_event());
            *changed_events_by_state.entry(price.state).or_insert(0) += 1;
        }

        // Refresh latest_state only for observed keys in succeeded states;
        // rows for skipped/failed states remain untouched.
        latest_map.insert(key, price.to_latest_state());
    }

    for &state in &succeeded_states {
        let count = changed_events_by_state.get(&state).copied().unwrap_or(0);
        run_status.set_changed_events(state.as_str(), count);
    }

    if !latest_map.is_empty() || latest_path.exists() {
        let latest_records: Vec<LatestStateRecord> = latest_map.into_values().collect();
        parquet_io::write_latest_state(&latest_path, &latest_records)?;
    }

    // 2. Append changed events to Hive-partitioned price_events/year=YYYY/month=MM/state=XX.parquet.
    let written_partitions = if changed_events.is_empty() {
        Vec::new()
    } else {
        parquet_io::append_price_events_partitioned(data_dir, &changed_events)?
    };

    // 3. Upsert stations.parquet for succeeded states.
    let stations_path = data_dir.join("stations.parquet");
    let prior_stations = parquet_io::read_stations(&stations_path)?;
    let mut stations_map: BTreeMap<String, StationRecord> = prior_stations
        .into_iter()
        .map(|st| (st.station_id.clone(), st))
        .collect();

    for st in &batch.stations {
        if !succeeded_states.contains(&st.state) {
            continue;
        }

        if let Some(existing) = stations_map.get_mut(&st.station_id) {
            existing.state = st.state;
            existing.brand_normalized = st.brand_normalized.clone();
            existing.brand_raw = st.brand_raw.clone();
            existing.name = st.name.clone();
            existing.address = st.address.clone();
            existing.suburb = st.suburb.clone().or_else(|| existing.suburb.clone());
            existing.postcode = st.postcode.clone().or_else(|| existing.postcode.clone());
            existing.lat = st.lat.or(existing.lat);
            existing.lng = st.lng.or(existing.lng);
            existing.first_seen_utc = existing.first_seen_utc.min(st.first_seen_utc);
            existing.last_seen_utc = existing.last_seen_utc.max(st.last_seen_utc);
        } else {
            stations_map.insert(st.station_id.clone(), st.clone());
        }
    }

    if !stations_map.is_empty() || stations_path.exists() {
        let station_records: Vec<StationRecord> = stations_map.into_values().collect();
        parquet_io::write_stations(&stations_path, &station_records)?;
    }

    // 4. Upsert tgp_daily.parquet when TGP adapter succeeded.
    let tgp_path = data_dir.join("tgp_daily.parquet");
    let prior_tgp = parquet_io::read_tgp_daily(&tgp_path)?;
    let mut tgp_map: BTreeMap<(NaiveDate, CapitalCity, FuelType), TgpDailyRecord> = prior_tgp
        .into_iter()
        .map(|rec| ((rec.date, rec.terminal_city, rec.fuel_type), rec))
        .collect();

    let mut tgp_changed_count: usize = 0;
    if tgp_succeeded {
        let mut collapsed_tgp: BTreeMap<(NaiveDate, CapitalCity, FuelType), &TgpDailyRecord> =
            BTreeMap::new();
        for rec in &batch.tgp_records {
            if !rec.tgp_cpl.is_finite() {
                continue;
            }
            collapsed_tgp.insert((rec.date, rec.terminal_city, rec.fuel_type), rec);
        }

        for (key, rec) in collapsed_tgp {
            let is_changed = match tgp_map.get(&key) {
                None => true,
                Some(prev) => {
                    price_exceeds_threshold(rec.tgp_cpl, prev.tgp_cpl) || rec.source != prev.source
                }
            };
            if is_changed {
                tgp_changed_count += 1;
            }
            tgp_map.insert(key, rec.clone());
        }
        run_status.set_changed_events("TGP", tgp_changed_count);
    }

    if !tgp_map.is_empty() || tgp_path.exists() {
        let tgp_records: Vec<TgpDailyRecord> = tgp_map.into_values().collect();
        parquet_io::write_tgp_daily(&tgp_path, &tgp_records)?;
    }

    Ok(DeltaReport {
        changed_events,
        changed_events_by_state,
        tgp_changed_count,
        written_partitions,
    })
}
