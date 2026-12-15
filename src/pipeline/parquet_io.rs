use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Date32Array, Float64Array, LargeStringArray, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use uuid::Uuid;

use crate::model::{
    CapitalCity, FuelType, LatestStateRecord, PriceEventRecord, StateCode, StationRecord,
    TgpDailyRecord,
};
use crate::pipeline::PipelineError;

pub const UNIX_EPOCH_DAYS_FROM_CE: i32 = 719_163;

struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(crate) fn atomic_write_with<F>(dest: &Path, write_fn: F) -> Result<(), PipelineError>
where
    F: FnOnce(&mut File) -> Result<(), PipelineError>,
{
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;

    let base_name = dest.file_name().and_then(|n| n.to_str()).unwrap_or("tmp");
    let tmp_path = parent.join(format!(".{base_name}.{}.tmp", Uuid::new_v4()));
    let mut guard = TempFileGuard::new(tmp_path.clone());

    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)?;

    write_fn(&mut file)?;
    file.sync_all()?;
    drop(file);

    fs::rename(&tmp_path, dest)?;
    guard.disarm();
    Ok(())
}

pub(crate) fn atomic_write_bytes(dest: &Path, bytes: &[u8]) -> Result<(), PipelineError> {
    atomic_write_with(dest, |file| {
        file.write_all(bytes)?;
        Ok(())
    })
}

pub fn stations_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("station_id", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("brand_normalized", DataType::Utf8, false),
        Field::new("brand_raw", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("address", DataType::Utf8, false),
        Field::new("suburb", DataType::Utf8, true),
        Field::new("postcode", DataType::Utf8, true),
        Field::new("lat", DataType::Float64, true),
        Field::new("lng", DataType::Float64, true),
        Field::new(
            "first_seen_utc",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "last_seen_utc",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]))
}

pub fn price_events_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("station_id", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("fuel_type", DataType::Utf8, false),
        Field::new("price_cpl", DataType::Float64, false),
        Field::new(
            "recorded_at_utc",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "source_updated_at_utc",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]))
}

pub fn tgp_daily_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("date", DataType::Date32, false),
        Field::new("terminal_city", DataType::Utf8, false),
        Field::new("fuel_type", DataType::Utf8, false),
        Field::new("tgp_cpl", DataType::Float64, false),
        Field::new("source", DataType::Utf8, false),
    ]))
}

pub fn latest_state_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("station_id", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("fuel_type", DataType::Utf8, false),
        Field::new("price_cpl", DataType::Float64, false),
        Field::new(
            "source_updated_at_utc",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new(
            "last_seen_utc",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]))
}

#[inline]
pub fn naive_date_to_date32(d: NaiveDate) -> i32 {
    d.num_days_from_ce() - UNIX_EPOCH_DAYS_FROM_CE
}

#[inline]
pub fn date32_to_naive_date(days: i32) -> Result<NaiveDate, PipelineError> {
    days.checked_add(UNIX_EPOCH_DAYS_FROM_CE)
        .and_then(NaiveDate::from_num_days_from_ce_opt)
        .ok_or_else(|| PipelineError::InvalidData(format!("invalid Date32 value: {days}")))
}

#[inline]
pub fn dt_to_micros(dt: DateTime<Utc>) -> i64 {
    dt.timestamp_micros()
}

#[inline]
pub fn micros_to_dt(micros: i64) -> Result<DateTime<Utc>, PipelineError> {
    DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| PipelineError::InvalidData(format!("invalid timestamp micros: {micros}")))
}

fn zstd_writer_properties() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build()
}

fn write_record_batch_atomic(
    path: &Path,
    schema: SchemaRef,
    batch: &RecordBatch,
) -> Result<(), PipelineError> {
    atomic_write_with(path, |file| {
        let writer_file = file.try_clone()?;
        let mut writer = ArrowWriter::try_new(
            writer_file,
            Arc::clone(&schema),
            Some(zstd_writer_properties()),
        )?;
        writer.write(batch)?;
        writer.close()?;
        Ok(())
    })
}

fn get_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a dyn Array, PipelineError> {
    batch
        .column_by_name(name)
        .map(|c| c.as_ref())
        .ok_or_else(|| PipelineError::InvalidData(format!("missing parquet column '{name}'")))
}

fn read_opt_str(col: &dyn Array, name: &str, row: usize) -> Result<Option<String>, PipelineError> {
    if col.is_null(row) {
        return Ok(None);
    }
    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        return Ok(Some(arr.value(row).to_string()));
    }
    if let Some(arr) = col.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(Some(arr.value(row).to_string()));
    }
    Err(PipelineError::InvalidData(format!(
        "column '{name}' is not Utf8/LargeUtf8"
    )))
}

fn read_req_str(col: &dyn Array, name: &str, row: usize) -> Result<String, PipelineError> {
    read_opt_str(col, name, row)?
        .ok_or_else(|| PipelineError::InvalidData(format!("unexpected null in column '{name}'")))
}

fn read_opt_f64(col: &dyn Array, name: &str, row: usize) -> Result<Option<f64>, PipelineError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let arr = col
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| PipelineError::InvalidData(format!("column '{name}' is not Float64")))?;
    Ok(Some(arr.value(row)))
}

fn read_req_f64(col: &dyn Array, name: &str, row: usize) -> Result<f64, PipelineError> {
    read_opt_f64(col, name, row)?
        .ok_or_else(|| PipelineError::InvalidData(format!("unexpected null in column '{name}'")))
}

fn read_req_date32(col: &dyn Array, name: &str, row: usize) -> Result<NaiveDate, PipelineError> {
    if col.is_null(row) {
        return Err(PipelineError::InvalidData(format!(
            "unexpected null in column '{name}'"
        )));
    }
    let arr = col
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or_else(|| PipelineError::InvalidData(format!("column '{name}' is not Date32")))?;
    date32_to_naive_date(arr.value(row))
}

fn read_opt_ts(
    col: &dyn Array,
    name: &str,
    row: usize,
) -> Result<Option<DateTime<Utc>>, PipelineError> {
    if col.is_null(row) {
        return Ok(None);
    }
    let arr = col
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| {
            PipelineError::InvalidData(format!("column '{name}' is not Timestamp(Microsecond)"))
        })?;
    Ok(Some(micros_to_dt(arr.value(row))?))
}

fn read_req_ts(col: &dyn Array, name: &str, row: usize) -> Result<DateTime<Utc>, PipelineError> {
    read_opt_ts(col, name, row)?
        .ok_or_else(|| PipelineError::InvalidData(format!("unexpected null in column '{name}'")))
}

pub fn read_stations(path: &Path) -> Result<Vec<StationRecord>, PipelineError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut out = Vec::new();

    for batch_res in reader {
        let batch = batch_res?;
        let station_id_col = get_col(&batch, "station_id")?;
        let state_col = get_col(&batch, "state")?;
        let brand_norm_col = get_col(&batch, "brand_normalized")?;
        let brand_raw_col = get_col(&batch, "brand_raw")?;
        let name_col = get_col(&batch, "name")?;
        let address_col = get_col(&batch, "address")?;
        let suburb_col = get_col(&batch, "suburb")?;
        let postcode_col = get_col(&batch, "postcode")?;
        let lat_col = get_col(&batch, "lat")?;
        let lng_col = get_col(&batch, "lng")?;
        let first_seen_col = get_col(&batch, "first_seen_utc")?;
        let last_seen_col = get_col(&batch, "last_seen_utc")?;

        for row in 0..batch.num_rows() {
            let state_str = read_req_str(state_col, "state", row)?;
            out.push(StationRecord {
                station_id: read_req_str(station_id_col, "station_id", row)?,
                state: StateCode::from_str(&state_str)?,
                brand_normalized: read_req_str(brand_norm_col, "brand_normalized", row)?,
                brand_raw: read_req_str(brand_raw_col, "brand_raw", row)?,
                name: read_req_str(name_col, "name", row)?,
                address: read_req_str(address_col, "address", row)?,
                suburb: read_opt_str(suburb_col, "suburb", row)?,
                postcode: read_opt_str(postcode_col, "postcode", row)?,
                lat: read_opt_f64(lat_col, "lat", row)?,
                lng: read_opt_f64(lng_col, "lng", row)?,
                first_seen_utc: read_req_ts(first_seen_col, "first_seen_utc", row)?,
                last_seen_utc: read_req_ts(last_seen_col, "last_seen_utc", row)?,
            });
        }
    }

    Ok(out)
}

pub fn write_stations(path: &Path, records: &[StationRecord]) -> Result<(), PipelineError> {
    let schema = stations_schema();
    let batch = if records.is_empty() {
        RecordBatch::new_empty(Arc::clone(&schema))
    } else {
        let station_ids: Vec<&str> = records.iter().map(|r| r.station_id.as_str()).collect();
        let states: Vec<&str> = records.iter().map(|r| r.state.as_str()).collect();
        let brands_norm: Vec<&str> = records
            .iter()
            .map(|r| r.brand_normalized.as_str())
            .collect();
        let brands_raw: Vec<&str> = records.iter().map(|r| r.brand_raw.as_str()).collect();
        let names: Vec<&str> = records.iter().map(|r| r.name.as_str()).collect();
        let addresses: Vec<&str> = records.iter().map(|r| r.address.as_str()).collect();
        let suburbs: Vec<Option<&str>> = records.iter().map(|r| r.suburb.as_deref()).collect();
        let postcodes: Vec<Option<&str>> = records.iter().map(|r| r.postcode.as_deref()).collect();
        let lats: Vec<Option<f64>> = records.iter().map(|r| r.lat).collect();
        let lngs: Vec<Option<f64>> = records.iter().map(|r| r.lng).collect();
        let first_seen: Vec<i64> = records
            .iter()
            .map(|r| dt_to_micros(r.first_seen_utc))
            .collect();
        let last_seen: Vec<i64> = records
            .iter()
            .map(|r| dt_to_micros(r.last_seen_utc))
            .collect();

        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(station_ids)),
            Arc::new(StringArray::from(states)),
            Arc::new(StringArray::from(brands_norm)),
            Arc::new(StringArray::from(brands_raw)),
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(addresses)),
            Arc::new(StringArray::from(suburbs)),
            Arc::new(StringArray::from(postcodes)),
            Arc::new(Float64Array::from(lats)),
            Arc::new(Float64Array::from(lngs)),
            Arc::new(TimestampMicrosecondArray::from(first_seen).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(last_seen).with_timezone("UTC")),
        ];
        RecordBatch::try_new(Arc::clone(&schema), columns)?
    };

    write_record_batch_atomic(path, schema, &batch)
}

pub fn read_latest_state(path: &Path) -> Result<Vec<LatestStateRecord>, PipelineError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut out = Vec::new();

    for batch_res in reader {
        let batch = batch_res?;
        let station_id_col = get_col(&batch, "station_id")?;
        let state_col = get_col(&batch, "state")?;
        let fuel_col = get_col(&batch, "fuel_type")?;
        let price_col = get_col(&batch, "price_cpl")?;
        let source_updated_col = get_col(&batch, "source_updated_at_utc")?;
        let last_seen_col = get_col(&batch, "last_seen_utc")?;

        for row in 0..batch.num_rows() {
            let state_str = read_req_str(state_col, "state", row)?;
            let fuel_str = read_req_str(fuel_col, "fuel_type", row)?;
            out.push(LatestStateRecord {
                station_id: read_req_str(station_id_col, "station_id", row)?,
                state: StateCode::from_str(&state_str)?,
                fuel_type: FuelType::from_str(&fuel_str)?,
                price_cpl: read_req_f64(price_col, "price_cpl", row)?,
                source_updated_at_utc: read_opt_ts(
                    source_updated_col,
                    "source_updated_at_utc",
                    row,
                )?,
                last_seen_utc: read_req_ts(last_seen_col, "last_seen_utc", row)?,
            });
        }
    }

    Ok(out)
}

pub fn write_latest_state(path: &Path, records: &[LatestStateRecord]) -> Result<(), PipelineError> {
    let schema = latest_state_schema();
    let batch = if records.is_empty() {
        RecordBatch::new_empty(Arc::clone(&schema))
    } else {
        let station_ids: Vec<&str> = records.iter().map(|r| r.station_id.as_str()).collect();
        let states: Vec<&str> = records.iter().map(|r| r.state.as_str()).collect();
        let fuel_types: Vec<&str> = records.iter().map(|r| r.fuel_type.as_str()).collect();
        let prices: Vec<f64> = records.iter().map(|r| r.price_cpl).collect();
        let source_updated: Vec<Option<i64>> = records
            .iter()
            .map(|r| r.source_updated_at_utc.map(dt_to_micros))
            .collect();
        let last_seen: Vec<i64> = records
            .iter()
            .map(|r| dt_to_micros(r.last_seen_utc))
            .collect();

        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(station_ids)),
            Arc::new(StringArray::from(states)),
            Arc::new(StringArray::from(fuel_types)),
            Arc::new(Float64Array::from(prices)),
            Arc::new(TimestampMicrosecondArray::from(source_updated).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(last_seen).with_timezone("UTC")),
        ];
        RecordBatch::try_new(Arc::clone(&schema), columns)?
    };

    write_record_batch_atomic(path, schema, &batch)
}

pub fn read_tgp_daily(path: &Path) -> Result<Vec<TgpDailyRecord>, PipelineError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut out = Vec::new();

    for batch_res in reader {
        let batch = batch_res?;
        let date_col = get_col(&batch, "date")?;
        let city_col = get_col(&batch, "terminal_city")?;
        let fuel_col = get_col(&batch, "fuel_type")?;
        let tgp_col = get_col(&batch, "tgp_cpl")?;
        let source_col = get_col(&batch, "source")?;

        for row in 0..batch.num_rows() {
            let city_str = read_req_str(city_col, "terminal_city", row)?;
            let fuel_str = read_req_str(fuel_col, "fuel_type", row)?;
            out.push(TgpDailyRecord {
                date: read_req_date32(date_col, "date", row)?,
                terminal_city: CapitalCity::from_str(&city_str)?,
                fuel_type: FuelType::from_str(&fuel_str)?,
                tgp_cpl: read_req_f64(tgp_col, "tgp_cpl", row)?,
                source: read_req_str(source_col, "source", row)?,
            });
        }
    }

    Ok(out)
}

pub fn write_tgp_daily(path: &Path, records: &[TgpDailyRecord]) -> Result<(), PipelineError> {
    let schema = tgp_daily_schema();
    let batch = if records.is_empty() {
        RecordBatch::new_empty(Arc::clone(&schema))
    } else {
        let dates: Vec<i32> = records
            .iter()
            .map(|r| naive_date_to_date32(r.date))
            .collect();
        let cities: Vec<&str> = records.iter().map(|r| r.terminal_city.as_str()).collect();
        let fuel_types: Vec<&str> = records.iter().map(|r| r.fuel_type.as_str()).collect();
        let tgp_cpls: Vec<f64> = records.iter().map(|r| r.tgp_cpl).collect();
        let sources: Vec<&str> = records.iter().map(|r| r.source.as_str()).collect();

        let columns: Vec<ArrayRef> = vec![
            Arc::new(Date32Array::from(dates)),
            Arc::new(StringArray::from(cities)),
            Arc::new(StringArray::from(fuel_types)),
            Arc::new(Float64Array::from(tgp_cpls)),
            Arc::new(StringArray::from(sources)),
        ];
        RecordBatch::try_new(Arc::clone(&schema), columns)?
    };

    write_record_batch_atomic(path, schema, &batch)
}

pub fn read_price_events(path: &Path) -> Result<Vec<PriceEventRecord>, PipelineError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut out = Vec::new();

    for batch_res in reader {
        let batch = batch_res?;
        let station_id_col = get_col(&batch, "station_id")?;
        let state_col = get_col(&batch, "state")?;
        let fuel_col = get_col(&batch, "fuel_type")?;
        let price_col = get_col(&batch, "price_cpl")?;
        let recorded_at_col = get_col(&batch, "recorded_at_utc")?;
        let source_updated_col = get_col(&batch, "source_updated_at_utc")?;

        for row in 0..batch.num_rows() {
            let state_str = read_req_str(state_col, "state", row)?;
            let fuel_str = read_req_str(fuel_col, "fuel_type", row)?;
            out.push(PriceEventRecord {
                station_id: read_req_str(station_id_col, "station_id", row)?,
                state: StateCode::from_str(&state_str)?,
                fuel_type: FuelType::from_str(&fuel_str)?,
                price_cpl: read_req_f64(price_col, "price_cpl", row)?,
                recorded_at_utc: read_req_ts(recorded_at_col, "recorded_at_utc", row)?,
                source_updated_at_utc: read_opt_ts(
                    source_updated_col,
                    "source_updated_at_utc",
                    row,
                )?,
            });
        }
    }

    Ok(out)
}

pub fn write_price_events(path: &Path, records: &[PriceEventRecord]) -> Result<(), PipelineError> {
    let schema = price_events_schema();
    let batch = if records.is_empty() {
        RecordBatch::new_empty(Arc::clone(&schema))
    } else {
        let station_ids: Vec<&str> = records.iter().map(|r| r.station_id.as_str()).collect();
        let states: Vec<&str> = records.iter().map(|r| r.state.as_str()).collect();
        let fuel_types: Vec<&str> = records.iter().map(|r| r.fuel_type.as_str()).collect();
        let prices: Vec<f64> = records.iter().map(|r| r.price_cpl).collect();
        let recorded_at: Vec<i64> = records
            .iter()
            .map(|r| dt_to_micros(r.recorded_at_utc))
            .collect();
        let source_updated: Vec<Option<i64>> = records
            .iter()
            .map(|r| r.source_updated_at_utc.map(dt_to_micros))
            .collect();

        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(station_ids)),
            Arc::new(StringArray::from(states)),
            Arc::new(StringArray::from(fuel_types)),
            Arc::new(Float64Array::from(prices)),
            Arc::new(TimestampMicrosecondArray::from(recorded_at).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(source_updated).with_timezone("UTC")),
        ];
        RecordBatch::try_new(Arc::clone(&schema), columns)?
    };

    write_record_batch_atomic(path, schema, &batch)
}

pub fn price_events_partition_path(
    data_dir: &Path,
    year: i32,
    month: u32,
    state: StateCode,
) -> PathBuf {
    data_dir
        .join("price_events")
        .join(format!("year={year:04}"))
        .join(format!("month={month:02}"))
        .join(format!("state={}.parquet", state.as_str()))
}

pub fn append_price_events_partitioned(
    data_dir: &Path,
    events: &[PriceEventRecord],
) -> Result<Vec<PathBuf>, PipelineError> {
    if events.is_empty() {
        return Ok(Vec::new());
    }

    let mut by_partition: BTreeMap<(i32, u32, StateCode), Vec<PriceEventRecord>> = BTreeMap::new();
    for ev in events {
        let key = (
            ev.recorded_at_utc.year(),
            ev.recorded_at_utc.month(),
            ev.state,
        );
        by_partition.entry(key).or_default().push(ev.clone());
    }

    let mut written = Vec::with_capacity(by_partition.len());
    for ((year, month, state), new_events) in by_partition {
        let path = price_events_partition_path(data_dir, year, month, state);
        let existing = read_price_events(&path)?;

        let mut dedup: BTreeMap<(String, FuelType, i64), PriceEventRecord> = BTreeMap::new();
        for ev in existing.into_iter().chain(new_events) {
            let key = (
                ev.station_id.clone(),
                ev.fuel_type,
                dt_to_micros(ev.recorded_at_utc),
            );
            dedup.insert(key, ev);
        }

        let mut merged: Vec<PriceEventRecord> = dedup.into_values().collect();
        merged.sort_by(|a, b| {
            a.recorded_at_utc
                .cmp(&b.recorded_at_utc)
                .then_with(|| a.station_id.cmp(&b.station_id))
                .then_with(|| a.fuel_type.cmp(&b.fuel_type))
        });

        write_price_events(&path, &merged)?;
        written.push(path);
    }

    Ok(written)
}

fn collect_parquet_files_recursive(
    dir: &Path,
    out: &mut Vec<PathBuf>,
) -> Result<(), PipelineError> {
    if !dir.exists() {
        return Ok(());
    }
    let mut entries = Vec::new();
    for entry_res in fs::read_dir(dir)? {
        entries.push(entry_res?.path());
    }
    entries.sort();

    for path in entries {
        if path.is_dir() {
            collect_parquet_files_recursive(&path, out)?;
        } else if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("parquet") {
            out.push(path);
        }
    }
    Ok(())
}

pub fn read_all_price_events(data_dir: &Path) -> Result<Vec<PriceEventRecord>, PipelineError> {
    let events_dir = data_dir.join("price_events");
    if !events_dir.exists() {
        return Ok(Vec::new());
    }

    let mut files = Vec::new();
    collect_parquet_files_recursive(&events_dir, &mut files)?;
    files.sort();

    let mut all = Vec::new();
    for file in files {
        let mut part = read_price_events(&file)?;
        all.append(&mut part);
    }
    Ok(all)
}
