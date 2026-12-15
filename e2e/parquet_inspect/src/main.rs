use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs::File;
use std::process;

use arrow_array::{
    Array, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array, LargeStringArray,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::Serialize;
use serde_json::{Map, Value};

#[derive(Serialize)]
struct FieldInfo {
    name: String,
    data_type: String,
    nullable: bool,
}

#[derive(Serialize)]
struct InspectOutput {
    compression: String,
    column_compressions: BTreeMap<String, String>,
    num_rows: i64,
    schema: Vec<FieldInfo>,
    rows: Vec<Map<String, Value>>,
}

struct CliArgs {
    path: String,
    dump_rows: bool,
    max_rows: Option<usize>,
}

fn parse_args() -> Result<CliArgs, String> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() {
        return Err("Usage: parquet_inspect <path> [--dump-rows] [--max-rows <N>]".to_string());
    }

    let mut path: Option<String> = None;
    let mut dump_rows = false;
    let mut max_rows: Option<usize> = None;
    let mut i = 0;

    while i < args.len() {
        match args[i].as_str() {
            "--dump-rows" => {
                dump_rows = true;
                i += 1;
            }
            "--max-rows" => {
                i += 1;
                if i >= args.len() {
                    return Err("--max-rows requires an integer argument".to_string());
                }
                let parsed: usize = args[i]
                    .parse()
                    .map_err(|_| format!("Invalid --max-rows value: {}", args[i]))?;
                max_rows = Some(parsed);
                i += 1;
            }
            flag if flag.starts_with('-') => {
                return Err(format!("Unknown option: {flag}"));
            }
            positional => {
                if path.is_some() {
                    return Err(format!("Unexpected positional argument: {positional}"));
                }
                path = Some(positional.to_string());
                i += 1;
            }
        }
    }

    let path = path.ok_or_else(|| {
        "Usage: parquet_inspect <path> [--dump-rows] [--max-rows <N>]".to_string()
    })?;

    Ok(CliArgs {
        path,
        dump_rows,
        max_rows,
    })
}

fn compression_name(codec: Compression) -> String {
    match codec {
        Compression::UNCOMPRESSED => "UNCOMPRESSED".to_string(),
        Compression::SNAPPY => "SNAPPY".to_string(),
        Compression::GZIP(_) => "GZIP".to_string(),
        Compression::LZO => "LZO".to_string(),
        Compression::BROTLI(_) => "BROTLI".to_string(),
        Compression::LZ4 => "LZ4".to_string(),
        Compression::ZSTD(_) => "ZSTD".to_string(),
        Compression::LZ4_RAW => "LZ4_RAW".to_string(),
    }
}

fn format_data_type(dt: &DataType) -> String {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 => "Utf8".to_string(),
        DataType::Float64 => "Float64".to_string(),
        DataType::Float32 => "Float32".to_string(),
        DataType::Int32 => "Int32".to_string(),
        DataType::Int64 => "Int64".to_string(),
        DataType::Boolean => "Boolean".to_string(),
        DataType::Date32 => "Date32".to_string(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) => {
            format!("Timestamp(Microsecond, Some(\"{}\"))", tz)
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            "Timestamp(Microsecond, None)".to_string()
        }
        other => format!("{other:?}"),
    }
}

/// Howard Hinnant's civil_from_days algorithm (days since 1970-01-01).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // [0, 399]
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let y = y + if m <= 2 { 1 } else { 0 };
    (y, m as u32, d as u32)
}

fn format_date32(days: i32) -> String {
    let (y, m, d) = civil_from_days(days as i64);
    format!("{y:04}-{m:02}-{d:02}")
}

fn format_timestamp_micros(micros: i64) -> String {
    let secs_total = micros.div_euclid(1_000_000);
    let sub_micros = micros.rem_euclid(1_000_000);
    let days = secs_total.div_euclid(86_400);
    let sod = secs_total.rem_euclid(86_400);
    let hour = sod / 3_600;
    let minute = (sod % 3_600) / 60;
    let second = sod % 60;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{sub_micros:06}Z")
}

fn extract_cell(col: &dyn Array, dt: &DataType, row: usize) -> Result<Value, String> {
    if col.is_null(row) {
        return Ok(Value::Null);
    }

    match dt {
        DataType::Utf8 => {
            let arr = col
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| "Failed to downcast StringArray".to_string())?;
            Ok(Value::String(arr.value(row).to_string()))
        }
        DataType::LargeUtf8 => {
            let arr = col
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| "Failed to downcast LargeStringArray".to_string())?;
            Ok(Value::String(arr.value(row).to_string()))
        }
        DataType::Float64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| "Failed to downcast Float64Array".to_string())?;
            let val = arr.value(row);
            serde_json::Number::from_f64(val)
                .map(Value::Number)
                .ok_or_else(|| format!("Non-finite Float64 value: {val}"))
        }
        DataType::Int32 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| "Failed to downcast Int32Array".to_string())?;
            Ok(Value::Number((arr.value(row) as i64).into()))
        }
        DataType::Int64 => {
            let arr = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| "Failed to downcast Int64Array".to_string())?;
            Ok(Value::Number(arr.value(row).into()))
        }
        DataType::Boolean => {
            let arr = col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| "Failed to downcast BooleanArray".to_string())?;
            Ok(Value::Bool(arr.value(row)))
        }
        DataType::Date32 => {
            let arr = col
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| "Failed to downcast Date32Array".to_string())?;
            Ok(Value::String(format_date32(arr.value(row))))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let arr = col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| "Failed to downcast TimestampMicrosecondArray".to_string())?;
            Ok(Value::String(format_timestamp_micros(arr.value(row))))
        }
        other => Err(format!("Unsupported column data type for dump: {other:?}")),
    }
}

fn append_batch_rows(
    batch: &RecordBatch,
    rows_out: &mut Vec<Map<String, Value>>,
    max_rows: Option<usize>,
) -> Result<bool, String> {
    let schema = batch.schema();
    for row_idx in 0..batch.num_rows() {
        if let Some(limit) = max_rows {
            if rows_out.len() >= limit {
                return Ok(false);
            }
        }
        let mut obj = Map::new();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let val = extract_cell(batch.column(col_idx).as_ref(), field.data_type(), row_idx)?;
            obj.insert(field.name().clone(), val);
        }
        rows_out.push(obj);
    }
    Ok(true)
}

fn run(args: CliArgs) -> Result<InspectOutput, String> {
    let file = File::open(&args.path)
        .map_err(|e| format!("Failed to open '{}': {e}", args.path))?;
    let meta_file = file
        .try_clone()
        .map_err(|e| format!("Failed to clone file handle: {e}"))?;

    let reader = SerializedFileReader::new(meta_file)
        .map_err(|e| format!("Failed to parse Parquet metadata: {e}"))?;
    let metadata = reader.metadata();
    let num_rows = metadata.file_metadata().num_rows();

    let mut column_compressions: BTreeMap<String, String> = BTreeMap::new();
    let mut codec_set: BTreeSet<String> = BTreeSet::new();

    for rg in metadata.row_groups() {
        for col in rg.columns() {
            let col_name = col.column_path().string();
            let codec = compression_name(col.compression());
            codec_set.insert(codec.clone());
            column_compressions
                .entry(col_name)
                .and_modify(|existing| {
                    if existing != &codec {
                        *existing = "MIXED".to_string();
                    }
                })
                .or_insert(codec);
        }
    }

    let compression = if codec_set.is_empty() {
        "NONE".to_string()
    } else if codec_set.len() == 1 {
        codec_set.into_iter().next().unwrap_or_else(|| "NONE".to_string())
    } else {
        "MIXED".to_string()
    };

    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("Failed to build Arrow Parquet reader: {e}"))?;
    let arrow_schema = builder.schema().clone();

    let schema: Vec<FieldInfo> = arrow_schema
        .fields()
        .iter()
        .map(|f| FieldInfo {
            name: f.name().clone(),
            data_type: format_data_type(f.data_type()),
            nullable: f.is_nullable(),
        })
        .collect();

    let mut rows: Vec<Map<String, Value>> = Vec::new();
    if args.dump_rows {
        let mut batch_reader = builder
            .build()
            .map_err(|e| format!("Failed to construct record batch reader: {e}"))?;
        for batch_res in &mut batch_reader {
            let batch = batch_res.map_err(|e| format!("Failed to read record batch: {e}"))?;
            let cont = append_batch_rows(&batch, &mut rows, args.max_rows)?;
            if !cont {
                break;
            }
        }
    }

    Ok(InspectOutput {
        compression,
        column_compressions,
        num_rows,
        schema,
        rows,
    })
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(msg) => {
            eprintln!("{msg}");
            process::exit(2);
        }
    };

    match run(args) {
        Ok(out) => match serde_json::to_string_pretty(&out) {
            Ok(json_str) => println!("{json_str}"),
            Err(e) => {
                eprintln!("Failed to serialize JSON output: {e}");
                process::exit(1);
            }
        },
        Err(err) => {
            eprintln!("{err}");
            process::exit(1);
        }
    }
}
