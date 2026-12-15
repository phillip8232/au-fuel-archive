use std::fs;
use std::path::Path;

use crate::model::RunStatus;
use crate::pipeline::{parquet_io, PipelineError};

pub fn read_status(path: &Path) -> Result<Option<RunStatus>, PipelineError> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(path)?;
    let status: RunStatus = serde_json::from_str(&raw)?;
    Ok(Some(status))
}

pub fn write_status_atomic(path: &Path, status: &RunStatus) -> Result<(), PipelineError> {
    let mut json = serde_json::to_string_pretty(status)?;
    json.push('\n');
    parquet_io::atomic_write_bytes(path, json.as_bytes())
}
