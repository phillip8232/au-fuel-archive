pub mod delta;
pub mod hf_sync;
pub mod parquet_io;
pub mod rollups;
pub mod status;

#[derive(Debug, thiserror::Error)]
pub enum PipelineError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("model error: {0}")]
    Model(#[from] crate::model::ModelError),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("invalid data: {0}")]
    InvalidData(String),
    #[error("Hugging Face sync error (status {status:?}): {message}")]
    HfSync {
        status: Option<u16>,
        message: String,
    },
}
