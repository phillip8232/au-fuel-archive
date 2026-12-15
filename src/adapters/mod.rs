use std::sync::Arc;

use chrono::{DateTime, Utc};
use reqwest::header::{HeaderMap, RETRY_AFTER};

use crate::config::AppConfig;
use crate::model::{RawPriceRecord, StateCode, StationRecord, TgpDailyRecord};

pub mod fppdirect;
pub mod nsw_tas;
pub mod nt;
pub mod qld;
pub mod sa;
pub mod tgp;
pub mod vic;
pub mod wa;

#[derive(Clone)]
pub struct AdapterContext {
    pub http: reqwest::Client,
    pub config: Arc<AppConfig>,
    pub now_utc: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct AdapterOutput {
    pub stations: Vec<StationRecord>,
    pub prices: Vec<RawPriceRecord>,
    pub warnings: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum AdapterError {
    #[error("missing credentials for {adapter}: {missing}")]
    MissingCredentials {
        adapter: String,
        missing: &'static str,
    },
    #[error("HTTP error in {adapter} (status {status:?}): {message}")]
    Http {
        adapter: String,
        status: Option<u16>,
        message: String,
    },
    #[error("rate limited in {adapter} (retry after {retry_after_secs:?}s): {message}")]
    RateLimited {
        adapter: String,
        retry_after_secs: Option<u64>,
        message: String,
    },
    #[error("timeout in {adapter} after {timeout_secs}s")]
    Timeout { adapter: String, timeout_secs: u64 },
    #[error("parse error in {adapter}: {message}")]
    Parse { adapter: String, message: String },
    #[error("network/transport error in {adapter}: {message}")]
    Transport { adapter: String, message: String },
    #[error("adapter task panicked in {adapter}: {message}")]
    Panic { adapter: String, message: String },
}

impl AdapterError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::RateLimited { .. } | Self::Timeout { .. } | Self::Transport { .. } => true,
            Self::Http { status, .. } => matches!(status, Some(408 | 429 | 500..=599)),
            Self::MissingCredentials { .. } | Self::Parse { .. } | Self::Panic { .. } => false,
        }
    }
}

#[async_trait::async_trait]
pub trait FuelAdapter: Send + Sync {
    fn id(&self) -> &'static str;
    fn states(&self) -> &'static [StateCode];
    async fn fetch(&self, ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError>;
}

#[async_trait::async_trait]
pub trait TgpAdapter: Send + Sync {
    fn id(&self) -> &'static str;
    async fn fetch(&self, ctx: &AdapterContext) -> Result<Vec<TgpDailyRecord>, AdapterError>;
}

pub fn build_fuel_adapters() -> Vec<Arc<dyn FuelAdapter>> {
    vec![
        Arc::new(nsw_tas::NswTasAdapter::new()),
        Arc::new(vic::VicAdapter::new()),
        Arc::new(qld::QldAdapter::new()),
        Arc::new(wa::WaAdapter::new()),
        Arc::new(sa::SaAdapter::new()),
        Arc::new(nt::NtAdapter::new()),
    ]
}

pub fn build_tgp_adapter() -> Arc<dyn TgpAdapter> {
    Arc::new(tgp::AipTgpAdapter::new())
}

pub(crate) fn map_reqwest_error(
    adapter: &str,
    err: reqwest::Error,
    timeout_secs: u64,
) -> AdapterError {
    if err.is_timeout() {
        AdapterError::Timeout {
            adapter: adapter.to_string(),
            timeout_secs,
        }
    } else {
        AdapterError::Transport {
            adapter: adapter.to_string(),
            message: truncate_utf8(&err.to_string(), 300),
        }
    }
}

pub(crate) fn parse_retry_after(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)
        .and_then(|val| val.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

pub(crate) fn truncate_utf8(raw: &str, max_bytes: usize) -> String {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.len() <= max_bytes {
        return collapsed;
    }
    let mut end = max_bytes;
    while end > 0 && !collapsed.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &collapsed[..end])
}

pub(crate) async fn check_response_status(
    adapter: &str,
    resp: reqwest::Response,
) -> Result<reqwest::Response, AdapterError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }

    let retry_after_secs = parse_retry_after(resp.headers());
    let body = resp.text().await.unwrap_or_default();
    let snippet = truncate_utf8(&body, 256);
    let message = if snippet.is_empty() {
        status
            .canonical_reason()
            .unwrap_or("request failed")
            .to_string()
    } else {
        snippet
    };

    if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        Err(AdapterError::RateLimited {
            adapter: adapter.to_string(),
            retry_after_secs,
            message,
        })
    } else {
        Err(AdapterError::Http {
            adapter: adapter.to_string(),
            status: Some(status.as_u16()),
            message,
        })
    }
}

pub(crate) fn clean_postcode(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if (3..=4).contains(&trimmed.len())
        && trimmed.chars().all(|c| c.is_ascii_digit())
        && !trimmed.chars().all(|c| c == '0')
    {
        Some(trimmed.to_string())
    } else {
        None
    }
}

pub(crate) fn maybe_title_case(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.chars().any(|c| c.is_ascii_lowercase()) {
        trimmed.split_whitespace().collect::<Vec<_>>().join(" ")
    } else {
        crate::normalize::title_case_suburb(trimmed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adapter_error_retryable_classification() {
        assert!(AdapterError::RateLimited {
            adapter: "vic".into(),
            retry_after_secs: Some(60),
            message: "429".into(),
        }
        .is_retryable());
        assert!(AdapterError::Timeout {
            adapter: "nsw".into(),
            timeout_secs: 30,
        }
        .is_retryable());
        assert!(AdapterError::Transport {
            adapter: "wa".into(),
            message: "dns".into(),
        }
        .is_retryable());
        assert!(AdapterError::Http {
            adapter: "qld".into(),
            status: Some(503),
            message: "unavailable".into(),
        }
        .is_retryable());
        assert!(AdapterError::Http {
            adapter: "qld".into(),
            status: Some(429),
            message: "too many".into(),
        }
        .is_retryable());

        assert!(!AdapterError::Http {
            adapter: "sa".into(),
            status: Some(401),
            message: "unauthorized".into(),
        }
        .is_retryable());
        assert!(!AdapterError::MissingCredentials {
            adapter: "nt".into(),
            missing: "NT_TOKEN",
        }
        .is_retryable());
        assert!(!AdapterError::Parse {
            adapter: "tgp".into(),
            message: "bad html".into(),
        }
        .is_retryable());
        assert!(!AdapterError::Panic {
            adapter: "vic".into(),
            message: "boom".into(),
        }
        .is_retryable());
    }
}
