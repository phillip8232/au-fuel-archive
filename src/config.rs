use std::collections::BTreeSet;
use std::env;
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use crate::model::StateCode;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("invalid state selection {0:?}")]
    InvalidStateSelection(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateSelection {
    states: Vec<StateCode>,
    pub include_tgp: bool,
}

impl StateSelection {
    pub fn all() -> Self {
        Self {
            states: StateCode::ALL.to_vec(),
            include_tgp: false,
        }
    }

    pub fn live() -> Self {
        Self {
            states: vec![
                StateCode::NSW,
                StateCode::TAS,
                StateCode::QLD,
                StateCode::SA,
                StateCode::NT,
            ],
            include_tgp: false,
        }
    }

    pub fn daily() -> Self {
        Self {
            states: vec![StateCode::WA, StateCode::VIC],
            include_tgp: false,
        }
    }

    pub fn from_states(states: impl IntoIterator<Item = StateCode>, include_tgp: bool) -> Self {
        let mut set = BTreeSet::new();
        for s in states {
            set.insert(s);
        }
        Self {
            states: set.into_iter().collect(),
            include_tgp,
        }
    }

    pub fn with_tgp(mut self, include_tgp: bool) -> Self {
        self.include_tgp = include_tgp;
        self
    }

    pub fn parse(spec: &str, with_tgp: bool) -> Result<Self, ConfigError> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err(ConfigError::InvalidStateSelection(spec.to_string()));
        }

        match trimmed.to_ascii_uppercase().as_str() {
            "ALL" => return Ok(Self::all().with_tgp(with_tgp)),
            "LIVE" => return Ok(Self::live().with_tgp(with_tgp)),
            "DAILY" => return Ok(Self::daily().with_tgp(with_tgp)),
            _ => {}
        }

        let mut set = BTreeSet::new();
        let mut include_tgp = with_tgp;

        for part in trimmed.split(',') {
            let token = part.trim();
            if token.is_empty() {
                return Err(ConfigError::InvalidStateSelection(spec.to_string()));
            }
            match token.to_ascii_uppercase().as_str() {
                "ALL" => set.extend(StateCode::ALL),
                "LIVE" => set.extend([
                    StateCode::NSW,
                    StateCode::TAS,
                    StateCode::QLD,
                    StateCode::SA,
                    StateCode::NT,
                ]),
                "DAILY" => set.extend([StateCode::WA, StateCode::VIC]),
                "TGP" => include_tgp = true,
                _ => {
                    let state = StateCode::from_str(token)
                        .map_err(|_| ConfigError::InvalidStateSelection(spec.to_string()))?;
                    set.insert(state);
                }
            }
        }

        if set.is_empty() && !include_tgp {
            return Err(ConfigError::InvalidStateSelection(spec.to_string()));
        }

        Ok(Self {
            states: set.into_iter().collect(),
            include_tgp,
        })
    }

    pub fn states(&self) -> &[StateCode] {
        &self.states
    }

    pub fn contains(&self, state: StateCode) -> bool {
        self.states.contains(&state)
    }
}

fn redact_opt(val: &Option<String>) -> &'static str {
    match val {
        Some(s) if !s.is_empty() => "[REDACTED]",
        _ => "<unset>",
    }
}

fn env_opt_from<F>(lookup: &F, name: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_opt_any_from<F>(lookup: &F, names: &[&str]) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    names.iter().find_map(|name| env_opt_from(lookup, name))
}

fn env_or_any_from<F>(lookup: &F, names: &[&str], default: &str) -> String
where
    F: Fn(&str) -> Option<String>,
{
    env_opt_any_from(lookup, names).unwrap_or_else(|| default.to_string())
}

fn env_u64_or_from<F>(lookup: &F, name: &str, default: u64) -> u64
where
    F: Fn(&str) -> Option<String>,
{
    env_opt_from(lookup, name)
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_usize_or_from<F>(lookup: &F, name: &str, default: usize) -> usize
where
    F: Fn(&str) -> Option<String>,
{
    env_opt_from(lookup, name)
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(default)
}

fn resolve_tgp_url_from<F>(lookup: &F, default: &str) -> String
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(explicit) = env_opt_any_from(lookup, &["AU_FUEL_TGP_URL", "TGP_URL"]) {
        return explicit;
    }

    if let Some(base) = env_opt_from(lookup, "TGP_BASE_URL") {
        if let Ok(parsed) = url::Url::parse(&base) {
            if parsed.path().is_empty() || parsed.path() == "/" {
                return format!(
                    "{}/pricing/terminal-gate-prices",
                    base.trim_end_matches('/')
                );
            }
        }
        return base;
    }

    default.to_string()
}

#[derive(Clone)]
pub struct NswTasConfig {
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
    pub base_url: String,
}

impl Default for NswTasConfig {
    fn default() -> Self {
        Self {
            api_key: None,
            api_secret: None,
            base_url: "https://api.onegov.nsw.gov.au".to_string(),
        }
    }
}

impl fmt::Debug for NswTasConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NswTasConfig")
            .field("api_key", &redact_opt(&self.api_key))
            .field("api_secret", &redact_opt(&self.api_secret))
            .field("base_url", &self.base_url)
            .finish()
    }
}

#[derive(Clone)]
pub struct VicConfig {
    pub consumer_id: Option<String>,
    pub user_agent: String,
    pub base_url: String,
    pub min_interval_ms: u64,
}

impl Default for VicConfig {
    fn default() -> Self {
        Self {
            consumer_id: None,
            user_agent: "au-fuel-archive/0.1".to_string(),
            base_url: "https://api.fuel.service.vic.gov.au/open-data/v1".to_string(),
            min_interval_ms: 6500,
        }
    }
}

impl fmt::Debug for VicConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VicConfig")
            .field("consumer_id", &redact_opt(&self.consumer_id))
            .field("user_agent", &self.user_agent)
            .field("base_url", &self.base_url)
            .field("min_interval_ms", &self.min_interval_ms)
            .finish()
    }
}

#[derive(Clone)]
pub struct FppDirectConfig {
    pub token: Option<String>,
    pub base_url: String,
    pub geo_region_id: u32,
}

impl FppDirectConfig {
    pub fn qld_default() -> Self {
        Self {
            token: None,
            base_url: "https://fppdirectapi-prod.fuelpricesqld.com.au".to_string(),
            geo_region_id: 1,
        }
    }

    pub fn sa_default() -> Self {
        Self {
            token: None,
            base_url: "https://fppdirectapi-prod.safuelpricinginformation.com.au".to_string(),
            geo_region_id: 4,
        }
    }
}

impl fmt::Debug for FppDirectConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FppDirectConfig")
            .field("token", &redact_opt(&self.token))
            .field("base_url", &self.base_url)
            .field("geo_region_id", &self.geo_region_id)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct WaConfig {
    pub user_agent: String,
    pub base_url: String,
    pub day: String,
}

impl Default for WaConfig {
    fn default() -> Self {
        Self {
            user_agent: "Mozilla/5.0 (compatible; au-fuel-archive/0.1)".to_string(),
            base_url: "https://www.fuelwatch.wa.gov.au/fuelwatch/fuelWatchRSS".to_string(),
            day: "today".to_string(),
        }
    }
}

#[derive(Clone)]
pub struct NtConfig {
    pub username: Option<String>,
    pub token: Option<String>,
    pub base_url: String,
    pub chunk_size: usize,
    pub chunk_delay_ms: u64,
}

impl Default for NtConfig {
    fn default() -> Self {
        Self {
            username: None,
            token: None,
            base_url: "https://myfuelnt.nt.gov.au".to_string(),
            chunk_size: 10,
            chunk_delay_ms: 200,
        }
    }
}

impl fmt::Debug for NtConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NtConfig")
            .field("username", &self.username)
            .field("token", &redact_opt(&self.token))
            .field("base_url", &self.base_url)
            .field("chunk_size", &self.chunk_size)
            .field("chunk_delay_ms", &self.chunk_delay_ms)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct TgpConfig {
    pub url: String,
    pub user_agent: String,
}

impl Default for TgpConfig {
    fn default() -> Self {
        Self {
            url: "https://aip.com.au/pricing/terminal-gate-prices".to_string(),
            user_agent: "au-fuel-archive/0.1".to_string(),
        }
    }
}

#[derive(Clone)]
pub struct HuggingFaceConfig {
    pub repo: String,
    pub token: Option<String>,
    pub base_url: String,
}

impl Default for HuggingFaceConfig {
    fn default() -> Self {
        Self {
            repo: "au-fuel-archive/au-fuel-prices".to_string(),
            token: None,
            base_url: "https://huggingface.co".to_string(),
        }
    }
}

impl fmt::Debug for HuggingFaceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HuggingFaceConfig")
            .field("repo", &self.repo)
            .field("token", &redact_opt(&self.token))
            .field("base_url", &self.base_url)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub nsw_tas: NswTasConfig,
    pub vic: VicConfig,
    pub qld: FppDirectConfig,
    pub sa: FppDirectConfig,
    pub wa: WaConfig,
    pub nt: NtConfig,
    pub tgp: TgpConfig,
    pub hf: HuggingFaceConfig,
    pub http_connect_timeout: Duration,
    pub http_request_timeout: Duration,
    pub adapter_timeout: Duration,
    pub max_concurrency: usize,
    pub rate_limit_backoff: Duration,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            nsw_tas: NswTasConfig::default(),
            vic: VicConfig::default(),
            qld: FppDirectConfig::qld_default(),
            sa: FppDirectConfig::sa_default(),
            wa: WaConfig::default(),
            nt: NtConfig::default(),
            tgp: TgpConfig::default(),
            hf: HuggingFaceConfig::default(),
            http_connect_timeout: Duration::from_secs(10),
            http_request_timeout: Duration::from_secs(30),
            adapter_timeout: Duration::from_secs(120),
            max_concurrency: 8,
            rate_limit_backoff: Duration::from_secs(65),
        }
    }
}

impl AppConfig {
    pub fn from_env() -> Self {
        Self::from_lookup(|name| env::var(name).ok())
    }

    pub fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut cfg = Self::default();

        cfg.nsw_tas.api_key = env_opt_any_from(&lookup, &["NSW_FUEL_API_KEY", "NSW_API_KEY"]);
        cfg.nsw_tas.api_secret =
            env_opt_any_from(&lookup, &["NSW_FUEL_API_SECRET", "NSW_API_SECRET"]);
        cfg.nsw_tas.base_url = env_or_any_from(
            &lookup,
            &["AU_FUEL_NSW_BASE_URL", "NSW_FUEL_BASE_URL", "NSW_BASE_URL"],
            &cfg.nsw_tas.base_url,
        );

        cfg.vic.consumer_id =
            env_opt_any_from(&lookup, &["VIC_CONSUMER_ID", "VIC_FUEL_CONSUMER_ID"]);
        cfg.vic.user_agent = env_or_any_from(&lookup, &["VIC_USER_AGENT"], &cfg.vic.user_agent);
        cfg.vic.base_url = env_or_any_from(
            &lookup,
            &["AU_FUEL_VIC_BASE_URL", "VIC_BASE_URL"],
            &cfg.vic.base_url,
        );
        cfg.vic.min_interval_ms =
            env_u64_or_from(&lookup, "VIC_MIN_INTERVAL_MS", cfg.vic.min_interval_ms);

        cfg.qld.token = env_opt_any_from(&lookup, &["QLD_FUEL_TOKEN", "QLD_SUBSCRIBER_TOKEN"]);
        cfg.qld.base_url = env_or_any_from(
            &lookup,
            &["AU_FUEL_QLD_BASE_URL", "QLD_BASE_URL"],
            &cfg.qld.base_url,
        );

        cfg.sa.token = env_opt_any_from(&lookup, &["SA_FUEL_TOKEN", "SA_SUBSCRIBER_TOKEN"]);
        cfg.sa.base_url = env_or_any_from(
            &lookup,
            &["AU_FUEL_SA_BASE_URL", "SA_BASE_URL"],
            &cfg.sa.base_url,
        );

        cfg.wa.user_agent = env_or_any_from(&lookup, &["WA_USER_AGENT"], &cfg.wa.user_agent);
        cfg.wa.base_url = env_or_any_from(
            &lookup,
            &["AU_FUEL_WA_BASE_URL", "WA_BASE_URL"],
            &cfg.wa.base_url,
        );
        cfg.wa.day = env_or_any_from(&lookup, &["WA_DAY"], &cfg.wa.day);

        cfg.nt.username = env_opt_from(&lookup, "NT_USERNAME");
        cfg.nt.token = env_opt_any_from(&lookup, &["NT_TOKEN", "NT_PASSWORD"]);
        cfg.nt.base_url = env_or_any_from(
            &lookup,
            &["AU_FUEL_NT_BASE_URL", "NT_BASE_URL"],
            &cfg.nt.base_url,
        );
        cfg.nt.chunk_size = env_usize_or_from(&lookup, "NT_CHUNK_SIZE", cfg.nt.chunk_size).max(1);
        cfg.nt.chunk_delay_ms =
            env_u64_or_from(&lookup, "NT_CHUNK_DELAY_MS", cfg.nt.chunk_delay_ms);

        cfg.tgp.url = resolve_tgp_url_from(&lookup, &cfg.tgp.url);
        cfg.tgp.user_agent = env_or_any_from(&lookup, &["TGP_USER_AGENT"], &cfg.tgp.user_agent);

        cfg.hf.repo = env_or_any_from(&lookup, &["HF_REPO", "HF_DATASET_REPO"], &cfg.hf.repo);
        cfg.hf.token = env_opt_from(&lookup, "HF_TOKEN");
        cfg.hf.base_url = env_or_any_from(
            &lookup,
            &["AU_FUEL_HF_BASE_URL", "HF_BASE_URL"],
            &cfg.hf.base_url,
        );

        cfg.http_connect_timeout = Duration::from_secs(env_u64_or_from(
            &lookup,
            "AU_FUEL_CONNECT_TIMEOUT_SECS",
            cfg.http_connect_timeout.as_secs(),
        ));
        cfg.http_request_timeout = Duration::from_secs(env_u64_or_from(
            &lookup,
            "AU_FUEL_REQUEST_TIMEOUT_SECS",
            cfg.http_request_timeout.as_secs(),
        ));
        cfg.adapter_timeout = Duration::from_secs(env_u64_or_from(
            &lookup,
            "AU_FUEL_ADAPTER_TIMEOUT_SECS",
            cfg.adapter_timeout.as_secs(),
        ));
        cfg.max_concurrency =
            env_usize_or_from(&lookup, "AU_FUEL_MAX_CONCURRENCY", cfg.max_concurrency).max(1);
        cfg.rate_limit_backoff = Duration::from_secs(env_u64_or_from(
            &lookup,
            "AU_FUEL_RATE_LIMIT_BACKOFF_SECS",
            cfg.rate_limit_backoff.as_secs(),
        ));

        cfg
    }

    pub fn with_adapter_timeout(mut self, timeout: Duration) -> Self {
        self.adapter_timeout = timeout;
        self
    }

    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency.max(1);
        self
    }

    pub fn build_http_client(&self) -> Result<reqwest::Client, reqwest::Error> {
        reqwest::Client::builder()
            .connect_timeout(self.http_connect_timeout)
            .timeout(self.http_request_timeout)
            .gzip(true)
            .build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_selection_parses_presets_and_lists() {
        let all = StateSelection::parse("ALL", false).unwrap();
        assert_eq!(all.states(), StateCode::all());
        assert!(!all.include_tgp);

        let live = StateSelection::parse("live", true).unwrap();
        assert_eq!(
            live.states(),
            &[
                StateCode::NSW,
                StateCode::TAS,
                StateCode::QLD,
                StateCode::SA,
                StateCode::NT
            ]
        );
        assert!(live.include_tgp);

        let daily = StateSelection::parse("DAILY", true).unwrap();
        assert_eq!(daily.states(), &[StateCode::WA, StateCode::VIC]);
        assert!(daily.include_tgp);

        let smoke = StateSelection::parse("wa, tgp", false).unwrap();
        assert_eq!(smoke.states(), &[StateCode::WA]);
        assert!(smoke.include_tgp);

        let tgp_only = StateSelection::parse("TGP", false).unwrap();
        assert!(tgp_only.states().is_empty());
        assert!(tgp_only.include_tgp);

        let daily_tgp = StateSelection::parse("DAILY,TGP", false).unwrap();
        assert!(daily_tgp.contains(StateCode::WA));
        assert!(daily_tgp.contains(StateCode::VIC));
        assert_eq!(daily_tgp.states().len(), 2);
        assert!(daily_tgp.include_tgp);

        let live_tgp = StateSelection::parse("live,tgp", false).unwrap();
        assert_eq!(
            live_tgp.states(),
            &[
                StateCode::NSW,
                StateCode::TAS,
                StateCode::QLD,
                StateCode::SA,
                StateCode::NT
            ]
        );
        assert!(live_tgp.include_tgp);

        let all_tgp = StateSelection::parse("ALL, TGP", false).unwrap();
        assert_eq!(all_tgp.states(), StateCode::all());
        assert!(all_tgp.include_tgp);

        assert!(StateSelection::parse("", false).is_err());
        assert!(StateSelection::parse("NSW,", false).is_err());
        assert!(StateSelection::parse(",TGP", false).is_err());
        assert!(StateSelection::parse("ACT", false).is_err());
    }

    #[test]
    fn debug_redacts_all_secrets() {
        let mut cfg = AppConfig::default();
        cfg.nsw_tas.api_key = Some("super-secret-nsw-key".to_string());
        cfg.nsw_tas.api_secret = Some("super-secret-nsw-secret".to_string());
        cfg.vic.consumer_id = Some("super-secret-vic-id".to_string());
        cfg.qld.token = Some("super-secret-qld-token".to_string());
        cfg.sa.token = Some("super-secret-sa-token".to_string());
        cfg.nt.token = Some("super-secret-nt-token".to_string());
        cfg.hf.token = Some("super-secret-hf-token".to_string());

        let dbg = format!("{cfg:?}");
        for secret in [
            "super-secret-nsw-key",
            "super-secret-nsw-secret",
            "super-secret-vic-id",
            "super-secret-qld-token",
            "super-secret-sa-token",
            "super-secret-nt-token",
            "super-secret-hf-token",
        ] {
            assert!(!dbg.contains(secret), "secret leaked in Debug output");
        }
        assert!(dbg.contains("[REDACTED]"));
        assert!(cfg.build_http_client().is_ok());
    }

    #[test]
    fn from_lookup_supports_env_aliases_and_precedence() {
        use std::collections::HashMap;

        let mut aliases: HashMap<&str, &str> = HashMap::new();
        aliases.insert("NSW_API_KEY", "nsw-alias-key");
        aliases.insert("NSW_API_SECRET", "nsw-alias-secret");
        aliases.insert("NSW_BASE_URL", "http://127.0.0.1:8101");
        aliases.insert("VIC_FUEL_CONSUMER_ID", "vic-alias-id");
        aliases.insert("VIC_BASE_URL", "http://127.0.0.1:8102");
        aliases.insert("QLD_SUBSCRIBER_TOKEN", "qld-alias-token");
        aliases.insert("QLD_BASE_URL", "http://127.0.0.1:8103");
        aliases.insert("SA_SUBSCRIBER_TOKEN", "sa-alias-token");
        aliases.insert("SA_BASE_URL", "http://127.0.0.1:8104");
        aliases.insert("WA_BASE_URL", "http://127.0.0.1:8105");
        aliases.insert("NT_USERNAME", "nt-user");
        aliases.insert("NT_PASSWORD", "nt-alias-pass");
        aliases.insert("NT_BASE_URL", "http://127.0.0.1:8106");
        aliases.insert("TGP_BASE_URL", "http://127.0.0.1:8107/");
        aliases.insert("HF_DATASET_REPO", "org/fuel-repo");
        aliases.insert("HF_BASE_URL", "http://127.0.0.1:8108");

        let cfg = AppConfig::from_lookup(|k| aliases.get(k).map(|v| (*v).to_string()));
        assert_eq!(cfg.nsw_tas.api_key.as_deref(), Some("nsw-alias-key"));
        assert_eq!(cfg.nsw_tas.api_secret.as_deref(), Some("nsw-alias-secret"));
        assert_eq!(cfg.nsw_tas.base_url, "http://127.0.0.1:8101");
        assert_eq!(cfg.vic.consumer_id.as_deref(), Some("vic-alias-id"));
        assert_eq!(cfg.vic.base_url, "http://127.0.0.1:8102");
        assert_eq!(cfg.qld.token.as_deref(), Some("qld-alias-token"));
        assert_eq!(cfg.qld.base_url, "http://127.0.0.1:8103");
        assert_eq!(cfg.sa.token.as_deref(), Some("sa-alias-token"));
        assert_eq!(cfg.sa.base_url, "http://127.0.0.1:8104");
        assert_eq!(cfg.wa.base_url, "http://127.0.0.1:8105");
        assert_eq!(cfg.nt.username.as_deref(), Some("nt-user"));
        assert_eq!(cfg.nt.token.as_deref(), Some("nt-alias-pass"));
        assert_eq!(cfg.nt.base_url, "http://127.0.0.1:8106");
        assert_eq!(
            cfg.tgp.url,
            "http://127.0.0.1:8107/pricing/terminal-gate-prices"
        );
        assert_eq!(cfg.hf.repo, "org/fuel-repo");
        assert_eq!(cfg.hf.base_url, "http://127.0.0.1:8108");

        // Primary M1 & AU_FUEL_*_BASE_URL overrides take precedence over fallbacks
        aliases.insert("NSW_FUEL_API_KEY", "nsw-primary-key");
        aliases.insert("AU_FUEL_NSW_BASE_URL", "http://127.0.0.1:9101");
        aliases.insert("AU_FUEL_VIC_BASE_URL", "http://127.0.0.1:9102");
        aliases.insert("AU_FUEL_QLD_BASE_URL", "http://127.0.0.1:9103");
        aliases.insert("AU_FUEL_SA_BASE_URL", "http://127.0.0.1:9104");
        aliases.insert("AU_FUEL_WA_BASE_URL", "http://127.0.0.1:9105");
        aliases.insert("AU_FUEL_NT_BASE_URL", "http://127.0.0.1:9106");
        aliases.insert("AU_FUEL_HF_BASE_URL", "http://127.0.0.1:9108");
        aliases.insert("TGP_URL", "http://127.0.0.1:9107/custom-tgp");
        aliases.insert("HF_REPO", "primary/fuel-repo");

        let overridden = AppConfig::from_lookup(|k| aliases.get(k).map(|v| (*v).to_string()));
        assert_eq!(
            overridden.nsw_tas.api_key.as_deref(),
            Some("nsw-primary-key")
        );
        assert_eq!(overridden.nsw_tas.base_url, "http://127.0.0.1:9101");
        assert_eq!(overridden.vic.base_url, "http://127.0.0.1:9102");
        assert_eq!(overridden.qld.base_url, "http://127.0.0.1:9103");
        assert_eq!(overridden.sa.base_url, "http://127.0.0.1:9104");
        assert_eq!(overridden.wa.base_url, "http://127.0.0.1:9105");
        assert_eq!(overridden.nt.base_url, "http://127.0.0.1:9106");
        assert_eq!(overridden.hf.base_url, "http://127.0.0.1:9108");
        assert_eq!(overridden.tgp.url, "http://127.0.0.1:9107/custom-tgp");
        assert_eq!(overridden.hf.repo, "primary/fuel-repo");

        // AU_FUEL_TGP_URL overrides TGP_URL and is kept verbatim; non-root TGP_BASE_URL is kept verbatim
        aliases.insert("AU_FUEL_TGP_URL", "http://127.0.0.1:9999");
        let tgp_explicit = AppConfig::from_lookup(|k| aliases.get(k).map(|v| (*v).to_string()));
        assert_eq!(tgp_explicit.tgp.url, "http://127.0.0.1:9999");

        let mut base_with_path = HashMap::new();
        base_with_path.insert("TGP_BASE_URL", "http://127.0.0.1:8107/custom/path");
        let tgp_path = AppConfig::from_lookup(|k| base_with_path.get(k).map(|v| (*v).to_string()));
        assert_eq!(tgp_path.tgp.url, "http://127.0.0.1:8107/custom/path");
    }
}
