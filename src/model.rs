use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ModelError {
    #[error("invalid state code: {0:?}")]
    InvalidStateCode(String),
    #[error("invalid fuel type: {0:?}")]
    InvalidFuelType(String),
    #[error("invalid capital city: {0:?}")]
    InvalidCapitalCity(String),
}

mod serde_rfc3339_secs {
    use super::*;

    pub fn serialize<S>(dt: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let formatted = dt.to_rfc3339_opts(SecondsFormat::Secs, true);
        serializer.serialize_str(&formatted)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
    where
        D: Deserializer<'de>,
    {
        DateTime::<Utc>::deserialize(deserializer)
    }
}

mod serde_rfc3339_secs_opt {
    use super::*;

    pub fn serialize<S>(dt: &Option<DateTime<Utc>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match dt {
            Some(dt) => {
                let formatted = dt.to_rfc3339_opts(SecondsFormat::Secs, true);
                serializer.serialize_some(&formatted)
            }
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<DateTime<Utc>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<DateTime<Utc>>::deserialize(deserializer)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum StateCode {
    NSW,
    TAS,
    VIC,
    QLD,
    WA,
    SA,
    NT,
}

impl StateCode {
    pub const ALL: [StateCode; 7] = [
        Self::NSW,
        Self::TAS,
        Self::VIC,
        Self::QLD,
        Self::WA,
        Self::SA,
        Self::NT,
    ];

    pub const fn all() -> &'static [StateCode] {
        &Self::ALL
    }

    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::NSW => "NSW",
            Self::TAS => "TAS",
            Self::VIC => "VIC",
            Self::QLD => "QLD",
            Self::WA => "WA",
            Self::SA => "SA",
            Self::NT => "NT",
        }
    }

    pub const fn is_live_state(&self) -> bool {
        matches!(
            self,
            Self::NSW | Self::TAS | Self::QLD | Self::SA | Self::NT
        )
    }
}

impl fmt::Display for StateCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StateCode {
    type Err = ModelError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_uppercase().as_str() {
            "NSW" => Ok(Self::NSW),
            "TAS" => Ok(Self::TAS),
            "VIC" => Ok(Self::VIC),
            "QLD" => Ok(Self::QLD),
            "WA" => Ok(Self::WA),
            "SA" => Ok(Self::SA),
            "NT" => Ok(Self::NT),
            _ => Err(ModelError::InvalidStateCode(s.to_string())),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum FuelType {
    U91,
    E10,
    P95,
    P98,
    DL,
    PDL,
    LPG,
    E85,
    ADBLUE,
}

impl FuelType {
    pub const ALL: [FuelType; 9] = [
        Self::U91,
        Self::E10,
        Self::P95,
        Self::P98,
        Self::DL,
        Self::PDL,
        Self::LPG,
        Self::E85,
        Self::ADBLUE,
    ];

    pub const DASHBOARD_FUELS: [FuelType; 3] = [Self::U91, Self::E10, Self::DL];

    pub const fn all() -> &'static [FuelType] {
        &Self::ALL
    }

    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::U91 => "U91",
            Self::E10 => "E10",
            Self::P95 => "P95",
            Self::P98 => "P98",
            Self::DL => "DL",
            Self::PDL => "PDL",
            Self::LPG => "LPG",
            Self::E85 => "E85",
            Self::ADBLUE => "ADBLUE",
        }
    }
}

impl fmt::Display for FuelType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FuelType {
    type Err = ModelError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        crate::normalize::normalize_fuel_type(s)
            .ok_or_else(|| ModelError::InvalidFuelType(s.to_string()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CapitalCity {
    Sydney,
    Melbourne,
    Brisbane,
    Perth,
    Adelaide,
    Hobart,
    Darwin,
}

impl CapitalCity {
    pub const ALL: [CapitalCity; 7] = [
        Self::Sydney,
        Self::Melbourne,
        Self::Brisbane,
        Self::Perth,
        Self::Adelaide,
        Self::Hobart,
        Self::Darwin,
    ];

    pub const fn all() -> &'static [CapitalCity] {
        &Self::ALL
    }

    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Sydney => "Sydney",
            Self::Melbourne => "Melbourne",
            Self::Brisbane => "Brisbane",
            Self::Perth => "Perth",
            Self::Adelaide => "Adelaide",
            Self::Hobart => "Hobart",
            Self::Darwin => "Darwin",
        }
    }

    pub const fn slug(&self) -> &'static str {
        match self {
            Self::Sydney => "sydney",
            Self::Melbourne => "melbourne",
            Self::Brisbane => "brisbane",
            Self::Perth => "perth",
            Self::Adelaide => "adelaide",
            Self::Hobart => "hobart",
            Self::Darwin => "darwin",
        }
    }

    pub const fn state(&self) -> StateCode {
        match self {
            Self::Sydney => StateCode::NSW,
            Self::Melbourne => StateCode::VIC,
            Self::Brisbane => StateCode::QLD,
            Self::Perth => StateCode::WA,
            Self::Adelaide => StateCode::SA,
            Self::Hobart => StateCode::TAS,
            Self::Darwin => StateCode::NT,
        }
    }
}

impl fmt::Display for CapitalCity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CapitalCity {
    type Err = ModelError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sydney" => Ok(Self::Sydney),
            "melbourne" => Ok(Self::Melbourne),
            "brisbane" => Ok(Self::Brisbane),
            "perth" => Ok(Self::Perth),
            "adelaide" => Ok(Self::Adelaide),
            "hobart" => Ok(Self::Hobart),
            "darwin" => Ok(Self::Darwin),
            _ => Err(ModelError::InvalidCapitalCity(s.to_string())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StationRecord {
    pub station_id: String,
    pub state: StateCode,
    pub brand_normalized: String,
    pub brand_raw: String,
    pub name: String,
    pub address: String,
    pub suburb: Option<String>,
    pub postcode: Option<String>,
    pub lat: Option<f64>,
    pub lng: Option<f64>,
    #[serde(with = "serde_rfc3339_secs")]
    pub first_seen_utc: DateTime<Utc>,
    #[serde(with = "serde_rfc3339_secs")]
    pub last_seen_utc: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawPriceRecord {
    pub station_id: String,
    pub state: StateCode,
    pub fuel_type: FuelType,
    pub price_cpl: f64,
    #[serde(with = "serde_rfc3339_secs")]
    pub recorded_at_utc: DateTime<Utc>,
    #[serde(with = "serde_rfc3339_secs_opt")]
    pub source_updated_at_utc: Option<DateTime<Utc>>,
}

impl RawPriceRecord {
    pub fn into_event(self) -> PriceEventRecord {
        PriceEventRecord {
            station_id: self.station_id,
            state: self.state,
            fuel_type: self.fuel_type,
            price_cpl: self.price_cpl,
            recorded_at_utc: self.recorded_at_utc,
            source_updated_at_utc: self.source_updated_at_utc,
        }
    }

    pub fn to_event(&self) -> PriceEventRecord {
        PriceEventRecord {
            station_id: self.station_id.clone(),
            state: self.state,
            fuel_type: self.fuel_type,
            price_cpl: self.price_cpl,
            recorded_at_utc: self.recorded_at_utc,
            source_updated_at_utc: self.source_updated_at_utc,
        }
    }

    pub fn to_latest_state(&self) -> LatestStateRecord {
        LatestStateRecord {
            station_id: self.station_id.clone(),
            state: self.state,
            fuel_type: self.fuel_type,
            price_cpl: self.price_cpl,
            source_updated_at_utc: self.source_updated_at_utc,
            last_seen_utc: self.recorded_at_utc,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriceEventRecord {
    pub station_id: String,
    pub state: StateCode,
    pub fuel_type: FuelType,
    pub price_cpl: f64,
    #[serde(with = "serde_rfc3339_secs")]
    pub recorded_at_utc: DateTime<Utc>,
    #[serde(with = "serde_rfc3339_secs_opt")]
    pub source_updated_at_utc: Option<DateTime<Utc>>,
}

impl From<RawPriceRecord> for PriceEventRecord {
    fn from(value: RawPriceRecord) -> Self {
        value.into_event()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LatestStateRecord {
    pub station_id: String,
    pub state: StateCode,
    pub fuel_type: FuelType,
    pub price_cpl: f64,
    #[serde(with = "serde_rfc3339_secs_opt")]
    pub source_updated_at_utc: Option<DateTime<Utc>>,
    #[serde(with = "serde_rfc3339_secs")]
    pub last_seen_utc: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TgpDailyRecord {
    pub date: NaiveDate,
    pub terminal_city: CapitalCity,
    pub fuel_type: FuelType,
    pub tgp_cpl: f64,
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RollupIndex {
    #[serde(with = "serde_rfc3339_secs")]
    pub generated_at_utc: DateTime<Utc>,
    pub dataset_url: String,
    pub fuels: Vec<FuelType>,
    pub cities: Vec<RollupCitySummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollupCitySummary {
    pub city: CapitalCity,
    pub slug: String,
    pub state: StateCode,
    pub file: String,
    pub latest_date: Option<NaiveDate>,
    pub days_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CityRollupFile {
    pub city: CapitalCity,
    pub slug: String,
    pub state: StateCode,
    #[serde(with = "serde_rfc3339_secs")]
    pub generated_at_utc: DateTime<Utc>,
    pub days: Vec<CityDailyRollup>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CityDailyRollup {
    pub date: NaiveDate,
    pub fuel_type: FuelType,
    pub median_cpl: f64,
    pub min_cpl: f64,
    pub max_cpl: f64,
    pub station_count: usize,
    pub tgp_cpl: Option<f64>,
    pub margin_median_cpl: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DailyRollupFile {
    #[serde(with = "serde_rfc3339_secs")]
    pub generated_at_utc: DateTime<Utc>,
    pub series: Vec<DailyRollupEntry>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DailyRollupEntry {
    pub city: CapitalCity,
    pub slug: String,
    pub state: StateCode,
    pub date: NaiveDate,
    pub fuel_type: FuelType,
    pub median_cpl: f64,
    pub min_cpl: f64,
    pub max_cpl: f64,
    pub station_count: usize,
    pub tgp_cpl: Option<f64>,
    pub margin_median_cpl: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverallStatus {
    Ok,
    Degraded,
    Error,
}

impl OverallStatus {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Degraded => "degraded",
            Self::Error => "error",
        }
    }
}

impl fmt::Display for OverallStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdapterHealth {
    Ok,
    Error,
    Skipped,
}

impl AdapterHealth {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Skipped => "skipped",
        }
    }
}

impl fmt::Display for AdapterHealth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunStatus {
    #[serde(with = "serde_rfc3339_secs")]
    pub generated_at_utc: DateTime<Utc>,
    pub overall_status: OverallStatus,
    pub adapters: BTreeMap<String, AdapterStatus>,
}

impl RunStatus {
    pub fn set_changed_events(&mut self, key: &str, changed_events: usize) {
        if let Some(entry) = self.adapters.get_mut(key) {
            entry.changed_events = changed_events;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdapterStatus {
    pub state: String,
    pub status: AdapterHealth,
    pub station_count: usize,
    pub price_count: usize,
    pub changed_events: usize,
    pub consecutive_failures: u32,
    #[serde(with = "serde_rfc3339_secs_opt")]
    pub last_success_utc: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn state_code_roundtrip_and_invalid() {
        let expected = [
            (StateCode::NSW, "NSW", true),
            (StateCode::TAS, "TAS", true),
            (StateCode::VIC, "VIC", false),
            (StateCode::QLD, "QLD", true),
            (StateCode::WA, "WA", false),
            (StateCode::SA, "SA", true),
            (StateCode::NT, "NT", true),
        ];

        assert_eq!(StateCode::all().len(), 7);
        for (variant, label, is_live) in expected {
            assert_eq!(variant.as_str(), label);
            assert_eq!(variant.to_string(), label);
            assert_eq!(variant.is_live_state(), is_live);
            assert_eq!(StateCode::from_str(label).unwrap(), variant);
            assert_eq!(
                StateCode::from_str(&format!("  {}  ", label.to_ascii_lowercase())).unwrap(),
                variant
            );
            let json = serde_json::to_string(&variant).unwrap();
            assert_eq!(json, format!("\"{label}\""));
            let back: StateCode = serde_json::from_str(&json).unwrap();
            assert_eq!(back, variant);
        }

        assert!(StateCode::from_str("ACT").is_err());
        assert!(StateCode::from_str("").is_err());
        assert!(StateCode::from_str("ZZZ").is_err());
    }

    #[test]
    fn fuel_type_roundtrip_and_invalid() {
        let expected = [
            (FuelType::U91, "U91"),
            (FuelType::E10, "E10"),
            (FuelType::P95, "P95"),
            (FuelType::P98, "P98"),
            (FuelType::DL, "DL"),
            (FuelType::PDL, "PDL"),
            (FuelType::LPG, "LPG"),
            (FuelType::E85, "E85"),
            (FuelType::ADBLUE, "ADBLUE"),
        ];

        assert_eq!(FuelType::all().len(), 9);
        assert_eq!(
            FuelType::DASHBOARD_FUELS,
            [FuelType::U91, FuelType::E10, FuelType::DL]
        );
        for (variant, label) in expected {
            assert_eq!(variant.as_str(), label);
            assert_eq!(variant.to_string(), label);
            assert_eq!(FuelType::from_str(label).unwrap(), variant);
            let json = serde_json::to_string(&variant).unwrap();
            assert_eq!(json, format!("\"{label}\""));
            let back: FuelType = serde_json::from_str(&json).unwrap();
            assert_eq!(back, variant);
        }

        assert!(FuelType::from_str("B20").is_err());
        assert!(FuelType::from_str("").is_err());
        assert!(FuelType::from_str("EV").is_err());
    }

    #[test]
    fn capital_city_roundtrip_slugs_and_states() {
        let expected = [
            (CapitalCity::Sydney, "Sydney", "sydney", StateCode::NSW),
            (
                CapitalCity::Melbourne,
                "Melbourne",
                "melbourne",
                StateCode::VIC,
            ),
            (
                CapitalCity::Brisbane,
                "Brisbane",
                "brisbane",
                StateCode::QLD,
            ),
            (CapitalCity::Perth, "Perth", "perth", StateCode::WA),
            (CapitalCity::Adelaide, "Adelaide", "adelaide", StateCode::SA),
            (CapitalCity::Hobart, "Hobart", "hobart", StateCode::TAS),
            (CapitalCity::Darwin, "Darwin", "darwin", StateCode::NT),
        ];

        assert_eq!(CapitalCity::all().len(), 7);
        for (city, name, slug, state) in expected {
            assert_eq!(city.as_str(), name);
            assert_eq!(city.to_string(), name);
            assert_eq!(city.slug(), slug);
            assert_eq!(city.state(), state);
            assert_eq!(CapitalCity::from_str(name).unwrap(), city);
            assert_eq!(CapitalCity::from_str(slug).unwrap(), city);
            let json = serde_json::to_string(&city).unwrap();
            assert_eq!(json, format!("\"{name}\""));
            let back: CapitalCity = serde_json::from_str(&json).unwrap();
            assert_eq!(back, city);
        }

        assert!(CapitalCity::from_str("Canberra").is_err());
        assert!(CapitalCity::from_str("").is_err());
    }

    #[test]
    fn rollup_serializes_null_tgp_and_margin_fields() {
        let dt = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
        let day = CityDailyRollup {
            date: NaiveDate::from_ymd_opt(2026, 12, 15).unwrap(),
            fuel_type: FuelType::E10,
            median_cpl: 185.5,
            min_cpl: 175.9,
            max_cpl: 199.9,
            station_count: 320,
            tgp_cpl: None,
            margin_median_cpl: None,
        };
        let value = serde_json::to_value(&day).unwrap();
        assert!(value.get("tgp_cpl").is_some());
        assert!(value.get("tgp_cpl").unwrap().is_null());
        assert!(value.get("margin_median_cpl").is_some());
        assert!(value.get("margin_median_cpl").unwrap().is_null());

        let daily_entry = DailyRollupEntry {
            city: CapitalCity::Sydney,
            slug: "sydney".to_string(),
            state: StateCode::NSW,
            date: NaiveDate::from_ymd_opt(2026, 12, 15).unwrap(),
            fuel_type: FuelType::E10,
            median_cpl: 185.5,
            min_cpl: 175.9,
            max_cpl: 199.9,
            station_count: 320,
            tgp_cpl: None,
            margin_median_cpl: None,
        };
        let daily_file = DailyRollupFile {
            generated_at_utc: dt,
            series: vec![daily_entry],
        };
        let daily_val = serde_json::to_value(&daily_file).unwrap();
        assert_eq!(daily_val["generated_at_utc"], "2026-12-15T07:00:00Z");
        assert!(daily_val["series"][0]["tgp_cpl"].is_null());
        assert!(daily_val["series"][0]["margin_median_cpl"].is_null());
    }

    #[test]
    fn run_status_json_contract_and_timestamp_format() {
        let dt = Utc.with_ymd_and_hms(2026, 12, 15, 7, 0, 0).unwrap();
        let mut adapters = BTreeMap::new();
        adapters.insert(
            "NSW".to_string(),
            AdapterStatus {
                state: "NSW".to_string(),
                status: AdapterHealth::Ok,
                station_count: 2100,
                price_count: 6400,
                changed_events: 120,
                consecutive_failures: 0,
                last_success_utc: Some(dt),
                last_error: None,
            },
        );
        let mut status = RunStatus {
            generated_at_utc: dt,
            overall_status: OverallStatus::Ok,
            adapters,
        };
        status.set_changed_events("NSW", 125);
        assert_eq!(status.adapters["NSW"].changed_events, 125);

        let val = serde_json::to_value(&status).unwrap();
        assert_eq!(val["generated_at_utc"], "2026-12-15T07:00:00Z");
        assert_eq!(val["overall_status"], "ok");
        assert_eq!(val["adapters"]["NSW"]["status"], "ok");
        assert_eq!(
            val["adapters"]["NSW"]["last_success_utc"],
            "2026-12-15T07:00:00Z"
        );
        assert!(val["adapters"]["NSW"]["last_error"].is_null());
    }
}
