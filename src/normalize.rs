use std::sync::LazyLock;

use regex::Regex;
use sha2::{Digest, Sha256};

use crate::model::{CapitalCity, FuelType, StateCode};

static TRAIL_AUSTRALIA_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)[,\s]+australia[,\s.]*$").expect("valid regex"));

static ADDR_STATE_PC_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)^(?P<prefix>.+?)[,\s]+(?P<state>NSW|VIC|QLD|SA|WA|TAS|NT|ACT)[,\s]+(?P<pc>\d{4})$",
    )
    .expect("valid regex")
});

static ADDR_PC_ONLY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^(?P<prefix>.+?)[,\s]+(?P<pc>\d{4})$").expect("valid regex"));

static ACT_EXPLICIT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:\bACT[,\s]+\d{4}\b|\bACT\s*$)").expect("valid regex"));

static NSW_EXPLICIT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:\bNSW[,\s]+\d{4}\b|\bNSW\s*$)").expect("valid regex"));

static UNIT_LOT_ONLY_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:unit|lot|shop|suite|level|lvl|po\s*box)\s*\d+[a-z]?$")
        .expect("valid regex")
});

fn collapse_upper(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase()
}

pub fn normalize_fuel_type(raw: &str) -> Option<FuelType> {
    let norm = collapse_upper(raw);
    match norm.as_str() {
        "U91"
        | "ULP"
        | "UNLEADED"
        | "UNLEADED 91"
        | "REGULAR UNLEADED"
        | "REGULAR UNLEADED 91"
        | "UNLEADED PETROL"
        | "91"
        | "U91 UNLEADED" => Some(FuelType::U91),
        "E10" | "E10 UNLEADED" | "UNLEADED E10" | "ETHANOL 94" | "E10 ETHANOL" => {
            Some(FuelType::E10)
        }
        "P95"
        | "PULP"
        | "PULP 95"
        | "PULP95"
        | "PULP 95 RON"
        | "PULP 95/96 RON"
        | "PREMIUM 95"
        | "PREMIUM UNLEADED 95"
        | "UNLEADED 95"
        | "95" => Some(FuelType::P95),
        "P98"
        | "PULP 98"
        | "PULP98"
        | "PULP 98 RON"
        | "PREMIUM 98"
        | "PREMIUM UNLEADED 98"
        | "UNLEADED 98"
        | "98" => Some(FuelType::P98),
        "DL" | "DSL" | "DIESEL" | "STANDARD DIESEL" | "AUTOMOTIVE DIESEL" | "ADO" => {
            Some(FuelType::DL)
        }
        "PDSL" | "PDL" | "PREMIUM DIESEL" | "BRAND DIESEL" | "PREMIUM BRAND DIESEL" => {
            Some(FuelType::PDL)
        }
        "LPG" | "AUTOGAS" | "AUTO GAS" => Some(FuelType::LPG),
        "E85" | "ETHANOL 85" => Some(FuelType::E85),
        "ADBLUE" | "AD BLUE" => Some(FuelType::ADBLUE),
        _ => None,
    }
}

/// Formats canonical station ID as `"{STATE}:{native_id}"` with trimmed `native_id`.
/// Strips accidental duplicate `"{STATE}:"` prefix if already present for the same state.
pub fn format_station_id(state: StateCode, native_id: &str) -> String {
    let trimmed = native_id.trim();
    let prefix = format!("{}:", state.as_str());
    let clean = trimmed.strip_prefix(&prefix).unwrap_or(trimmed).trim();
    format!("{}:{}", state.as_str(), clean)
}

/// Deterministic 16-hex-char WA `native_id` from raw FuelWatch feed fields (before title-casing).
pub fn hash_wa_native_id(brand: &str, trading_name: &str, address: &str, location: &str) -> String {
    let mut hasher = Sha256::new();
    let key = format!(
        "{}|{}|{}|{}",
        brand.trim(),
        trading_name.trim(),
        address.trim(),
        location.trim()
    );
    hasher.update(key.as_bytes());
    let digest = hasher.finalize();
    digest[..8].iter().map(|b| format!("{b:02x}")).collect()
}

fn has_token(tokens: &[&str], target: &str) -> bool {
    tokens.contains(&target)
}

fn has_phrase(tokens: &[&str], phrase: &[&str]) -> bool {
    !phrase.is_empty() && tokens.windows(phrase.len()).any(|w| w == phrase)
}

pub fn normalize_brand(raw: &str) -> String {
    let key = raw
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();

    if key.is_empty()
        || matches!(
            key.as_str(),
            "independent"
                | "independant"
                | "unbranded"
                | "unknown"
                | "n/a"
                | "none"
                | "other"
                | "-"
        )
    {
        return "Independent".to_string();
    }

    let tokens: Vec<&str> = key
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .collect();

    if tokens.is_empty() {
        return "Independent".to_string();
    }

    if has_phrase(&tokens, &["eg", "ampol"])
        || has_phrase(&tokens, &["eg", "australia"])
        || has_phrase(&tokens, &["eg", "fuel"])
        || has_phrase(&tokens, &["caltex", "woolworths"])
        || has_token(&tokens, "woolworths")
        || has_phrase(&tokens, &["euro", "garages"])
        || has_token(&tokens, "eg")
    {
        return "EG Ampol".to_string();
    }

    if has_phrase(&tokens, &["reddy", "express"]) {
        return "Reddy Express".to_string();
    }
    if has_phrase(&tokens, &["coles", "express"]) {
        return "Coles Express".to_string();
    }
    if has_phrase(&tokens, &["7", "eleven"])
        || has_phrase(&tokens, &["7", "11"])
        || has_phrase(&tokens, &["seven", "eleven"])
        || has_token(&tokens, "7eleven")
    {
        return "7-Eleven".to_string();
    }
    if has_token(&tokens, "ampol") {
        return "Ampol".to_string();
    }
    if has_token(&tokens, "caltex") {
        return "Caltex".to_string();
    }
    if has_token(&tokens, "bp") {
        return "BP".to_string();
    }
    if has_token(&tokens, "shell") || has_phrase(&tokens, &["viva", "energy"]) {
        return "Shell".to_string();
    }
    if has_token(&tokens, "otr") || has_phrase(&tokens, &["on", "the", "run"]) {
        return "On the Run".to_string();
    }
    if has_phrase(&tokens, &["metro", "petroleum"])
        || has_phrase(&tokens, &["metro", "fuel"])
        || tokens == ["metro"]
    {
        return "Metro Petroleum".to_string();
    }
    if has_token(&tokens, "united") {
        return "United".to_string();
    }
    if tokens == ["liberty"]
        || has_phrase(&tokens, &["liberty", "oil"])
        || has_phrase(&tokens, &["liberty", "fuel"])
        || has_phrase(&tokens, &["liberty", "fuels"])
        || has_phrase(&tokens, &["liberty", "petroleum"])
        || has_phrase(&tokens, &["liberty", "convenience"])
        || has_phrase(&tokens, &["liberty", "express"])
    {
        return "Liberty".to_string();
    }
    if has_token(&tokens, "mobil") {
        return "Mobil".to_string();
    }
    if has_token(&tokens, "puma") {
        return "Puma Energy".to_string();
    }
    if has_token(&tokens, "costco") {
        return "Costco".to_string();
    }
    if has_token(&tokens, "vibe") {
        return "Vibe".to_string();
    }
    if has_token(&tokens, "burk") {
        return "Burk".to_string();
    }
    if has_token(&tokens, "matilda") {
        return "Matilda".to_string();
    }
    if tokens == ["pearl"] || has_phrase(&tokens, &["pearl", "energy"]) {
        return "Pearl Energy".to_string();
    }
    if has_token(&tokens, "speedway") {
        return "Speedway".to_string();
    }
    if has_token(&tokens, "atlas") {
        return "Atlas".to_string();
    }
    if has_token(&tokens, "enhance") {
        return "Enhance".to_string();
    }
    if has_token(&tokens, "apco") {
        return "APCO".to_string();
    }
    if has_phrase(&tokens, &["x", "convenience"]) {
        return "X Convenience".to_string();
    }
    if has_token(&tokens, "freedom") {
        return "Freedom Fuels".to_string();
    }
    if has_token(&tokens, "gull") {
        return "Gull".to_string();
    }
    if has_token(&tokens, "peak") {
        return "Peak".to_string();
    }

    "Independent".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParsedAddress {
    pub suburb: Option<String>,
    pub postcode: Option<String>,
    pub state_hint: Option<String>,
}

fn clean_alpha_lower(token: &str) -> String {
    token
        .chars()
        .filter(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_lowercase()
}

fn is_secondary_road_suffix(token: &str) -> bool {
    matches!(
        clean_alpha_lower(token).as_str(),
        "rd" | "road"
            | "ave"
            | "avenue"
            | "hwy"
            | "highway"
            | "dr"
            | "drive"
            | "pde"
            | "parade"
            | "tce"
            | "terrace"
            | "blvd"
            | "boulevard"
            | "fwy"
            | "freeway"
            | "mwy"
            | "motorway"
            | "ct"
            | "court"
            | "cl"
            | "close"
            | "mall"
            | "pl"
            | "place"
            | "cres"
            | "crescent"
            | "way"
            | "sq"
            | "square"
    )
}

fn is_street_type(token: &str) -> bool {
    let clean = clean_alpha_lower(token);

    matches!(
        clean.as_str(),
        "st" | "street"
            | "rd"
            | "road"
            | "ave"
            | "avenue"
            | "hwy"
            | "highway"
            | "dr"
            | "drive"
            | "pde"
            | "parade"
            | "ln"
            | "lane"
            | "ct"
            | "court"
            | "pl"
            | "place"
            | "cres"
            | "crescent"
            | "cr"
            | "blvd"
            | "boulevard"
            | "tce"
            | "terrace"
            | "way"
            | "cl"
            | "close"
            | "gr"
            | "grove"
            | "bypa"
            | "bypass"
            | "esp"
            | "esplanade"
            | "mwy"
            | "motorway"
            | "fwy"
            | "freeway"
            | "cct"
            | "circuit"
            | "walk"
            | "mall"
            | "sq"
            | "square"
            | "pkwy"
            | "parkway"
            | "rise"
            | "view"
            | "link"
            | "loop"
            | "pass"
            | "quay"
            | "trail"
            | "track"
            | "trl"
            | "trk"
    )
}

pub fn title_case_suburb(s: &str) -> String {
    fn cap_part(part: &str) -> String {
        let mut chars = part.chars();
        match chars.next() {
            None => String::new(),
            Some(first) => {
                let mut out = String::with_capacity(part.len());
                out.extend(first.to_uppercase());
                out.push_str(&chars.as_str().to_ascii_lowercase());
                out
            }
        }
    }

    s.split_whitespace()
        .map(|word| {
            if word.contains('\'') {
                word.split('\'').map(cap_part).collect::<Vec<_>>().join("'")
            } else if word.contains('-') {
                word.split('-').map(cap_part).collect::<Vec<_>>().join("-")
            } else {
                cap_part(word)
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn extract_suburb_from_no_comma(segment: &str) -> Option<String> {
    let tokens: Vec<&str> = segment.split_whitespace().collect();
    if tokens.is_empty() {
        return None;
    }

    let is_unit_prefix = |tok: &str| {
        matches!(
            clean_alpha_lower(tok).as_str(),
            "unit" | "lot" | "shop" | "suite" | "level" | "lvl" | "flat" | "apt"
        )
    };
    let has_digit = |tok: &str| tok.chars().any(|c| c.is_ascii_digit());

    let start_idx = if is_unit_prefix(tokens[0]) && tokens.get(1).is_some_and(|tok| has_digit(tok))
    {
        if tokens.get(2).is_some_and(|tok| has_digit(tok)) {
            4
        } else {
            3
        }
    } else if has_digit(tokens[0]) {
        2
    } else {
        1
    };

    if let Some(mut idx) = (start_idx..tokens.len()).find(|&i| is_street_type(tokens[i])) {
        // Advance past compound road suffixes (e.g. "High Street Rd") without
        // consuming suburb-initial "St" ("Main St St Kilda") or "Lane" ("Burns Bay Rd Lane Cove").
        while idx + 1 < tokens.len() && is_secondary_road_suffix(tokens[idx + 1]) {
            idx += 1;
        }
        if idx + 1 < tokens.len() {
            let candidate = tokens[idx + 1..].join(" ");
            if !candidate.is_empty() && !UNIT_LOT_ONLY_RE.is_match(&candidate) {
                return Some(title_case_suburb(&candidate));
            }
        }
        return None;
    }

    let has_digits = segment.chars().any(|c| c.is_ascii_digit());
    if !has_digits && (1..=3).contains(&tokens.len()) {
        return Some(title_case_suburb(segment));
    }

    None
}

fn extract_suburb_from_prefix(prefix: &str) -> Option<String> {
    let trimmed = prefix.trim_matches(|c: char| c == ',' || c.is_whitespace());
    if trimmed.is_empty() {
        return None;
    }

    if trimmed.contains(',') {
        let last_seg = trimmed
            .rsplit(',')
            .map(str::trim)
            .find(|seg| !seg.is_empty())?;
        let starts_with_digit = last_seg.chars().next().is_some_and(|c| c.is_ascii_digit());
        if !starts_with_digit && !UNIT_LOT_ONLY_RE.is_match(last_seg) {
            return Some(title_case_suburb(last_seg));
        }
        return extract_suburb_from_no_comma(last_seg);
    }

    extract_suburb_from_no_comma(trimmed)
}

pub fn parse_address(address: &str) -> ParsedAddress {
    let collapsed = address.split_whitespace().collect::<Vec<_>>().join(" ");
    let stripped = TRAIL_AUSTRALIA_RE
        .replace(&collapsed, "")
        .trim_end_matches(|c: char| c == ',' || c == '.' || c.is_whitespace())
        .to_string();

    if stripped.is_empty() {
        return ParsedAddress::default();
    }

    if let Some(caps) = ADDR_STATE_PC_RE.captures(&stripped) {
        let prefix = caps.name("prefix").map_or("", |m| m.as_str());
        let state_hint = caps.name("state").map(|m| m.as_str().to_ascii_uppercase());
        let postcode = caps.name("pc").map(|m| m.as_str().to_string());
        let suburb = extract_suburb_from_prefix(prefix);
        return ParsedAddress {
            suburb,
            postcode,
            state_hint,
        };
    }

    if let Some(caps) = ADDR_PC_ONLY_RE.captures(&stripped) {
        let pc = caps.name("pc").map_or("", |m| m.as_str());
        let prefix = caps.name("prefix").map_or("", |m| m.as_str());
        let valid_au_first = matches!(
            pc.as_bytes().first().copied(),
            Some(b'0' | b'2' | b'3' | b'4' | b'5' | b'6' | b'7')
        );
        let ends_with_marker = prefix.split_whitespace().last().is_some_and(|tok| {
            matches!(
                tok.to_ascii_lowercase().as_str(),
                "lot" | "unit" | "shop" | "suite" | "box"
            )
        });
        if valid_au_first && !ends_with_marker {
            return ParsedAddress {
                suburb: extract_suburb_from_prefix(prefix),
                postcode: Some(pc.to_string()),
                state_hint: None,
            };
        }
    }

    ParsedAddress::default()
}

pub fn is_act_address(address: &str, postcode: Option<&str>) -> bool {
    let collapsed = address.split_whitespace().collect::<Vec<_>>().join(" ");
    let cleaned = TRAIL_AUSTRALIA_RE
        .replace(&collapsed, "")
        .trim_end_matches(|c: char| c == ',' || c == '.' || c.is_whitespace())
        .to_string();

    if ACT_EXPLICIT_RE.is_match(&cleaned) {
        return true;
    }
    if NSW_EXPLICIT_RE.is_match(&cleaned) {
        return false;
    }

    let pc_owned;
    let pc_str = match postcode
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit()))
    {
        Some(p) => p,
        None => {
            pc_owned = parse_address(address).postcode;
            match pc_owned.as_deref() {
                Some(p) => p,
                None => return false,
            }
        }
    };

    if let Ok(pc) = pc_str.parse::<u16>() {
        matches!(pc, 2600..=2618 | 2900..=2920)
    } else {
        false
    }
}

pub fn validate_coords(lat: f64, lng: f64) -> Option<(f64, f64)> {
    if !lat.is_finite() || !lng.is_finite() || lat == 0.0 || lng == 0.0 {
        return None;
    }
    if (-45.0..=-9.0).contains(&lat) && (112.0..=155.0).contains(&lng) {
        Some((lat, lng))
    } else {
        None
    }
}

fn postcode_city(state: StateCode, pc: u16) -> Option<CapitalCity> {
    match state {
        StateCode::NSW => {
            if matches!(pc, 2000..=2234 | 2555..=2570 | 2745..=2770) {
                Some(CapitalCity::Sydney)
            } else {
                None
            }
        }
        StateCode::VIC => {
            if matches!(
                pc,
                3000..=3207
                    | 3335..=3338
                    | 3427..=3429
                    | 3750..=3799
                    | 3800..=3810
                    | 3910..=3944
                    | 3975..=3978
            ) {
                Some(CapitalCity::Melbourne)
            } else {
                None
            }
        }
        StateCode::QLD => {
            if matches!(pc, 4000..=4179 | 4205..=4207 | 4300..=4305 | 4500..=4519) {
                Some(CapitalCity::Brisbane)
            } else {
                None
            }
        }
        StateCode::WA => {
            if (6000..=6199).contains(&pc) {
                Some(CapitalCity::Perth)
            } else {
                None
            }
        }
        StateCode::SA => {
            if (5000..=5199).contains(&pc) {
                Some(CapitalCity::Adelaide)
            } else {
                None
            }
        }
        StateCode::TAS => {
            if matches!(pc, 7000..=7025 | 7050..=7055) {
                Some(CapitalCity::Hobart)
            } else {
                None
            }
        }
        StateCode::NT => {
            if (800..=839).contains(&pc) {
                Some(CapitalCity::Darwin)
            } else {
                None
            }
        }
    }
}

fn bbox_city(state: StateCode, lat: f64, lng: f64) -> Option<CapitalCity> {
    match state {
        StateCode::NSW => {
            if (-34.19..=-33.52).contains(&lat) && (150.60..=151.36).contains(&lng) {
                Some(CapitalCity::Sydney)
            } else {
                None
            }
        }
        StateCode::VIC => {
            if (-38.42..=-37.45).contains(&lat) && (144.50..=145.60).contains(&lng) {
                Some(CapitalCity::Melbourne)
            } else {
                None
            }
        }
        StateCode::QLD => {
            if (-27.84..=-27.00).contains(&lat) && (152.65..=153.35).contains(&lng) {
                Some(CapitalCity::Brisbane)
            } else {
                None
            }
        }
        StateCode::WA => {
            if (-32.46..=-31.45).contains(&lat) && (115.60..=116.25).contains(&lng) {
                Some(CapitalCity::Perth)
            } else {
                None
            }
        }
        StateCode::SA => {
            if (-35.32..=-34.55).contains(&lat) && (138.40..=138.85).contains(&lng) {
                Some(CapitalCity::Adelaide)
            } else {
                None
            }
        }
        StateCode::TAS => {
            if (-43.08..=-42.65).contains(&lat) && (147.15..=147.58).contains(&lng) {
                Some(CapitalCity::Hobart)
            } else {
                None
            }
        }
        StateCode::NT => {
            if (-12.65..=-12.30).contains(&lat) && (130.78..=131.15).contains(&lng) {
                Some(CapitalCity::Darwin)
            } else {
                None
            }
        }
    }
}

pub fn classify_capital_city(
    state: StateCode,
    postcode: Option<&str>,
    lat: Option<f64>,
    lng: Option<f64>,
    address: Option<&str>,
) -> Option<CapitalCity> {
    if state == StateCode::NSW {
        let is_act = match address {
            Some(addr) => is_act_address(addr, postcode),
            None => postcode
                .map(str::trim)
                .and_then(|p| p.parse::<u16>().ok())
                .is_some_and(|pc| matches!(pc, 2600..=2618 | 2900..=2920)),
        };
        if is_act {
            return None;
        }
    }

    let valid_postcode = |pc: &str| -> Option<String> {
        let trimmed = pc.trim();
        let valid_len = trimmed.len() == 4 || (state == StateCode::NT && trimmed.len() == 3);
        if valid_len && trimmed.chars().all(|c| c.is_ascii_digit()) {
            Some(trimmed.to_string())
        } else {
            None
        }
    };

    let effective_pc = postcode
        .and_then(valid_postcode)
        .or_else(|| address.and_then(|addr| parse_address(addr).postcode));

    if let Some(pc_str) = effective_pc {
        if let Some(pc_valid) = valid_postcode(&pc_str) {
            if let Ok(pc) = pc_valid.parse::<u16>() {
                return postcode_city(state, pc);
            }
        }
    }

    if let (Some(lat), Some(lng)) = (lat, lng) {
        if let Some((valid_lat, valid_lng)) = validate_coords(lat, lng) {
            return bbox_city(state, valid_lat, valid_lng);
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_fuel_type_covers_all_states_and_rejects_non_canonical() {
        let cases = [
            ("U91", Some(FuelType::U91)),
            ("ulp", Some(FuelType::U91)),
            ("Unleaded", Some(FuelType::U91)),
            ("Unleaded 91", Some(FuelType::U91)),
            ("Regular Unleaded", Some(FuelType::U91)),
            ("  regular\t unleaded  91 ", Some(FuelType::U91)),
            ("E10", Some(FuelType::E10)),
            ("e10 unleaded", Some(FuelType::E10)),
            ("Ethanol 94", Some(FuelType::E10)),
            ("P95", Some(FuelType::P95)),
            ("PULP", Some(FuelType::P95)),
            ("PULP 95", Some(FuelType::P95)),
            ("PULP 95/96 RON", Some(FuelType::P95)),
            ("Premium 95", Some(FuelType::P95)),
            ("Unleaded 95", Some(FuelType::P95)),
            ("P98", Some(FuelType::P98)),
            ("PULP 98", Some(FuelType::P98)),
            ("PULP 98 RON", Some(FuelType::P98)),
            ("Premium 98", Some(FuelType::P98)),
            ("Unleaded 98", Some(FuelType::P98)),
            ("DL", Some(FuelType::DL)),
            ("DSL", Some(FuelType::DL)),
            ("Diesel", Some(FuelType::DL)),
            ("PDSL", Some(FuelType::PDL)),
            ("PDL", Some(FuelType::PDL)),
            ("Premium Diesel", Some(FuelType::PDL)),
            ("Brand Diesel", Some(FuelType::PDL)),
            ("LPG", Some(FuelType::LPG)),
            ("Autogas", Some(FuelType::LPG)),
            ("E85", Some(FuelType::E85)),
            ("AdBlue", Some(FuelType::ADBLUE)),
            ("ADBLUE", Some(FuelType::ADBLUE)),
            ("B20", None),
            ("EV", None),
            ("H2", None),
            ("LNG", None),
            ("CNG", None),
            ("Opal", None),
            ("LAF", None),
            ("", None),
            ("   ", None),
        ];

        for (raw, expected) in cases {
            assert_eq!(normalize_fuel_type(raw), expected, "input: {raw:?}");
        }
    }

    #[test]
    fn format_station_id_and_hash_wa_native_id() {
        assert_eq!(format_station_id(StateCode::NSW, "1001"), "NSW:1001");
        assert_eq!(format_station_id(StateCode::QLD, " 42  "), "QLD:42");
        assert_eq!(format_station_id(StateCode::NSW, "NSW:1001"), "NSW:1001");

        let h1 = hash_wa_native_id(
            "7-Eleven",
            "7-Eleven Landsdale",
            "274 Gnangara Rd",
            "LANDSDALE",
        );
        let h2 = hash_wa_native_id(
            "7-Eleven ",
            "7-Eleven Landsdale",
            "274 Gnangara Rd",
            "LANDSDALE",
        );
        let h3 = hash_wa_native_id(
            "7-Eleven",
            "7-Eleven Landsdale",
            "275 Gnangara Rd",
            "LANDSDALE",
        );
        assert_eq!(h1.len(), 16);
        assert!(h1.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(h1, h2);
        assert_ne!(h1, h3);

        let station_id = format_station_id(StateCode::WA, &h1);
        assert!(station_id.starts_with("WA:"));
        assert_eq!(station_id.len(), 3 + 16);
    }

    #[test]
    fn normalize_brand_handles_compound_and_independent_brands() {
        let cases = [
            ("7 Eleven", "7-Eleven"),
            ("7-Eleven", "7-Eleven"),
            ("Ampol", "Ampol"),
            ("Caltex", "Caltex"),
            ("EG Ampol", "EG Ampol"),
            ("EG Fuel", "EG Ampol"),
            ("Caltex Woolworths", "EG Ampol"),
            ("Woolworths", "EG Ampol"),
            ("BP", "BP"),
            ("BP Express", "BP"),
            ("BP-Express", "BP"),
            ("BP/Express", "BP"),
            ("BPD", "Independent"),
            ("Shell", "Shell"),
            ("Coles Express", "Coles Express"),
            ("Shell Coles Express", "Coles Express"),
            ("Reddy Express", "Reddy Express"),
            ("Shell Reddy Express", "Reddy Express"),
            ("Ampol Foodary", "Ampol"),
            ("United Petroleum", "United"),
            ("Liberty", "Liberty"),
            ("Liberty Oil", "Liberty"),
            ("Mobil", "Mobil"),
            ("Metro", "Metro Petroleum"),
            ("OTR", "On the Run"),
            ("On the Run", "On the Run"),
            ("Puma", "Puma Energy"),
            ("Costco", "Costco"),
            ("Vibe", "Vibe"),
            ("Burk", "Burk"),
            ("Matilda", "Matilda"),
            ("Pearl Energy", "Pearl Energy"),
            ("Speedway", "Speedway"),
            ("Atlas", "Atlas"),
            ("Enhance", "Enhance"),
            ("", "Independent"),
            ("Independant", "Independent"),
            ("Unknown Servo", "Independent"),
            ("Shellharbour Fuels", "Independent"),
            ("Peakhurst Motors", "Independent"),
            ("Reunited", "Independent"),
            ("Reunited Petroleum", "Independent"),
            ("Mobile Fuel", "Independent"),
            ("Seagull Petrol", "Independent"),
            ("Liberty Grove Servo", "Independent"),
            ("Burke's Servo", "Independent"),
            ("Good Vibes Fuel", "Independent"),
            ("Pearl Beach Fuel", "Independent"),
            ("Atlasville", "Independent"),
        ];

        for (raw, expected) in cases {
            assert_eq!(normalize_brand(raw), expected, "brand: {raw:?}");
        }
    }

    #[test]
    fn parse_address_extracts_suburb_postcode_and_state_hint() {
        assert_eq!(
            parse_address("123 Main St, Melbourne VIC 3000"),
            ParsedAddress {
                suburb: Some("Melbourne".to_string()),
                postcode: Some("3000".to_string()),
                state_hint: Some("VIC".to_string()),
            }
        );

        assert_eq!(
            parse_address("45 George St Sydney NSW 2000"),
            ParsedAddress {
                suburb: Some("Sydney".to_string()),
                postcode: Some("2000".to_string()),
                state_hint: Some("NSW".to_string()),
            }
        );

        assert_eq!(
            parse_address("101 Northbourne Ave, Braddon ACT 2612"),
            ParsedAddress {
                suburb: Some("Braddon".to_string()),
                postcode: Some("2612".to_string()),
                state_hint: Some("ACT".to_string()),
            }
        );

        assert_eq!(
            parse_address("Unit 2, 14-16 Station Rd, Box Hill VIC 3128"),
            ParsedAddress {
                suburb: Some("Box Hill".to_string()),
                postcode: Some("3128".to_string()),
                state_hint: Some("VIC".to_string()),
            }
        );

        assert_eq!(
            parse_address("Shop 3/450 Princes Hwy, Noble Park North, VIC 3174"),
            ParsedAddress {
                suburb: Some("Noble Park North".to_string()),
                postcode: Some("3174".to_string()),
                state_hint: Some("VIC".to_string()),
            }
        );

        assert_eq!(
            parse_address("Lot 12 Hume Hwy, Goulburn NSW 2580  "),
            ParsedAddress {
                suburb: Some("Goulburn".to_string()),
                postcode: Some("2580".to_string()),
                state_hint: Some("NSW".to_string()),
            }
        );

        assert_eq!(
            parse_address("88 Main North Rd, Prospect SA 5082, Australia"),
            ParsedAddress {
                suburb: Some("Prospect".to_string()),
                postcode: Some("5082".to_string()),
                state_hint: Some("SA".to_string()),
            }
        );

        assert_eq!(
            parse_address("1501 Stuart Hwy, Katherine NT 0850"),
            ParsedAddress {
                suburb: Some("Katherine".to_string()),
                postcode: Some("0850".to_string()),
                state_hint: Some("NT".to_string()),
            }
        );

        assert_eq!(parse_address("274 Gnangara Rd"), ParsedAddress::default());
    }

    #[test]
    fn parse_address_handles_no_comma_suburb_street_type_collisions() {
        let cases = [
            (
                "100 Pacific Hwy St Leonards NSW 2065",
                "St Leonards",
                "2065",
                "NSW",
            ),
            ("100 Main St St Kilda VIC 3182", "St Kilda", "3182", "VIC"),
            (
                "100 Burns Bay Rd Lane Cove NSW 2066",
                "Lane Cove",
                "2066",
                "NSW",
            ),
            (
                "100 Main Rd Ocean Grove VIC 3226",
                "Ocean Grove",
                "3226",
                "VIC",
            ),
            (
                "100 Main Rd Golden Grove SA 5125",
                "Golden Grove",
                "5125",
                "SA",
            ),
            (
                "100 Main Rd Valley View SA 5093",
                "Valley View",
                "5093",
                "SA",
            ),
            ("100 View Rd Melbourne VIC 3000", "Melbourne", "3000", "VIC"),
            (
                "100 St Kilda Rd Melbourne VIC 3004",
                "Melbourne",
                "3004",
                "VIC",
            ),
            (
                "100 High Street Rd Glen Waverley VIC 3150",
                "Glen Waverley",
                "3150",
                "VIC",
            ),
            ("45 George St Sydney NSW 2000", "Sydney", "2000", "NSW"),
            ("Northbourne Ave Braddon ACT 2612", "Braddon", "2612", "ACT"),
            (
                "100 Valley View Cl Highbury SA 5089",
                "Highbury",
                "5089",
                "SA",
            ),
            (
                "100 High Street Mall Fremantle WA 6160",
                "Fremantle",
                "6160",
                "WA",
            ),
        ];

        for (addr, suburb, pc, state) in cases {
            assert_eq!(
                parse_address(addr),
                ParsedAddress {
                    suburb: Some(suburb.to_string()),
                    postcode: Some(pc.to_string()),
                    state_hint: Some(state.to_string()),
                },
                "address: {addr:?}"
            );
        }
    }

    #[test]
    fn is_act_address_distinguishes_act_and_queanbeyan() {
        assert!(is_act_address(
            "101 Northbourne Ave, Braddon ACT 2612",
            Some("2612")
        ));
        assert!(is_act_address(
            "100 Oaks Estate Rd, Oaks Estate, ACT, 2620",
            None
        ));
        assert!(is_act_address("101 Northbourne Ave Braddon ACT", None));
        assert!(is_act_address(
            "101 Northbourne Ave, Braddon, ACT, Australia",
            None
        ));
        assert!(is_act_address("Tuggeranong", Some("2900")));
        assert!(is_act_address("Fyshwick 2609", None));
        assert!(!is_act_address(
            "100 Crawford St, Queanbeyan NSW 2620",
            Some("2620")
        ));
        assert!(!is_act_address(
            "100 Crawford St, Queanbeyan NSW 2620",
            None
        ));
        assert!(!is_act_address("Jerrabomberra NSW 2619", Some("2619")));
        assert!(!is_act_address("Acton St, Sydney NSW 2000", Some("2000")));
        assert!(!is_act_address("Acton St, Sydney NSW 2000", None));
    }

    #[test]
    fn validate_coords_filters_zero_non_finite_and_foreign_coords() {
        assert_eq!(validate_coords(-33.87, 151.21), Some((-33.87, 151.21)));
        assert_eq!(validate_coords(-12.46, 130.84), Some((-12.46, 130.84)));
        assert_eq!(validate_coords(-42.88, 147.33), Some((-42.88, 147.33)));
        assert_eq!(validate_coords(-31.80, 115.85), Some((-31.80, 115.85)));

        assert_eq!(validate_coords(0.0, 0.0), None);
        assert_eq!(validate_coords(0.0, 151.0), None);
        assert_eq!(validate_coords(f64::NAN, 151.0), None);
        assert_eq!(validate_coords(f64::INFINITY, 151.0), None);
        assert_eq!(validate_coords(33.87, 151.21), None);
        assert_eq!(validate_coords(51.5, -0.1), None);
    }

    #[test]
    fn classify_capital_city_includes_metros_and_excludes_regional_centers() {
        // Positive matches for all 7 capital cities
        assert_eq!(
            classify_capital_city(
                StateCode::NSW,
                Some("2000"),
                Some(-33.87),
                Some(151.21),
                Some("Sydney NSW 2000")
            ),
            Some(CapitalCity::Sydney)
        );
        assert_eq!(
            classify_capital_city(
                StateCode::VIC,
                Some("3000"),
                None,
                None,
                Some("Melbourne VIC 3000")
            ),
            Some(CapitalCity::Melbourne)
        );
        assert_eq!(
            classify_capital_city(
                StateCode::QLD,
                Some("4000"),
                None,
                None,
                Some("Brisbane QLD 4000")
            ),
            Some(CapitalCity::Brisbane)
        );
        // WA FuelWatch has no postcode: uses geo bbox fallback
        assert_eq!(
            classify_capital_city(StateCode::WA, None, Some(-31.799), Some(115.847), None),
            Some(CapitalCity::Perth)
        );
        assert_eq!(
            classify_capital_city(StateCode::WA, None, Some(-32.45), Some(115.75), None),
            Some(CapitalCity::Perth)
        );
        assert_eq!(
            classify_capital_city(StateCode::SA, Some("5000"), None, None, None),
            Some(CapitalCity::Adelaide)
        );
        assert_eq!(
            classify_capital_city(StateCode::TAS, Some("7000"), None, None, None),
            Some(CapitalCity::Hobart)
        );
        assert_eq!(
            classify_capital_city(StateCode::TAS, Some("7050"), None, None, None),
            Some(CapitalCity::Hobart)
        );
        assert_eq!(
            classify_capital_city(StateCode::NT, Some("0800"), None, None, None),
            Some(CapitalCity::Darwin)
        );
        assert_eq!(
            classify_capital_city(StateCode::NT, Some("0830"), None, None, None),
            Some(CapitalCity::Darwin)
        );
        assert_eq!(
            classify_capital_city(StateCode::NT, Some("0839"), None, None, None),
            Some(CapitalCity::Darwin)
        );
        assert_eq!(
            classify_capital_city(StateCode::NT, Some("800"), None, None, None),
            Some(CapitalCity::Darwin)
        );

        // Negative regional & ACT exclusions
        let exclusions = [
            (
                StateCode::NSW,
                Some("2300"),
                Some(-32.93),
                Some(151.78),
                Some("Newcastle NSW 2300"),
            ),
            (
                StateCode::NSW,
                Some("2500"),
                Some(-34.42),
                Some(150.89),
                Some("Wollongong NSW 2500"),
            ),
            (
                StateCode::NSW,
                Some("2250"),
                Some(-33.43),
                Some(151.34),
                Some("Gosford NSW 2250"),
            ),
            (
                StateCode::NSW,
                Some("2612"),
                Some(-35.27),
                Some(149.13),
                Some("101 Northbourne Ave, Braddon ACT 2612"),
            ),
            (
                StateCode::NSW,
                Some("2620"),
                Some(-35.35),
                Some(149.23),
                Some("Queanbeyan NSW 2620"),
            ),
            // Even if coordinates somehow overlapped, postcode 3220 is authoritative -> None
            (
                StateCode::VIC,
                Some("3220"),
                Some(-38.15),
                Some(144.60),
                Some("Geelong VIC 3220"),
            ),
            // Omitted or non-numeric postcode param falls back to parsed address postcode before bbox
            (
                StateCode::VIC,
                None,
                Some(-38.26),
                Some(144.52),
                Some("100 Main Rd, Ocean Grove VIC 3226"),
            ),
            (
                StateCode::VIC,
                Some("N/A"),
                Some(-38.26),
                Some(144.52),
                Some("100 Main Rd, Ocean Grove VIC 3226"),
            ),
            (
                StateCode::VIC,
                Some("3350"),
                None,
                None,
                Some("Ballarat VIC 3350"),
            ),
            (
                StateCode::QLD,
                Some("4217"),
                None,
                None,
                Some("Gold Coast QLD 4217"),
            ),
            (
                StateCode::QLD,
                None,
                Some(-27.86),
                Some(153.31),
                Some("Coomera"),
            ),
            (
                StateCode::QLD,
                Some("4558"),
                None,
                None,
                Some("Maroochydore QLD 4558"),
            ),
            (
                StateCode::QLD,
                Some("4810"),
                None,
                None,
                Some("Townsville QLD 4810"),
            ),
            (StateCode::WA, None, Some(-32.53), Some(115.72), None), // Mandurah
            (StateCode::WA, None, Some(-33.33), Some(115.64), None), // Bunbury
            (StateCode::WA, None, Some(-28.77), Some(114.61), None), // Geraldton
            (StateCode::SA, Some("5290"), None, None, None),         // Mount Gambier
            (StateCode::TAS, Some("7250"), None, None, None),        // Launceston
            (StateCode::NT, Some("0850"), None, None, None),         // Katherine
            (StateCode::NT, Some("0870"), None, None, None),         // Alice Springs
            (StateCode::NT, Some("0886"), None, None, None),         // Jabiru
            (StateCode::NT, Some("870"), None, None, None),          // Unpadded Alice Springs
        ];

        for (state, pc, lat, lng, addr) in exclusions {
            assert_eq!(
                classify_capital_city(state, pc, lat, lng, addr),
                None,
                "expected None for state={state} pc={pc:?} lat={lat:?} lng={lng:?} addr={addr:?}"
            );
        }
    }
}
