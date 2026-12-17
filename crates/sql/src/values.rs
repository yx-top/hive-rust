use super::Value;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Decimal {
    pub unscaled: i128,
    pub scale: u8,
}

impl Decimal {
    /// Hive's unsuffixed, non-exponent numeric literals normalize trailing zeros.
    pub fn literal(text: &str) -> Option<Self> {
        let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        if whole.is_empty() && fraction.is_empty()
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let integer_digits = whole.trim_start_matches('0').len();
        if integer_digits > 38 {
            return None;
        }
        let scale = fraction.trim_end_matches('0').len();
        if integer_digits + scale > 38 {
            return None;
        }
        let scale = scale as u8;
        let mut result = Self::parse(text, 38, scale)?;
        while result.scale > 0 && result.unscaled % 10 == 0 {
            result.unscaled /= 10;
            result.scale -= 1;
        }
        Some(result)
    }
    /// Minimal Hive DECIMAL precision, including fractional leading zeros.
    pub fn precision(self) -> u8 {
        (self.unscaled.unsigned_abs().to_string().len() as u8)
            .max(self.scale)
            .max(1)
    }
    pub fn parse(text: &str, precision: u8, scale: u8) -> Option<Self> {
        if precision == 0 || precision > 38 || scale > precision {
            return None;
        }
        let text = text.trim();
        let negative = text.starts_with('-');
        let text = text.strip_prefix(['-', '+']).unwrap_or(text);
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        if whole.is_empty() && fraction.is_empty()
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let mut integer = 0i128;
        for digit in whole
            .bytes()
            .chain(fraction.bytes().take(usize::from(scale)))
        {
            integer = integer
                .checked_mul(10)?
                .checked_add(i128::from(digit - b'0'))?;
        }
        for _ in fraction.len().min(usize::from(scale))..usize::from(scale) {
            integer = integer.checked_mul(10)?;
        }
        // Hive DECIMAL scale reduction rounds HALF_UP, symmetrically for negatives.
        if fraction
            .as_bytes()
            .get(usize::from(scale))
            .is_some_and(|digit| *digit >= b'5')
        {
            integer = integer.checked_add(1)?;
        }
        if integer >= 10i128.checked_pow(u32::from(precision))? {
            return None;
        }
        Some(Self {
            unscaled: if negative { -integer } else { integer },
            scale,
        })
    }

    pub fn rescale(self, precision: u8, scale: u8) -> Option<Self> {
        Self::parse(&self.to_string(), precision, scale)
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let magnitude = self.unscaled.unsigned_abs().to_string();
        if self.unscaled < 0 {
            write!(f, "-")?;
        }
        if self.scale == 0 {
            return write!(f, "{magnitude}");
        }
        let scale = usize::from(self.scale);
        if magnitude.len() <= scale {
            write!(f, "0.{}{}", "0".repeat(scale - magnitude.len()), magnitude)
        } else {
            let split = magnitude.len() - scale;
            write!(f, "{}.{}", &magnitude[..split], &magnitude[split..])
        }
    }
}

impl Value {
    pub fn json_text(&self) -> String {
        let quote = |text: &str| serde_json::to_string(text).expect("JSON string");
        match self {
            Self::Null => "null".into(),
            Self::Boolean(v) => v.to_string(),
            Self::Integer(v) => v.to_string(),
            Self::Float(v) => v.to_string(),
            Self::Decimal(v) => v.to_string(),
            Self::String(v) | Self::Date(v) | Self::Timestamp(v) => quote(v),
            Self::Array(values) => format!(
                "[{}]",
                values
                    .iter()
                    .map(Self::json_text)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Self::Map(values) => format!(
                "{{{}}}",
                values
                    .iter()
                    .map(|(k, v)| format!("{}:{}", quote(&k.to_string()), v.json_text()))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Self::Struct(values) => format!(
                "{{{}}}",
                values
                    .iter()
                    .map(|(k, v)| format!("{}:{}", quote(k), v.json_text()))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        }
    }
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::String(text) | Self::Date(text) | Self::Timestamp(text) => text.len(),
            Self::Array(values) => {
                values.len() * std::mem::size_of::<Self>()
                    + values.iter().map(Self::heap_bytes).sum::<usize>()
            }
            Self::Map(values) => {
                values.len() * 2 * std::mem::size_of::<Self>()
                    + values
                        .iter()
                        .map(|(k, v)| k.heap_bytes() + v.heap_bytes())
                        .sum::<usize>()
            }
            Self::Struct(values) => {
                values.len() * std::mem::size_of::<(String, Self)>()
                    + values
                        .iter()
                        .map(|(k, v)| k.len() + v.heap_bytes())
                        .sum::<usize>()
            }
            _ => 0,
        }
    }

    pub fn json(&self) -> serde_json::Value {
        use serde_json::Value as Json;
        match self {
            Self::Null => Json::Null,
            Self::Boolean(value) => Json::Bool(*value),
            Self::Integer(value) => Json::from(*value),
            Self::Float(value) => Json::from(*value),
            Self::String(value) | Self::Date(value) | Self::Timestamp(value) => {
                Json::String(value.clone())
            }
            Self::Decimal(value) => {
                serde_json::from_str(&value.to_string()).expect("valid decimal JSON number")
            }
            Self::Array(values) => Json::Array(values.iter().map(Self::json).collect()),
            Self::Map(values) => Json::Object(
                values
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.json()))
                    .collect(),
            ),
            Self::Struct(values) => Json::Object(
                values
                    .iter()
                    .map(|(key, value)| (key.clone(), value.json()))
                    .collect(),
            ),
        }
    }

    pub fn date(text: &str) -> Option<Self> {
        let date = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?;
        let rendered = date.format("%Y-%m-%d").to_string();
        (rendered == text && ("0001-01-01"..="9999-12-31").contains(&text))
            .then_some(Self::Date(rendered))
    }

    pub fn timestamp(text: &str) -> Option<Self> {
        let value = chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").ok()?;
        if value.and_utc().timestamp_subsec_nanos() >= 1_000_000_000 {
            return None;
        }
        let date = value.date().format("%Y-%m-%d").to_string();
        Self::date(&date)?;
        Some(Self::Timestamp(
            value.format("%Y-%m-%d %H:%M:%S%.f").to_string(),
        ))
    }
}
