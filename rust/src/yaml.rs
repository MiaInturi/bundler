use anyhow::Result;
use ayaml::TapeRef;
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat};
use serde_json::Value;

pub fn parse(data: &[u8]) -> Result<Value> {
    let source = std::str::from_utf8(data)?;
    let tape = ayaml::parse_tape(source)?;
    let mut document = tape.deserialize()?;
    normalize(source, tape.root(), &mut document);
    Ok(document)
}

// js-yaml resolves unquoted timestamps and decimal integers with leading
// zeroes. Check the original spelling so quoted examples stay strings.
fn normalize(source: &str, node: TapeRef<'_, '_>, value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(fields) = node.as_mapping() {
                for ((_, child), item) in fields.zip(map.values_mut()) {
                    normalize(source, child, item);
                }
            }
        }
        Value::Array(items) => {
            if let Some(nodes) = node.as_sequence() {
                for (child, item) in nodes.zip(items) {
                    normalize(source, child, item);
                }
            }
        }
        Value::String(s) if node.span().slice(source) == Some(s.as_str()) => {
            if s.starts_with('0')
                && let Ok(n) = s.parse::<u64>()
            {
                *value = Value::from(n);
            } else if s.as_bytes().get(4) == Some(&b'-')
                && let Some(date) = timestamp(s)
            {
                *s = date;
            }
        }
        Value::Number(number) if number.is_f64() => {
            if let Some(n) = number.as_f64()
                && n.fract() == 0.0
                && n.abs() < (1u64 << 53) as f64
            {
                *number = (n as i64).into();
            }
        }
        _ => (),
    }
}

fn timestamp(s: &str) -> Option<String> {
    let time = if let Ok(date) = DateTime::parse_from_rfc3339(s) {
        date.to_utc()
    } else if let Ok(date) = s.parse::<NaiveDateTime>() {
        date.and_utc()
    } else {
        s.parse::<NaiveDate>().ok()?.and_hms_opt(0, 0, 0)?.and_utc()
    };
    Some(time.to_rfc3339_opts(SecondsFormat::Millis, true))
}
