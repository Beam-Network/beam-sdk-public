//! What the generated models and the client share: reading arrays the agent sends as null,
//! unions, percent-encoding and times.

use std::time::SystemTime;

use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// A required array: null (the agent's empty array) reads as an empty one.
pub(crate) fn null_as_empty<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default())
}

/// An optional array that is present: null reads as an empty one (absent stays None).
pub(crate) fn null_as_some_empty<'de, D, T>(deserializer: D) -> Result<Option<Vec<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Some(
        Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default(),
    ))
}

/// A required field the agent may send as null: it must be present, and null reads as None.
pub(crate) fn nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

/// Whether `value` is an object that carries at least one of `fields`.
pub(crate) fn declares(value: &Value, fields: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|object| fields.iter().any(|field| object.contains_key(*field)))
}

/// `text` percent-encoded: the unreserved characters (`A-Z a-z 0-9 - . _ ~`) as they are, a
/// space as `+` in a query (`plus`) or `%20` in a path, every other byte as `%XX`.
pub(crate) fn percent_encode(text: &str, plus: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char)
            }
            b' ' if plus => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// A time as RFC 3339 in UTC (`2026-12-12T09:30:00Z`, with microseconds when it has any), or
/// None for a time outside the years 1 to 9999, which RFC 3339 cannot write.
pub(crate) fn rfc3339(time: SystemTime) -> Option<String> {
    let nanoseconds = match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(after) => i128::try_from(after.as_nanos()).ok()?,
        Err(before) => -i128::try_from(before.duration().as_nanos()).ok()?,
    };
    let time = time::OffsetDateTime::from_unix_timestamp_nanos(nanoseconds).ok()?;
    if !(1..=9999).contains(&time.year()) {
        return None;
    }
    let micros = time.microsecond();
    let fraction = if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}")
    };
    Some(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}{fraction}Z",
        time.year(),
        u8::from(time.month()),
        time.day(),
        time.hour(),
        time.minute(),
        time.second(),
    ))
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use super::rfc3339;

    fn at(seconds: i64, nanoseconds: u32) -> SystemTime {
        let whole = Duration::from_secs(seconds.unsigned_abs());
        let time = if seconds >= 0 {
            SystemTime::UNIX_EPOCH + whole
        } else {
            SystemTime::UNIX_EPOCH - whole
        };
        time + Duration::from_nanos(u64::from(nanoseconds))
    }

    #[test]
    fn a_time_is_written_in_utc_between_the_years_1_and_9999() {
        assert_eq!(rfc3339(at(0, 0)).as_deref(), Some("1970-01-01T00:00:00Z"));
        assert_eq!(
            rfc3339(at(1_797_067_800, 123_456_789)).as_deref(),
            Some("2026-12-12T09:30:00.123456Z")
        );
        assert_eq!(
            rfc3339(at(253_402_300_799, 0)).as_deref(),
            Some("9999-12-31T23:59:59Z")
        );
        assert_eq!(
            rfc3339(at(-62_135_596_800, 0)).as_deref(),
            Some("0001-01-01T00:00:00Z")
        );
    }

    #[test]
    fn a_time_outside_the_years_1_to_9999_is_none() {
        assert_eq!(rfc3339(at(253_402_300_800, 0)), None);
        assert_eq!(rfc3339(at(-62_135_596_801, 0)), None);
        assert_eq!(rfc3339(at(400_000_000_000, 0)), None);
        assert_eq!(rfc3339(at(-400_000_000_000, 0)), None);
    }
}
