//! Exact numeric and temporal scalar conversion shared by physical encoders.

pub(super) fn exact_number_as_f64(value: &serde_json::Number) -> Option<f64> {
    let converted = value.as_f64()?;
    // JSON integer values also have decimal/exponent spellings and can exceed u64.
    // Determine integrality from the decimal token, without first rounding it or
    // expanding an arbitrarily large exponent. Fractional values retain the
    // destination's existing binary64 representation contract.
    let token = value.to_string();
    let unsigned = token.strip_prefix('-').unwrap_or(&token);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let fraction = mantissa
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let digits = mantissa.replace('.', "");
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some(converted);
    }
    let coefficient = significant.trim_end_matches('0');
    let exponent = match exponent.parse::<i64>() {
        Ok(exponent) => exponent,
        // A negative exponent beyond i64 cannot be cancelled by a bounded JSON
        // mantissa; it describes a fraction. A positive one cannot fit binary64.
        Err(_) if exponent.starts_with('-') => return Some(converted),
        Err(_) => return None,
    };
    let scale = exponent
        .saturating_sub(i64::try_from(fraction).ok()?)
        .saturating_add(i64::try_from(significant.len() - coefficient.len()).ok()?);
    if scale < 0 {
        return Some(converted);
    }
    // Fixed formatting exposes the exact integer represented by binary64, even
    // beyond u64 (shortest-round-trip notation alone can hide rounded digits).
    let actual = format!("{:.0}", converted.abs());
    let scale = usize::try_from(scale).ok()?;
    (coefficient.len().checked_add(scale)? == actual.len()
        && actual.starts_with(coefficient)
        && actual[coefficient.len()..]
            .bytes()
            .all(|digit| digit == b'0'))
    .then_some(converted)
}

pub(super) fn parse_date(value: &str) -> Option<i32> {
    use chrono::Datelike;
    let date = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()?;
    date.num_days_from_ce().checked_sub(719_163)
}

pub(super) fn parse_time(value: &str) -> Option<i64> {
    use chrono::Timelike;
    let time = if let Some(time) = runnel_core::time::parse_naive_time(value) {
        time
    } else {
        let timestamp = chrono::DateTime::parse_from_str(
            &format!("1970-01-01T{value}"),
            "%Y-%m-%dT%H:%M:%S%.f%:z",
        )
        .ok()?
        .with_timezone(&chrono::Utc);
        timestamp.time()
    };
    i64::from(time.num_seconds_from_midnight())
        .checked_mul(1_000_000)?
        .checked_add(i64::from(time.nanosecond() / 1_000))
}

pub(super) fn parse_timestamp(value: &str) -> Option<i64> {
    if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(timestamp.with_timezone(&chrono::Utc).timestamp_micros());
    }
    // A timestamp without an offset (Airbyte's `timestamp_without_timezone`) is read as UTC,
    // as `time` already is.
    runnel_core::time::parse_naive_timestamp(value).map(|naive| naive.and_utc().timestamp_micros())
}

#[cfg(test)]
#[path = "../tests/unit/scalar_encoding/tests.rs"]
mod tests;
