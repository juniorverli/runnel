//! The time readers the crate shares: the ISO 8601 duration grammar, and the offset-free
//! timestamp and time-of-day readers. Each reader owns one rule. A caller keeps the branches
//! around it (an offset, a date-only form, a zone) and their order.
use chrono::{NaiveDateTime, NaiveTime};

/// A span of time: calendar months (`isodate` years and months) and exact microseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IsoDuration {
    pub months: i64,
    pub micros: i64,
}

/// Why a text is not read as an ISO 8601 duration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsoDurationError {
    /// Not `PnYnMnWnDTnHnMnS`: a missing `P`, a number without a unit, an unknown unit, an empty
    /// part, or a text longer than 64 characters after the `P`.
    Malformed,
    /// A designator whose amount is beyond 9.0e15 microseconds.
    OutOfRange,
}

/// `isodate.parse_duration`: `PnYnMnWnDTnHnMnS`. Years and months stay calendar months; the rest
/// is an exact span in microseconds.
pub fn parse_iso_duration(text: &str) -> Result<IsoDuration, IsoDurationError> {
    let bad = IsoDurationError::Malformed;
    let body = text.strip_prefix('P').ok_or(bad)?;
    if body.is_empty() || body.len() > 64 {
        return Err(bad);
    }
    let (date, time) = match body.split_once('T') {
        Some((date, time)) if !time.is_empty() => (date, time),
        Some(_) => return Err(bad),
        None => (body, ""),
    };
    let mut dur = IsoDuration {
        months: 0,
        micros: 0,
    };
    let mut number = String::new();
    let mut seen = 0usize;
    for (section, in_time) in [(date, false), (time, true)] {
        for c in section.chars() {
            if c.is_ascii_digit() || c == '.' {
                number.push(c);
                continue;
            }
            let amount: f64 = number.parse().map_err(|_| bad)?;
            number.clear();
            seen += 1;
            let micros = |unit: f64| -> Result<i64, IsoDurationError> {
                let value = amount * unit;
                if value.abs() > 9.0e15 {
                    return Err(IsoDurationError::OutOfRange);
                }
                Ok(value.round() as i64)
            };
            match (c, in_time) {
                ('Y', false) => dur.months += micros(12.0)?,
                ('M', false) => dur.months += micros(1.0)?,
                ('W', false) => dur.micros += micros(7.0 * 86_400_000_000.0)?,
                ('D', false) => dur.micros += micros(86_400_000_000.0)?,
                ('H', true) => dur.micros += micros(3_600_000_000.0)?,
                ('M', true) => dur.micros += micros(60_000_000.0)?,
                ('S', true) => dur.micros += micros(1_000_000.0)?,
                _ => return Err(bad),
            }
        }
        if !number.is_empty() {
            return Err(bad);
        }
    }
    if seen == 0 {
        return Err(bad);
    }
    Ok(dur)
}

/// Why a text is not a fixed span: [`fixed_span`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FixedSpanError {
    /// Not a duration, or a calendar span (years or months).
    Unsupported,
    /// A fraction finer than a microsecond, or a span out of range.
    Configuration,
}

/// A fixed span: ISO 8601 weeks, days, hours, minutes and seconds, alone or together (`P1W`,
/// `PT0.001S`, `P1DT12H`). Years and months are calendar spans, not a duration.
pub(crate) fn fixed_span(s: &str, allow_zero: bool) -> Result<chrono::Duration, FixedSpanError> {
    let span = parse_iso_duration(s).map_err(|_| FixedSpanError::Unsupported)?;
    if span.months != 0 {
        return Err(FixedSpanError::Unsupported);
    }
    // A span finer than a microsecond would round, silently, to something else.
    if s.split(|c: char| !c.is_ascii_digit() && c != '.')
        .any(|number| {
            number
                .split_once('.')
                .is_some_and(|(_, fraction)| fraction.len() > 6)
        })
    {
        return Err(FixedSpanError::Configuration);
    }
    let micros = span.micros;
    if micros < i64::from(!allow_zero) || micros > 3660 * 86_400 * 1_000_000 {
        return Err(FixedSpanError::Configuration);
    }
    Ok(chrono::Duration::microseconds(micros))
}

/// The formats an offset-free timestamp is read with, in the order they are tried: a `T` or a
/// space between the date and the time. `%.f` also reads a missing fraction.
pub const NAIVE_TIMESTAMP_FORMATS: [&str; 2] = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"];

/// An offset-free timestamp, read by the first of [`NAIVE_TIMESTAMP_FORMATS`] that accepts it.
/// The caller says what zone it means.
pub fn parse_naive_timestamp(text: &str) -> Option<NaiveDateTime> {
    NAIVE_TIMESTAMP_FORMATS
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())
}

/// A time of day with an optional fraction of a second: `%H:%M:%S%.f`.
pub fn parse_naive_time(text: &str) -> Option<NaiveTime> {
    NaiveTime::parse_from_str(text, "%H:%M:%S%.f").ok()
}

#[cfg(test)]
#[path = "../tests/unit/time/tests.rs"]
mod tests;
