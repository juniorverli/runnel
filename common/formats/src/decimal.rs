//! Exact decimal text for JSON Schema `number` columns that declare `decimal: {precision, scale}`.
//!
//! A value becomes its unscaled integer with the scale applied. A value that would need rounding
//! or truncation is refused, never changed: the page fails and nothing is written.

use runnel_core::execution::ExecutionError;
use serde_json::Value;

/// Why a number cannot be stored at the declared precision and scale. The text itself is never
/// put in an error, so a refused value does not reach logs or messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecimalError {
    /// The text is not a JSON number.
    Syntax,
    /// The value has more fractional digits than the scale allows.
    Scale,
    /// The unscaled integer has more digits than the precision allows.
    Precision,
}

/// The unscaled integer of the JSON number `text` at `scale`: the value times 10^scale.
pub(crate) fn to_unscaled(text: &str, precision: u8, scale: u8) -> Result<i128, DecimalError> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], Some(&unsigned[at + 1..])),
        None => (unsigned, None),
    };
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((integer, fraction)) => (integer, Some(fraction)),
        None => (mantissa, None),
    };
    let integer_ok = integer == "0" || (is_digits(integer) && !integer.starts_with('0'));
    if !integer_ok || fraction.is_some_and(|fraction| !is_digits(fraction)) {
        return Err(DecimalError::Syntax);
    }
    let exponent = match exponent {
        None => 0,
        Some(exponent) => exponent_value(exponent)?,
    };
    let fraction = fraction.unwrap_or("");
    let all = format!("{integer}{fraction}");
    let leading = all.len() - all.trim_start_matches('0').len();
    let significant = &all[leading..];
    if significant.is_empty() {
        // Zero in any spelling (`-0`, `0.00`, `0e400`) is zero at every scale.
        return Ok(0);
    }
    let coefficient = significant.trim_end_matches('0');
    let trailing = significant.len() - coefficient.len();
    // The value is `coefficient` times 10^`power`.
    let power = exponent
        .saturating_sub(i64::try_from(fraction.len()).unwrap_or(i64::MAX))
        .saturating_add(i64::try_from(trailing).unwrap_or(i64::MAX));
    if power < -i64::from(scale) {
        return Err(DecimalError::Scale);
    }
    let shift = power.saturating_add(i64::from(scale));
    let digits = i64::try_from(coefficient.len())
        .unwrap_or(i64::MAX)
        .saturating_add(shift);
    if digits > i64::from(precision) {
        return Err(DecimalError::Precision);
    }
    let base: i128 = coefficient.parse().map_err(|_| DecimalError::Precision)?;
    let scaled = u32::try_from(shift)
        .ok()
        .and_then(|shift| 10_i128.checked_pow(shift))
        .and_then(|factor| base.checked_mul(factor))
        .ok_or(DecimalError::Precision)?;
    Ok(if negative { -scaled } else { scaled })
}

/// The canonical text of `unscaled` at `scale`: no exponent, exactly `scale` fractional digits,
/// and a sign only for a negative value.
pub(crate) fn to_text(unscaled: i128, scale: u8) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let mut text = String::new();
    if unscaled < 0 {
        text.push('-');
    }
    let scale = usize::from(scale);
    if scale == 0 {
        text.push_str(&digits);
        return text;
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (integer, fraction) = padded.split_at(padded.len() - scale);
    text.push_str(integer);
    text.push('.');
    text.push_str(fraction);
    text
}

/// The unscaled integer as big-endian two's complement, in the fewest bytes that keep its sign:
/// the form an Avro `decimal` takes.
pub(crate) fn to_twos_complement(unscaled: i128) -> Vec<u8> {
    let bytes = unscaled.to_be_bytes();
    let mut start = 0;
    while start + 1 < bytes.len() {
        let (high, next) = (bytes[start], bytes[start + 1]);
        let redundant = (high == 0x00 && next & 0x80 == 0) || (high == 0xFF && next & 0x80 != 0);
        if !redundant {
            break;
        }
        start += 1;
    }
    bytes[start..].to_vec()
}

/// The unscaled integer of big-endian two's complement bytes; `None` when they hold more than
/// 128 bits.
pub(crate) fn from_twos_complement(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut buffer = [fill; 16];
    buffer[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(buffer))
}

/// The precision and scale a `decimal` format property carries, when it has one. A property
/// without the format has none; a malformed one is a configuration error.
pub(crate) fn property_shape(property: &Value) -> Result<Option<(u8, u8)>, ExecutionError> {
    if property.get("format").and_then(Value::as_str) != Some("decimal") {
        return Ok(None);
    }
    let precision = property
        .get("x-runnel-precision")
        .and_then(Value::as_u64)
        .and_then(|value| u8::try_from(value).ok())
        .filter(|value| (1..=38).contains(value));
    let scale = property
        .get("x-runnel-scale")
        .and_then(Value::as_u64)
        .and_then(|value| u8::try_from(value).ok());
    match (precision, scale) {
        (Some(precision), Some(scale)) if scale <= precision => Ok(Some((precision, scale))),
        _ => Err(ExecutionError::Configuration),
    }
}

fn is_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// The value of an exponent's digits, saturated at the `i64` range (a value that large is refused
/// by the precision or scale check anyway).
fn exponent_value(text: &str) -> Result<i64, DecimalError> {
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    if !is_digits(digits) {
        return Err(DecimalError::Syntax);
    }
    let magnitude = digits.parse::<i64>().unwrap_or(i64::MAX);
    Ok(if negative { -magnitude } else { magnitude })
}

#[cfg(test)]
#[path = "../tests/unit/decimal/tests.rs"]
mod tests;
