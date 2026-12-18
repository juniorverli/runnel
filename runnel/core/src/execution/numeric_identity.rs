//! Keep persisted identity bytes, but refuse numerical changes before hashing.
use super::{ExecutionError, Result};
use serde_json::{Number, Value};

/// RFC 8785 identities are already persisted. Preserve their exact bytes when
/// canonicalization preserves every numerical value; never alias a rounded or
/// underflowed number to another partition/job. This does not migrate old data.
pub(super) fn exact_identity_bytes(value: &Value) -> Result<Vec<u8>> {
    let bytes =
        serde_json_canonicalizer::to_vec(value).map_err(|_| ExecutionError::Configuration)?;
    let canonical = serde_json::from_slice(&bytes).map_err(|_| ExecutionError::Configuration)?;
    if !same_values(value, &canonical) {
        return Err(ExecutionError::Configuration);
    }
    Ok(bytes)
}

fn same_values(original: &Value, canonical: &Value) -> bool {
    match (original, canonical) {
        (Value::Number(left), Value::Number(right)) => decimal(left)
            .zip(decimal(right))
            .is_some_and(|(left, right)| left == right),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| same_values(left, right))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| same_values(value, other))
                })
        }
        _ => original == canonical,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Decimal {
    negative: bool,
    coefficient: String,
    exponent: i64,
}

/// Normalize a JSON decimal as sign × coefficient × 10^exponent, without
/// converting either number to floating point or expanding its exponent.
fn decimal(number: &Number) -> Option<Decimal> {
    let token = number.to_string();
    let (negative, unsigned) = token
        .strip_prefix('-')
        .map_or((false, token.as_str()), |value| (true, value));
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let fractional_digits = mantissa
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let digits = mantissa
        .chars()
        .filter(|character| *character != '.')
        .collect::<String>();
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some(Decimal {
            negative: false,
            coefficient: String::new(),
            exponent: 0,
        });
    }
    let coefficient = significant.trim_end_matches('0');
    let trailing_zeros = i64::try_from(significant.len() - coefficient.len()).ok()?;
    let exponent = exponent
        .parse::<i64>()
        .ok()?
        .checked_sub(i64::try_from(fractional_digits).ok()?)?
        .checked_add(trailing_zeros)?;
    Some(Decimal {
        negative,
        coefficient: coefficient.to_owned(),
        exponent,
    })
}

#[cfg(test)]
#[path = "../../tests/unit/execution/numeric_identity/tests.rs"]
mod tests;
