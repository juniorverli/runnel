//! The Python behaviour that both the native grammar and the template engine need: the text of a
//! datetime, and Python's `float()` and `int(text, base)` on text. This module depends on no
//! other part of the crate. The engine's functions in `template_engine/` map [`PyError`] to its
//! own error.
use chrono::format::{Item, StrftimeItems};
use chrono::{DateTime, FixedOffset, Timelike};
use serde_json::Value;

type Result<T> = std::result::Result<T, PyError>;

/// The `strftime` codes the native grammar evaluates. Each one reads the same in chrono and in
/// Python; `%ms`, `%_ms`, `%s_as_float` and `%epoch...` (the CDK's own epoch codes) and `%Z` are not
/// among them, so such a format stays with the engine.
pub(crate) fn native_format_ok(format: &str) -> bool {
    if format.len() > 256 || format.contains("%ms") || format.contains("%s_") {
        return false;
    }
    let mut chars = format.chars();
    while let Some(c) = chars.next() {
        if c == '%' {
            match chars.next() {
                Some(code) if "YymdHIMSfzjaAbBpwuUWs%".contains(code) => {}
                _ => return false,
            }
        }
    }
    true
}

/// `strftime` with Python's codes as the engine reads them: `%f` is six digits of
/// microseconds, and a code chrono does not know is an error, not a panic.
pub(crate) fn strftime(dt: &DateTime<FixedOffset>, format: &str) -> Result<String> {
    if format.len() > 256 {
        return Err(PyError("format too long"));
    }
    let format = format.replace("%f", "%6f");
    let items = StrftimeItems::new(&format);
    if items.clone().any(|item| matches!(item, Item::Error)) {
        return Err(PyError("unsupported date format"));
    }
    let mut out = String::new();
    std::fmt::Write::write_fmt(&mut out, format_args!("{}", dt.format_with_items(items)))
        .map_err(|_| PyError("unsupported date format"))?;
    Ok(out)
}

/// The regular expression of `regex_search` and `regex_replace`: at most 512 bytes, and a compiled
/// size of at most 1 MiB.
pub(crate) fn compile_pattern(pattern: &str) -> Result<regex::Regex> {
    if pattern.len() > 512 {
        return Err(PyError("pattern too long"));
    }
    regex::RegexBuilder::new(pattern)
        .size_limit(1 << 20)
        .build()
        .map_err(|_| PyError("pattern is not supported"))
}

/// Python's `int(float)`: the value truncated toward zero, `None` for NaN, and an error outside the
/// signed 64-bit range.
pub(crate) fn float_integer(value: f64) -> Result<Option<i64>> {
    if value.is_nan() {
        return Ok(None);
    }
    let value = value.trunc();
    if !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&value) {
        return Err(PyError("integer outside signed 64-bit range"));
    }
    Ok(Some(value as i64))
}

/// Python's `int(value)` (base 10) for the native `int` filter: a boolean is 0 or 1, a number is
/// truncated, text is read as an integer or as a float; any other value gives 0, the filter's
/// default. A whole number beyond the signed 64-bit range is an error.
pub(crate) fn int_of(value: &Value) -> Result<i64> {
    Ok(match value {
        Value::Bool(flag) => i64::from(*flag),
        Value::Number(number) => match number.as_i64() {
            Some(int) => int,
            None if number.as_u64().is_some() => {
                return Err(PyError("integer outside signed 64-bit range"));
            }
            None => float_integer(number.as_f64().ok_or(PyError("not a number"))?)?.unwrap_or(0),
        },
        Value::String(text) => {
            if text.chars().any(|c| !c.is_ascii() && c.is_numeric()) {
                return Err(PyError("non-ASCII numeric text is unsupported"));
            }
            match radix_integer(text, Some(10))? {
                Some(int) => int,
                None => match float_string(text) {
                    Some(float) if float.is_finite() => float_integer(float)?.unwrap_or(0),
                    _ => 0,
                },
            }
        }
        _ => 0,
    })
}

/// Python's `float(value)` for the native `float` filter: a boolean is 1.0 or 0.0, a number is
/// read as a float, text as `float_string` reads it; any other value gives 0.0, the default.
pub(crate) fn float_of(value: &Value) -> Result<f64> {
    Ok(match value {
        Value::Bool(flag) => f64::from(u8::from(*flag)),
        Value::Number(number) => match number.as_i64() {
            Some(int) => int as f64,
            None if number.as_u64().is_some() => {
                return Err(PyError("integer outside signed 64-bit range"));
            }
            None => number.as_f64().ok_or(PyError("not a number"))?,
        },
        Value::String(text) => float_string(text).unwrap_or(0.0),
        _ => 0.0,
    })
}

/// A failed conversion. It names the rule that failed and never carries the text converted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PyError(pub &'static str);

/// Python's `float(text)`: surrounding white space is dropped, and underscores are allowed only
/// between decimal digits.
pub(crate) fn float_string(source: &str) -> Option<f64> {
    let source = source.trim();
    // Python permits underscores between decimal digits in float strings, but
    // not beside punctuation, signs, or exponent markers.
    let bytes = source.as_bytes();
    if bytes.iter().enumerate().any(|(at, byte)| {
        *byte == b'_'
            && (at == 0
                || at + 1 == bytes.len()
                || !bytes[at - 1].is_ascii_digit()
                || !bytes[at + 1].is_ascii_digit())
    }) {
        return None;
    }
    source.replace('_', "").parse().ok()
}

/// Parse Python's signed ASCII radix forms, including underscores and base-zero
/// prefixes. Invalid syntax falls back through float as Jinja does; a valid
/// integer outside our model is an error, never an approximate float.
pub(crate) fn radix_integer(source: &str, base: Option<i64>) -> Result<Option<i64>> {
    let Some(mut base) = base.filter(|n| *n == 0 || (2..=36).contains(n)) else {
        return Ok(None);
    };
    let source = source.trim();
    let (negative, source) = match source.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, source.strip_prefix('+').unwrap_or(source)),
    };
    let prefixed_base = if source.starts_with("0x") || source.starts_with("0X") {
        Some(16)
    } else if source.starts_with("0o") || source.starts_with("0O") {
        Some(8)
    } else if source.starts_with("0b") || source.starts_with("0B") {
        Some(2)
    } else {
        None
    };
    let zero_base = base == 0;
    let has_prefix = prefixed_base.is_some_and(|b| base == 0 || base == b);
    let digits = if has_prefix {
        base = prefixed_base.unwrap();
        source[2..].strip_prefix('_').unwrap_or(&source[2..])
    } else {
        if base == 0 {
            base = 10;
        }
        source
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
    {
        return Ok(None);
    }
    let mut values = Vec::new();
    for digit in digits.chars().filter(|c| *c != '_') {
        let Some(digit) = digit.to_digit(base as u32) else {
            return Ok(None);
        };
        values.push(digit);
    }
    if zero_base && !has_prefix && digits.starts_with('0') && values.iter().any(|v| *v != 0) {
        return Ok(None);
    }
    let limit = if negative {
        1u64 << 63
    } else {
        i64::MAX as u64
    };
    let mut result = 0u64;
    for digit in values {
        result = result
            .checked_mul(base as u64)
            .and_then(|n| n.checked_add(u64::from(digit)))
            .filter(|n| *n <= limit)
            .ok_or(PyError("integer outside signed 64-bit range"))?;
    }
    Ok(Some(if negative {
        (-(i128::from(result))) as i64
    } else {
        result as i64
    }))
}

/// `2026-10-10 12:00:00+00:00`, with the microseconds Python adds only when they are not zero.
pub(crate) fn datetime_text(dt: &DateTime<FixedOffset>) -> String {
    let micros = dt.nanosecond() / 1000;
    let base = dt.format("%Y-%m-%d %H:%M:%S").to_string();
    let offset = dt.format("%:z").to_string();
    if micros == 0 {
        format!("{base}{offset}")
    } else {
        format!("{base}.{micros:06}{offset}")
    }
}

/// `json.dumps` as Python writes it: `, ` and `: ` separators, and non-ASCII escaped.
pub(crate) fn json_dumps(value: &Value) -> String {
    match value {
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(json_dumps).collect::<Vec<_>>().join(", ")
        ),
        Value::Object(map) => format!(
            "{{{}}}",
            map.iter()
                .map(|(k, v)| format!(
                    "{}: {}",
                    json_dumps(&Value::String(k.clone())),
                    json_dumps(v)
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::String(text) => {
            let mut out = String::from("\"");
            for c in text.chars() {
                match c {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    c if c.is_ascii() && !c.is_control() => out.push(c),
                    c => {
                        let mut units = [0u16; 2];
                        for unit in c.encode_utf16(&mut units) {
                            out.push_str(&format!("\\u{unit:04x}"));
                        }
                    }
                }
            }
            out.push('"');
            out
        }
        other => other.to_string(),
    }
}

/// Python's `float(value)` for a JSON value: a number, a boolean (1.0 or 0.0), or text that
/// [`float_string`] reads. Any other value has no float.
pub(crate) fn to_float(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64(),
        Value::Bool(flag) => Some(f64::from(u8::from(*flag))),
        Value::String(text) => float_string(text),
        _ => None,
    }
}

#[cfg(test)]
#[path = "../tests/unit/pycompat/tests.rs"]
mod tests;
