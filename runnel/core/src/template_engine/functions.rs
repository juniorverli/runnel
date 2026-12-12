//! What the engine offers a template: the CDK's macros and filters, the Python methods manifests
//! call on text, mappings and lists, and the four operator functions the compiled program calls.
//! The clock reaches a macro only through the run's clock (`__runnel_now`), and a record
//! environment has no clock and no random macro at all.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Timelike};
use minijinja::value::{Rest, Value, ValueKind, ValueOrKwargs};
use minijinja::{Environment, Error, ErrorKind, State, UndefinedBehavior};
use sha2::Digest;

use super::convert::to_json;
use super::datetime::{
    Day, Moment, Span, UTC, argument, date_arithmetic, day, fail, moment, scale_span, span,
    text_arg,
};
use super::{MAX_TEXT_BYTES, Profile};
use crate::time::{IsoDurationError, parse_iso_duration};

type Out = Result<Value, Error>;

/// The name under which the run's clock (microseconds since the epoch) reaches the macros.
pub(super) const NOW: &str = "__runnel_now";

/// Instructions one render may spend before the engine stops it.
const FUEL: u64 = 200_000;
/// The deepest the engine's own recursion may go.
const RECURSION: usize = 32;
/// The most items a list built by an operator or a method may hold.
const MAX_ITEMS: usize = 100_000;

pub(super) fn environment(profile: Profile) -> Environment<'static> {
    let mut env = Environment::new();
    env.set_undefined_behavior(UndefinedBehavior::Lenient);
    env.set_fuel(Some(FUEL));
    env.set_recursion_limit(RECURSION);
    env.set_unknown_method_callback(unknown_method);

    env.add_function("timestamp", timestamp);
    env.add_function("str_to_datetime", str_to_datetime);
    env.add_function("max", |args: Rest<ValueOrKwargs>| {
        extreme(&args.into_values(), true)
    });
    env.add_function("min", |args: Rest<ValueOrKwargs>| {
        extreme(&args.into_values(), false)
    });
    env.add_function("duration", duration);
    env.add_function("format_datetime", format_datetime);
    env.add_function("sanitize_url", sanitize_url);
    env.add_function("camel_case_to_snake_case", camel_case_to_snake_case);
    if profile == Profile::Request {
        env.add_function("now_utc", now_utc);
        env.add_function("today_utc", today_utc);
        env.add_function("today_with_timezone", today_with_timezone);
        env.add_function("day_delta", day_delta);
        env.add_function("generate_uuid", generate_uuid);
    }
    env.add_function("__add", |a: Value, b: Value| add(&a, &b));
    env.add_function("__sub", |a: Value, b: Value| sub(&a, &b));
    env.add_function("__mul", |a: Value, b: Value| mul(&a, &b));
    env.add_function("__cat", |a: Value, b: Value| concat(&a, &b));
    env.add_function("__lt", |a: Value, b: Value| {
        order(&a, &b).map(|o| Value::from(o.is_lt()))
    });
    env.add_function("__le", |a: Value, b: Value| {
        order(&a, &b).map(|o| Value::from(o.is_le()))
    });
    env.add_function("__gt", |a: Value, b: Value| {
        order(&a, &b).map(|o| Value::from(o.is_gt()))
    });
    env.add_function("__ge", |a: Value, b: Value| {
        order(&a, &b).map(|o| Value::from(o.is_ge()))
    });

    env.add_filter("hash", hash);
    env.add_filter("base64encode", base64encode);
    env.add_filter("base64decode", base64decode);
    env.add_filter("base64binascii_decode", base64decode);
    env.add_filter("string", string_filter);
    env.add_filter("regex_search", regex_search);
    env.add_filter("regex_replace", regex_replace);
    env.add_filter("hmac", hmac);
    env.add_filter("int", int_filter);
    env.add_filter("float", float_filter);
    env.add_filter("tojson", tojson);
    env.add_filter("lower", |value: Value| {
        soft_text(&value).map(|text| Value::from(text.to_lowercase()))
    });
    env.add_filter("upper", |value: Value| {
        soft_text(&value).map(|text| Value::from(text.to_uppercase()))
    });
    // Jinja's own meanings: a string is a sequence and an iterable, a boolean is a number.
    env.add_test("sequence", |value: Value| {
        matches!(
            value.kind(),
            ValueKind::String | ValueKind::Seq | ValueKind::Map
        )
    });
    env.add_test("iterable", |value: Value| {
        matches!(
            value.kind(),
            ValueKind::String | ValueKind::Seq | ValueKind::Map | ValueKind::Iterable
        )
    });
    env.add_test("number", |value: Value| {
        matches!(value.kind(), ValueKind::Number | ValueKind::Bool)
    });
    env.add_filter("urlencode", urlencode);
    env
}

// ---------------------------------------------------------------- arguments

fn text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or_else(|| fail("expected text"))
}

/// The value as an exact signed 64-bit integer: a float with no fraction is a float, as in Python.
fn exact(value: &Value) -> Option<i64> {
    value.is_integer().then(|| value.as_i64()).flatten()
}

fn whole(value: &Value) -> Result<i64, Error> {
    exact(value).ok_or_else(|| fail("expected a whole number"))
}

fn optional(args: &[Value], index: usize, name: &str) -> Option<Value> {
    argument(args, index, name).filter(|value| !value.is_none())
}

fn now(state: &State) -> Result<DateTime<FixedOffset>, Error> {
    let micros = state
        .lookup(NOW)
        .and_then(|value| value.as_i64())
        .ok_or_else(|| fail("no clock"))?;
    UTC.timestamp_micros(micros)
        .single()
        .ok_or_else(|| fail("date out of range"))
}

// ---------------------------------------------------------------- operators

fn number(value: &Value) -> Option<f64> {
    match value.kind() {
        ValueKind::Number | ValueKind::Bool => f64::try_from(value.clone()).ok(),
        _ => None,
    }
}

fn integer(value: &Value) -> Option<i64> {
    match value.kind() {
        ValueKind::Number => exact(value),
        ValueKind::Bool => Some(i64::from(value.is_true())),
        _ => None,
    }
}

fn items(value: &Value) -> Option<Vec<Value>> {
    matches!(value.kind(), ValueKind::Seq)
        .then(|| value.try_iter().ok().map(Iterator::collect))
        .flatten()
}

/// Python's `+`: numbers, text, lists, and the dates of [`date_arithmetic`].
fn add(left: &Value, right: &Value) -> Out {
    if let Some(done) = date_arithmetic(left, right, 1) {
        return done;
    }
    if let (Some(a), Some(b)) = (left.as_str(), right.as_str()) {
        if a.len() + b.len() > MAX_TEXT_BYTES {
            return Err(fail("text too long"));
        }
        return Ok(Value::from(format!("{a}{b}")));
    }
    if let (Some(a), Some(b)) = (items(left), items(right)) {
        if a.len() + b.len() > MAX_ITEMS {
            return Err(fail("list too long"));
        }
        return Ok(Value::from([a, b].concat()));
    }
    arithmetic(left, right, i64::checked_add, |a, b| a + b)
}

/// Python's `-`: numbers and the dates of [`date_arithmetic`].
fn sub(left: &Value, right: &Value) -> Out {
    if let Some(done) = date_arithmetic(left, right, -1) {
        return done;
    }
    arithmetic(left, right, i64::checked_sub, |a, b| a - b)
}

fn arithmetic(
    left: &Value,
    right: &Value,
    exact: fn(i64, i64) -> Option<i64>,
    inexact: fn(f64, f64) -> f64,
) -> Out {
    if let (Some(a), Some(b)) = (integer(left), integer(right)) {
        return exact(a, b).map(Value::from).ok_or_else(|| fail("overflow"));
    }
    match (number(left), number(right)) {
        (Some(a), Some(b)) => Ok(Value::from(inexact(a, b))),
        _ => Err(fail("operands do not support this operator")),
    }
}

/// Python's `*`: numbers, text or a list repeated, and a span scaled.
fn mul(left: &Value, right: &Value) -> Out {
    if let Some(span) = left.downcast_object_ref::<Span>() {
        return scale_span(span.0, whole(right)?);
    }
    if let Some(span) = right.downcast_object_ref::<Span>() {
        return scale_span(span.0, whole(left)?);
    }
    let repeated = match (left.as_str(), right.as_str()) {
        (Some(text), None) => Some((text, right)),
        (None, Some(text)) => Some((text, left)),
        _ => None,
    };
    if let Some((text, times)) = repeated {
        let times = usize::try_from(integer(times).ok_or_else(|| fail("expected a whole number"))?)
            .unwrap_or(0);
        if text.len().saturating_mul(times) > MAX_TEXT_BYTES {
            return Err(fail("text too long"));
        }
        return Ok(Value::from(text.repeat(times)));
    }
    if let (Some(list), None) | (None, Some(list)) = (items(left), items(right)) {
        let times = integer(if items(left).is_some() { right } else { left })
            .ok_or_else(|| fail("expected a whole number"))?;
        let times = usize::try_from(times).unwrap_or(0);
        if list.len().saturating_mul(times) > MAX_ITEMS {
            return Err(fail("list too long"));
        }
        let mut repeated = Vec::with_capacity(list.len() * times);
        for _ in 0..times {
            repeated.extend(list.iter().cloned());
        }
        return Ok(Value::from(repeated));
    }
    arithmetic(left, right, i64::checked_mul, |a, b| a * b)
}

/// Python's ordering: numbers, text, lists and the dates of one kind. Values of unrelated kinds do not
/// order (a `TypeError` in Python), and an undefined value is an undefined read, which the CDK reads
/// as "no value".
fn order(left: &Value, right: &Value) -> Result<std::cmp::Ordering, Error> {
    let unordered = || fail("values cannot be ordered");
    if left.is_undefined() || right.is_undefined() {
        return Err(Error::from(ErrorKind::UndefinedError));
    }
    if let (Some(a), Some(b)) = (integer(left), integer(right)) {
        return Ok(a.cmp(&b));
    }
    if let (Some(a), Some(b)) = (number(left), number(right)) {
        return a.partial_cmp(&b).ok_or_else(unordered);
    }
    if let (Some(a), Some(b)) = (left.as_str(), right.as_str()) {
        return Ok(a.cmp(b));
    }
    let same_date = (left.downcast_object_ref::<Moment>().is_some()
        && right.downcast_object_ref::<Moment>().is_some())
        || (left.downcast_object_ref::<Day>().is_some()
            && right.downcast_object_ref::<Day>().is_some())
        || (left.downcast_object_ref::<Span>().is_some()
            && right.downcast_object_ref::<Span>().is_some());
    if same_date {
        return left.partial_cmp(right).ok_or_else(unordered);
    }
    if let (Some(a), Some(b)) = (items(left), items(right)) {
        for (x, y) in a.iter().zip(&b) {
            // Python's sequence order skips equal components before it asks unequal ones to order.
            if x == y {
                continue;
            }
            match order(x, y)? {
                std::cmp::Ordering::Equal => {}
                other => return Ok(other),
            }
        }
        return Ok(a.len().cmp(&b.len()));
    }
    Err(unordered())
}

/// The `~` operator: both sides as text, joined, within the text limit.
fn concat(left: &Value, right: &Value) -> Out {
    let joined = format!("{left}{right}");
    if joined.len() > MAX_TEXT_BYTES {
        return Err(fail("text too long"));
    }
    Ok(Value::from(joined))
}

// ---------------------------------------------------------------- macros

fn now_utc(state: &State) -> Out {
    Ok(moment(now(state)?))
}

fn today_utc(state: &State) -> Out {
    Ok(day(now(state)?.date_naive()))
}

/// `today_with_timezone`: the date in an IANA zone (`America/Los_Angeles`). The offline request
/// preflight stands in `0` for a value the parent will supply, which reads as UTC.
fn today_with_timezone(state: &State, zone: Value) -> Out {
    let at = now(state)?;
    match text(&zone)? {
        "UTC" | "Etc/UTC" | "GMT" | "Etc/GMT" | "0" => Ok(day(at.date_naive())),
        name => {
            let zone: chrono_tz::Tz = name
                .parse()
                .map_err(|_| fail("time zone is not supported"))?;
            Ok(day(at.with_timezone(&zone).date_naive()))
        }
    }
}

fn timestamp(value: Value) -> Out {
    match value.kind() {
        ValueKind::Number if exact(&value).is_some() => Ok(value),
        ValueKind::Number => Ok(Value::from(
            f64::try_from(value).map_err(|_| fail("expected a number"))? as i64,
        )),
        ValueKind::String => {
            let parsed = iso_parse(text(&value)?)?;
            Ok(Value::from(
                parsed.timestamp() as f64 + f64::from(parsed.timestamp_subsec_micros()) / 1e6,
            ))
        }
        _ => Err(fail("expected a number or a date text")),
    }
}

fn str_to_datetime(value: Value) -> Out {
    Ok(moment(iso_parse(text(&value)?)?.with_timezone(&UTC)))
}

/// `max` and `min` over several arguments or one list.
fn extreme(args: &[Value], largest: bool) -> Out {
    let listed;
    let candidates: &[Value] = match args {
        [one] if one.kind() == ValueKind::Seq => {
            listed = items(one).ok_or_else(|| fail("no values"))?;
            &listed
        }
        many => many,
    };
    let mut best = candidates.first().ok_or_else(|| fail("no values"))?;
    for candidate in &candidates[1..] {
        let ordering = order(candidate, best)?;
        if (largest && ordering.is_gt()) || (!largest && ordering.is_lt()) {
            best = candidate;
        }
    }
    Ok(best.clone())
}

fn day_delta(state: &State, args: Rest<ValueOrKwargs>) -> Out {
    let args = args.into_values();
    let days = whole(&argument(&args, 0, "days").ok_or_else(|| fail("missing days"))?)?;
    let format = match optional(&args, 1, "format") {
        Some(format) => text(&format)?.to_owned(),
        None => "%Y-%m-%dT%H:%M:%S.%f%z".to_owned(),
    };
    let moved = now(state)?
        .checked_add_signed(chrono::Duration::days(days))
        .ok_or_else(|| fail("date out of range"))?;
    strftime(&moved, &format).map(Value::from)
}

fn duration(value: Value) -> Out {
    parse_duration(text(&value)?).map(|(months, micros)| span(micros, months))
}

fn parse_duration(source: &str) -> Result<(i64, i64), Error> {
    parse_iso_duration(source)
        .map(|span| (span.months, span.micros))
        .map_err(|failure| {
            fail(match failure {
                IsoDurationError::Malformed => "not an ISO 8601 duration",
                IsoDurationError::OutOfRange => "duration out of range",
            })
        })
}

/// `dateutil.parser.isoparse` as `str_to_datetime` uses it: a date or a date and time, with an
/// optional offset, and UTC when there is none.
fn iso_parse(source: &str) -> Result<DateTime<FixedOffset>, Error> {
    let bad = || fail("not an ISO 8601 date");
    let utc = |naive: NaiveDateTime| {
        UTC.from_local_datetime(&naive)
            .single()
            .ok_or_else(|| fail("date out of range"))
    };
    if source.len() > 64 {
        return Err(bad());
    }
    if let Ok(date) = NaiveDate::parse_from_str(source, "%Y-%m-%d") {
        return utc(date.and_hms_opt(0, 0, 0).ok_or_else(bad)?);
    }
    // A bare number is a Unix timestamp, as `ab_datetime_parse` reads one (and the offline
    // preflight's placeholder for a date the parent will supply is `0`).
    if !source.is_empty()
        && source.len() <= 11
        && source.bytes().all(|b| b.is_ascii_digit())
        && source.len() != 8
        && let Ok(seconds) = source.parse::<i64>()
        && let Some(at) = DateTime::from_timestamp(seconds, 0)
    {
        return Ok(at.fixed_offset());
    }
    if source.len() == 8
        && source.bytes().all(|b| b.is_ascii_digit())
        && let Ok(date) = NaiveDate::parse_from_str(source, "%Y%m%d")
    {
        return utc(date.and_hms_opt(0, 0, 0).ok_or_else(bad)?);
    }
    for format in [
        "%Y%m%dT%H%M%S%.f%:z",
        "%Y%m%dT%H%M%S%.f%z",
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(source, format) {
            // Python datetime (and dateutil.isoparse) cannot represent year zero or leap
            // seconds, although chrono can. The guard is scoped to the compact forms.
            if format.starts_with("%Y%m%dT") && (dt.year() < 1 || dt.nanosecond() >= 1_000_000_000)
            {
                return Err(bad());
            }
            return Ok(dt);
        }
    }
    let zulu = source.strip_suffix('Z').unwrap_or(source);
    for format in [
        "%Y%m%dT%H%M%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(zulu, format) {
            if format.starts_with("%Y%m%dT")
                && (naive.year() < 1 || naive.nanosecond() >= 1_000_000_000)
            {
                return Err(bad());
            }
            return utc(naive);
        }
    }
    Err(bad())
}

/// `strftime` with Python's codes. `%f` is six digits of microseconds, `%s` the epoch in seconds,
/// and any code chrono does not know is an error, not a panic.
fn strftime(dt: &DateTime<FixedOffset>, format: &str) -> Result<String, Error> {
    crate::pycompat::strftime(dt, format).map_err(|crate::pycompat::PyError(message)| fail(message))
}

/// `strptime` with a format: an offset in it is kept, and none means UTC.
fn strptime(source: &str, format: &str) -> Result<DateTime<FixedOffset>, Error> {
    let bad = || fail("date does not match its format");
    if format.len() > 256 || source.len() > 256 {
        return Err(bad());
    }
    let format = format.replace("%f", "%6f");
    if let Ok(dt) = DateTime::parse_from_str(source, &format) {
        return Ok(dt);
    }
    let utc = |naive: NaiveDateTime| {
        UTC.from_local_datetime(&naive)
            .single()
            .ok_or_else(|| fail("date out of range"))
    };
    if let Ok(naive) = NaiveDateTime::parse_from_str(source, &format) {
        return utc(naive);
    }
    if let Ok(date) = NaiveDate::parse_from_str(source, &format) {
        return utc(date.and_hms_opt(0, 0, 0).ok_or_else(bad)?);
    }
    Err(bad())
}

/// `format_datetime(dt, format, input_format=None)`.
fn format_datetime(args: Rest<ValueOrKwargs>) -> Out {
    format_datetime_of(&args.into_values())
}

fn format_datetime_of(args: &[Value]) -> Out {
    let args = args.to_vec();
    let value = argument(&args, 0, "datetime").ok_or_else(|| fail("missing date"))?;
    let format = text_arg(&args, 1, "format")?;
    let input_format = optional(&args, 2, "input_format")
        .map(|input| text(&input).map(str::to_owned))
        .transpose()?;
    let mut from_moment = false;
    let dt = if let Some(moment) = value.downcast_object_ref::<Moment>() {
        from_moment = true;
        moment.0
    } else if value.kind() == ValueKind::Number && exact(&value).is_some() {
        let epoch = exact(&value).unwrap_or_default();
        // `DatetimeParser().parse(dt, input_format or "%s")`.
        let micros = match input_format.as_deref().unwrap_or("%s") {
            "%s" => epoch.checked_mul(1_000_000),
            "%ms" => epoch.checked_mul(1_000),
            "%epoch_microseconds" => Some(epoch),
            input => {
                return format_datetime_of(&[
                    Value::from(epoch.to_string()),
                    Value::from(format),
                    Value::from(input),
                ]);
            }
        }
        .ok_or_else(|| fail("date out of range"))?;
        UTC.timestamp_micros(micros)
            .single()
            .ok_or_else(|| fail("date out of range"))?
    } else if let Some(source) = value.as_str() {
        match input_format.as_deref() {
            Some("%s") => {
                let seconds: i64 = source.parse().map_err(|_| fail("not an epoch"))?;
                UTC.timestamp_opt(seconds, 0)
                    .single()
                    .ok_or_else(|| fail("date out of range"))?
            }
            Some(input) => strptime(source, input)?,
            // As `str_to_datetime` reads it: converted to UTC.
            None => iso_parse(source)?.with_timezone(&UTC),
        }
    } else {
        return Err(fail("expected a date"));
    };
    // A datetime is formatted with plain `strftime`; text and epochs go through the CDK's
    // `DatetimeParser.format`, which knows its own epoch codes.
    Ok(Value::from(if from_moment {
        strftime(&dt, &format)?
    } else {
        cdk_format(&dt, &format)?
    }))
}

/// The CDK's `DatetimeParser.format`: whole-format epoch codes (`%s`, `%s_as_float`,
/// `%epoch_microseconds`, `%ms`), `%_ms` as three digits of milliseconds anywhere, and `strftime`
/// for the rest.
fn cdk_format(dt: &DateTime<FixedOffset>, format: &str) -> Result<String, Error> {
    // `int(dt.timestamp() * n)`: truncated toward zero, as Python's `int` does.
    let micros = dt.timestamp_micros();
    Ok(match format {
        "%s" => (micros / 1_000_000).to_string(),
        "%s_as_float" => Value::from(micros as f64 / 1e6).to_string(),
        "%epoch_microseconds" => micros.to_string(),
        "%ms" => (micros / 1_000).to_string(),
        _ if format.contains("%_ms") => {
            let millis = format!("{:03}", dt.timestamp_subsec_millis());
            strftime(dt, &format.replace("%_ms", &millis))?
        }
        _ => strftime(dt, format)?,
    })
}

/// `urllib.parse.quote_plus`.
fn sanitize_url(value: Value) -> Out {
    let mut out = String::new();
    for byte in text(&value)?.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => {
                out.push(char::from(byte));
            }
            b' ' => out.push('+'),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    Ok(Value::from(out))
}

fn camel_case_to_snake_case(value: Value) -> Out {
    let mut out = String::new();
    for (index, c) in text(&value)?.chars().enumerate() {
        if c.is_uppercase() && index > 0 {
            out.push('_');
        }
        out.extend(c.to_lowercase());
    }
    Ok(Value::from(out))
}

fn generate_uuid() -> Out {
    Ok(Value::from(uuid::Uuid::new_v4().to_string()))
}

// ---------------------------------------------------------------- filters

/// The text a filter reads an input as: text as it is, `True`, `False` and `None` as Python
/// writes them, a number in decimal.
fn soft_text(value: &Value) -> Result<String, Error> {
    match value.kind() {
        ValueKind::String | ValueKind::Number | ValueKind::Bool | ValueKind::None => {
            Ok(value.to_string())
        }
        ValueKind::Undefined => Ok(String::new()),
        _ => Err(fail("expected text")),
    }
}

/// `hash(value, hash_type='md5', salt=None)`: md5, sha256 and sha512.
fn hash(value: Value, args: Rest<ValueOrKwargs>) -> Out {
    let args = args.into_values();
    let mut data = soft_text(&value)?.into_bytes();
    if let Some(salt) = optional(&args, 1, "salt").filter(Value::is_true) {
        data.extend(soft_text(&salt)?.into_bytes());
    }
    let kind = match optional(&args, 0, "hash_type") {
        Some(kind) => text(&kind)?.to_owned(),
        None => "md5".to_owned(),
    };
    Ok(Value::from(match kind.as_str() {
        "md5" => hex::encode(md5::compute(&data).0),
        "sha256" => hex::encode(sha2::Sha256::digest(&data)),
        "sha512" => hex::encode(sha2::Sha512::digest(&data)),
        _ => return Err(fail("hash type is not supported")),
    }))
}

fn base64encode(value: Value) -> Out {
    Ok(Value::from(STANDARD.encode(text(&value)?.as_bytes())))
}

/// `base64.b64decode` and `binascii.a2b_base64`: characters outside the alphabet, such as the line
/// breaks of wrapped base64, are skipped.
fn base64decode(value: Value) -> Out {
    let alphabet: Vec<u8> = text(&value)?
        .bytes()
        .filter(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'='))
        .collect();
    let bytes = STANDARD.decode(&alphabet).map_err(|_| fail("not base64"))?;
    String::from_utf8(bytes)
        .map(Value::from)
        .map_err(|_| fail("not text"))
}

/// The CDK's `string` filter: text as it is, any other value as the JSON Python's `json.dumps`
/// writes.
fn string_filter(value: Value) -> Out {
    // Jinja's undefined is an empty text to a text filter.
    if value.is_undefined() {
        return Ok(Value::from(""));
    }
    if value.as_str().is_some() {
        return Ok(value);
    }
    let json = to_json(&value).map_err(|_| fail("value cannot be written"))?;
    Ok(Value::from(crate::pycompat::json_dumps(&json)))
}

/// Jinja's `tojson`: sorted keys, Python separators, and the characters HTML cares about escaped.
fn tojson(value: Value) -> Out {
    fn sorted(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut pairs: Vec<_> = map.into_iter().collect();
                pairs.sort_by(|a, b| a.0.cmp(&b.0));
                serde_json::Value::Object(pairs.into_iter().map(|(k, v)| (k, sorted(v))).collect())
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(sorted).collect())
            }
            other => other,
        }
    }
    let json = to_json(&value).map_err(|_| fail("value cannot be written"))?;
    let written = crate::pycompat::json_dumps(&sorted(json))
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\'', "\\u0027");
    Ok(Value::from_safe_string(written))
}

/// `regex_search(value, regex)`: the first group of the first match, or an empty string.
fn regex_search(value: Value, pattern: Value) -> Out {
    let regex = compile(text(&pattern)?)?;
    Ok(Value::from(
        regex
            .captures(text(&value)?)
            .and_then(|captures| captures.get(1))
            .map(|group| group.as_str().to_owned())
            .unwrap_or_default(),
    ))
}

fn regex_replace(value: Value, pattern: Value, replacement: Value) -> Out {
    let regex = compile(text(&pattern)?)?;
    let replacement = python_replacement(text(&replacement)?)?;
    let replaced = regex
        .replace_all(text(&value)?, replacement.as_str())
        .into_owned();
    if replaced.len() > MAX_TEXT_BYTES {
        return Err(fail("text too long"));
    }
    Ok(Value::from(replaced))
}

fn compile(pattern: &str) -> Result<regex::Regex, Error> {
    crate::pycompat::compile_pattern(pattern)
        .map_err(|crate::pycompat::PyError(message)| fail(message))
}

/// A Python `re.sub` replacement template as the `regex` crate's: group references `\1` (up to two
/// digits) and `\g<name>` become `${1}` and `${name}`, the escapes Python processes (`\n`, `\t`,
/// `\\` and the other single-character ones) become their characters, a literal `$` is escaped,
/// and any other escape is kept as written. As in Python, an unknown escape of an ASCII letter is
/// an error.
fn python_replacement(template: &str) -> Result<String, Error> {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '$' => out.push_str("$$"),
            '\\' => match chars.next() {
                Some(digit @ '1'..='9') => {
                    let mut group = digit.to_string();
                    if let Some(next) = chars.peek().copied().filter(char::is_ascii_digit) {
                        group.push(next);
                        chars.next();
                    }
                    out.push_str(&format!("${{{group}}}"));
                }
                Some('g') => {
                    if chars.next() != Some('<') {
                        return Err(fail("replacement group is not supported"));
                    }
                    let name = chars.by_ref().take_while(|c| *c != '>').collect::<String>();
                    if name.is_empty()
                        || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    {
                        return Err(fail("replacement group is not supported"));
                    }
                    out.push_str(&format!("${{{name}}}"));
                }
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('r') => out.push('\r'),
                Some('f') => out.push('\u{0c}'),
                Some('v') => out.push('\u{0b}'),
                Some('a') => out.push('\u{07}'),
                Some('b') => out.push('\u{08}'),
                Some('\\') => out.push('\\'),
                Some(other) if other.is_ascii_alphabetic() || other == '0' => {
                    return Err(fail("replacement escape is not supported"));
                }
                Some(other) => {
                    out.push('\\');
                    if other == '$' {
                        out.push_str("$$");
                    } else {
                        out.push(other);
                    }
                }
                None => return Err(fail("replacement ends in an escape")),
            },
            other => out.push(other),
        }
    }
    Ok(out)
}

/// `hmac(value, key, hash_type='sha256')`, the only type the CDK allows.
fn hmac(value: Value, key: Value, args: Rest<ValueOrKwargs>) -> Out {
    let args = args.into_values();
    if let Some(kind) = optional(&args, 0, "hash_type")
        && text(&kind)? != "sha256"
    {
        return Err(fail("hash type is not allowed"));
    }
    const BLOCK: usize = 64;
    let mut key_bytes = soft_text(&key)?.into_bytes();
    if key_bytes.len() > BLOCK {
        key_bytes = sha2::Sha256::digest(&key_bytes).to_vec();
    }
    key_bytes.resize(BLOCK, 0);
    let pad = |byte: u8| key_bytes.iter().map(|k| k ^ byte).collect::<Vec<u8>>();
    let mut inner = pad(0x36);
    inner.extend(soft_text(&value)?.into_bytes());
    let mut outer = pad(0x5c);
    outer.extend(sha2::Sha256::digest(&inner));
    Ok(Value::from(hex::encode(sha2::Sha256::digest(&outer))))
}

/// Jinja's `int(value, default=0)`: a number truncated, text read as an integer or a float, and
/// the default for anything else.
fn int_filter(value: Value, args: Rest<ValueOrKwargs>) -> Out {
    let args = args.into_values();
    let default = optional(&args, 0, "default").unwrap_or_else(|| Value::from(0));
    let Ok(json) = to_json(&value) else {
        return Ok(default);
    };
    let reads = matches!(
        json,
        serde_json::Value::Bool(_) | serde_json::Value::Number(_) | serde_json::Value::String(_)
    );
    if !reads {
        return Ok(default);
    }
    match crate::pycompat::int_of(&json) {
        Ok(int) => Ok(Value::from(int)),
        Err(_) => Err(fail("integer outside signed 64-bit range")),
    }
}

/// Jinja's `float(value, default=0.0)`.
fn float_filter(value: Value, args: Rest<ValueOrKwargs>) -> Out {
    let args = args.into_values();
    let default = optional(&args, 0, "default").unwrap_or_else(|| Value::from(0.0));
    Ok(to_json(&value)
        .ok()
        .and_then(|json| crate::pycompat::to_float(&json))
        .map_or(default, Value::from))
}

/// Jinja's `urlencode` of text: `quote(text, safe="/")`, so a space is `%20`.
fn urlencode(value: Value) -> Out {
    let mut out = String::new();
    let source = if value.is_undefined() {
        ""
    } else {
        text(&value)?
    };
    for byte in source.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' | b'/' => {
                out.push(char::from(byte));
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    Ok(Value::from(out))
}

// ---------------------------------------------------------------- methods

fn unknown() -> Error {
    Error::from(ErrorKind::UnknownMethod)
}

/// The Python methods of text, mappings and lists, which the engine does not have.
fn unknown_method(_state: &mut State, value: &Value, method: &str, args: &[Value]) -> Out {
    if let Some(source) = value.as_str() {
        return text_method(source, method, args);
    }
    match value.kind() {
        ValueKind::Map => map_method(value, method, args),
        ValueKind::Seq => list_method(value, method, args),
        _ => Err(unknown()),
    }
}

fn map_method(map: &Value, method: &str, args: &[Value]) -> Out {
    let pairs = || -> Result<Vec<(Value, Value)>, Error> {
        map.try_iter()?
            .map(|key| Ok((key.clone(), map.get_item(&key)?)))
            .collect()
    };
    match method {
        "get" => {
            let key = args.first().ok_or_else(|| fail("missing key"))?;
            let found = map.get_item(key)?;
            Ok(if found.is_undefined() {
                args.get(1).cloned().unwrap_or_else(|| Value::from(()))
            } else {
                found
            })
        }
        "keys" => Ok(Value::from(map.try_iter()?.collect::<Vec<_>>())),
        "values" => Ok(Value::from(
            pairs()?
                .into_iter()
                .map(|(_, value)| value)
                .collect::<Vec<_>>(),
        )),
        "items" => Ok(Value::from(
            pairs()?
                .into_iter()
                .map(|(key, value)| Value::from(vec![key, value]))
                .collect::<Vec<_>>(),
        )),
        "copy" => Ok(map.clone()),
        _ => Err(unknown()),
    }
}

fn list_method(list: &Value, method: &str, args: &[Value]) -> Out {
    let wanted = || args.first().ok_or_else(|| fail("missing value"));
    let all = items(list).ok_or_else(unknown)?;
    match method {
        "count" => {
            let wanted = wanted()?;
            Ok(Value::from(
                all.iter().filter(|item| *item == wanted).count() as i64,
            ))
        }
        "index" => {
            let wanted = wanted()?;
            all.iter()
                .position(|item| item == wanted)
                .map(|at| Value::from(at as i64))
                .ok_or_else(|| fail("value is not in the list"))
        }
        "copy" => Ok(list.clone()),
        _ => Err(unknown()),
    }
}

fn strip_set(args: &[Value]) -> Result<Option<String>, Error> {
    args.first()
        .filter(|value| !value.is_none())
        .map(|value| text(value).map(str::to_owned))
        .transpose()
}

fn text_method(source: &str, method: &str, args: &[Value]) -> Out {
    let first_text =
        || -> Result<&str, Error> { text(args.first().ok_or_else(|| fail("missing text"))?) };
    Ok(match method {
        "lower" => Value::from(source.to_lowercase()),
        "upper" => Value::from(source.to_uppercase()),
        "strip" | "lstrip" | "rstrip" => {
            let set = strip_set(args)?;
            let pick = |c: char| set.as_ref().map_or(c.is_whitespace(), |s| s.contains(c));
            Value::from(
                match method {
                    "strip" => source.trim_matches(pick),
                    "lstrip" => source.trim_start_matches(pick),
                    _ => source.trim_end_matches(pick),
                }
                .to_owned(),
            )
        }
        "format" => Value::from(format_text(source, args)?),
        "startswith" | "endswith" => {
            let probe = args.first().ok_or_else(|| fail("missing text"))?;
            let candidates: Vec<String> = match probe.kind() {
                ValueKind::String => vec![text(probe)?.to_owned()],
                ValueKind::Seq => items(probe)
                    .ok_or_else(|| fail("expected text"))?
                    .iter()
                    .map(|item| text(item).map(str::to_owned))
                    .collect::<Result<_, _>>()?,
                _ => return Err(fail("expected text")),
            };
            Value::from(candidates.iter().any(|candidate| {
                if method == "startswith" {
                    source.starts_with(candidate.as_str())
                } else {
                    source.ends_with(candidate.as_str())
                }
            }))
        }
        "replace" => {
            let old = first_text()?;
            let new = text(args.get(1).ok_or_else(|| fail("missing text"))?)?;
            let replaced = match args.get(2).and_then(Value::as_i64) {
                Some(limit) if limit >= 0 => source.replacen(old, new, limit as usize),
                _ => source.replace(old, new),
            };
            if replaced.len() > MAX_TEXT_BYTES {
                return Err(fail("text too long"));
            }
            Value::from(replaced)
        }
        "split" => split_text(source, args)?,
        "join" => {
            let parts = items(args.first().ok_or_else(|| fail("missing list"))?)
                .ok_or_else(|| fail("expected a list"))?
                .iter()
                .map(|part| text(part).map(str::to_owned))
                .collect::<Result<Vec<_>, _>>()?;
            let joined = parts.join(source);
            if joined.len() > MAX_TEXT_BYTES {
                return Err(fail("text too long"));
            }
            Value::from(joined)
        }
        "find" => Value::from(
            source
                .find(first_text()?)
                .map_or(-1, |at| source[..at].chars().count() as i64),
        ),
        "count" => {
            let needle = first_text()?;
            if needle.is_empty() {
                return Err(fail("empty text"));
            }
            Value::from(source.matches(needle).count() as i64)
        }
        "capitalize" => {
            let mut chars = source.chars();
            Value::from(chars.next().map_or(String::new(), |c| {
                c.to_uppercase().collect::<String>() + &chars.as_str().to_lowercase()
            }))
        }
        "title" => Value::from(
            source
                .split(' ')
                .map(|word| {
                    let mut chars = word.chars();
                    chars.next().map_or(String::new(), |c| {
                        c.to_uppercase().collect::<String>() + &chars.as_str().to_lowercase()
                    })
                })
                .collect::<Vec<_>>()
                .join(" "),
        ),
        "isdigit" => Value::from(!source.is_empty() && source.chars().all(|c| c.is_ascii_digit())),
        "isalpha" => Value::from(!source.is_empty() && source.chars().all(char::is_alphabetic)),
        "zfill" => {
            let width = usize::try_from(whole(args.first().ok_or_else(|| fail("missing width"))?)?)
                .map_err(|_| fail("bad width"))?;
            if width > 1024 {
                return Err(fail("width too large"));
            }
            Value::from(format!("{source:0>width$}"))
        }
        "removeprefix" => Value::from(
            source
                .strip_prefix(first_text()?)
                .unwrap_or(source)
                .to_owned(),
        ),
        "removesuffix" => Value::from(
            source
                .strip_suffix(first_text()?)
                .unwrap_or(source)
                .to_owned(),
        ),
        _ => return Err(unknown()),
    })
}

fn split_text(source: &str, args: &[Value]) -> Out {
    let limit = argument(args, 1, "maxsplit")
        .and_then(|value| value.as_i64())
        .filter(|limit| *limit >= 0);
    let pieces: Vec<Value> = match optional(args, 0, "sep") {
        Some(separator) => {
            let separator = text(&separator)?;
            if separator.is_empty() {
                return Err(fail("empty separator"));
            }
            match limit {
                Some(limit) => source
                    .splitn(limit as usize + 1, separator)
                    .map(Value::from)
                    .collect(),
                None => source.split(separator).map(Value::from).collect(),
            }
        }
        None => {
            let mut pieces = Vec::new();
            let mut rest = source.trim_start();
            while !rest.is_empty() {
                if limit.is_some_and(|limit| pieces.len() as i64 >= limit) {
                    pieces.push(Value::from(rest.trim_end()));
                    break;
                }
                let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
                pieces.push(Value::from(&rest[..end]));
                rest = rest[end..].trim_start();
            }
            pieces
        }
    };
    if pieces.len() > MAX_ITEMS / 10 {
        return Err(fail("too many pieces"));
    }
    Ok(Value::from(pieces))
}

/// Python's `str.format` over positional and keyword arguments: `{}`, `{0}` and `{name}` fields.
fn format_text(source: &str, args: &[Value]) -> Result<String, Error> {
    let (positional, keywords) = match args.split_last() {
        Some((last, rest)) if last.is_kwargs() => (rest, Some(last)),
        _ => (args, None),
    };
    let mut output = String::new();
    let mut chars = source.chars().peekable();
    let mut next = 0usize;
    while let Some(c) = chars.next() {
        match c {
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                output.push('{');
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                output.push('}');
            }
            '{' => {
                let mut field = String::new();
                loop {
                    match chars.next() {
                        Some('}') => break,
                        Some(c) if c.is_ascii_alphanumeric() || c == '_' => field.push(c),
                        _ => return Err(fail("unsupported format field")),
                    }
                }
                let value = if field.is_empty() {
                    next += 1;
                    positional.get(next - 1).cloned()
                } else if let Ok(index) = field.parse::<usize>() {
                    positional.get(index).cloned()
                } else {
                    keywords
                        .and_then(|keywords| keywords.get_attr(&field).ok())
                        .filter(|value| !value.is_undefined())
                };
                output.push_str(
                    &value
                        .ok_or_else(|| fail("missing format argument"))?
                        .to_string(),
                );
            }
            '}' => return Err(fail("single closing brace")),
            c => output.push(c),
        }
        if output.len() > MAX_TEXT_BYTES {
            return Err(fail("text too long"));
        }
    }
    Ok(output)
}
