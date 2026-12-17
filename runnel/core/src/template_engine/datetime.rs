//! Dates in the engine: the three values the template functions return (a moment, a day and a span of
//! time), their Python text, ordering, attributes and methods, and the `+` and `-` between them.
//!
//! The engine has no operator hook for such values, so the compiled program calls [`add`] and
//! [`sub`] where the template wrote `+` and `-` (see `compile`), and the rules of Python's
//! `datetime` live here.
use crate::pycompat::datetime_text;
use crate::time::IsoDuration;
use chrono::{DateTime, Datelike, FixedOffset, Months, NaiveDate, TimeZone, Timelike};
use minijinja::value::{Object, ObjectRepr, Value};
use minijinja::{Error, ErrorKind, State};
use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

pub(super) const UTC: FixedOffset = FixedOffset::east_opt(0).expect("zero offset");

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// A rule failed. The text names the rule and never a value: a template may have read a credential.
pub(super) fn fail(detail: &'static str) -> Error {
    Error::new(ErrorKind::InvalidOperation, detail)
}

/// A `datetime`, always with an offset (UTC unless the text said otherwise).
#[derive(Debug)]
pub(super) struct Moment(pub(super) DateTime<FixedOffset>);

/// A `date`.
#[derive(Debug)]
pub(super) struct Day(pub(super) NaiveDate);

/// A `timedelta`, or an `isodate.Duration` when it carries calendar months.
#[derive(Debug)]
pub(super) struct Span(pub(super) IsoDuration);

pub(super) fn moment(dt: DateTime<FixedOffset>) -> Value {
    Value::from_object(Moment(dt))
}

pub(super) fn day(date: NaiveDate) -> Value {
    Value::from_object(Day(date))
}

pub(super) fn span(micros: i64, months: i64) -> Value {
    Value::from_object(Span(IsoDuration { months, micros }))
}

fn midnight(date: NaiveDate) -> Result<DateTime<FixedOffset>, Error> {
    UTC.from_local_datetime(
        &date
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| fail("date out of range"))?,
    )
    .single()
    .ok_or_else(|| fail("date out of range"))
}

/// The value of an argument given by position or, failing that, by keyword.
pub(super) fn argument(args: &[Value], index: usize, name: &str) -> Option<Value> {
    args.get(index)
        .filter(|value| !value.is_kwargs())
        .cloned()
        .or_else(|| {
            let last = args.last().filter(|value| value.is_kwargs())?;
            last.get_attr(name)
                .ok()
                .filter(|value| !value.is_undefined())
        })
}

pub(super) fn text_arg(args: &[Value], index: usize, name: &str) -> Result<String, Error> {
    argument(args, index, name)
        .and_then(|value| value.as_str().map(str::to_owned))
        .ok_or_else(|| fail("expected text"))
}

impl fmt::Display for Moment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&datetime_text(&self.0))
    }
}

impl Moment {
    pub(super) fn isoformat(&self, separator: &str, timespec: &str) -> Result<String, Error> {
        if separator.chars().count() != 1 {
            return Err(fail("separator must be one character"));
        }
        let dt = &self.0;
        let micros = dt.timestamp_subsec_micros();
        let time = match timespec {
            "auto" if micros == 0 => dt.format("%H:%M:%S").to_string(),
            "auto" | "microseconds" => format!("{}.{micros:06}", dt.format("%H:%M:%S")),
            "milliseconds" => format!("{}.{:03}", dt.format("%H:%M:%S"), micros / 1000),
            "seconds" => dt.format("%H:%M:%S").to_string(),
            "minutes" => dt.format("%H:%M").to_string(),
            "hours" => dt.format("%H").to_string(),
            _ => return Err(fail("unsupported timespec")),
        };
        Ok(format!(
            "{}{separator}{time}{}",
            dt.format("%Y-%m-%d"),
            dt.format("%:z")
        ))
    }
}

impl Object for Moment {
    fn repr(self: &Arc<Self>) -> ObjectRepr {
        ObjectRepr::Plain
    }

    fn get_value(self: &Arc<Self>, key: &Value) -> Option<Value> {
        let dt = &self.0;
        Some(Value::from(match key.as_str()? {
            "year" => i64::from(dt.year()),
            "month" => i64::from(dt.month()),
            "day" => i64::from(dt.day()),
            "hour" => i64::from(dt.hour()),
            "minute" => i64::from(dt.minute()),
            "second" => i64::from(dt.second()),
            "microsecond" => i64::from(dt.timestamp_subsec_micros()),
            _ => return None,
        }))
    }

    fn call_method(
        self: &Arc<Self>,
        _state: &mut State<'_, '_>,
        method: &str,
        args: &[Value],
    ) -> Result<Value, Error> {
        let dt = &self.0;
        match method {
            "strftime" => {
                let format = text_arg(args, 0, "format")?;
                crate::pycompat::strftime(dt, &format)
                    .map(Value::from)
                    .map_err(|crate::pycompat::PyError(message)| fail(message))
            }
            "isoformat" => {
                let text = |index: usize, name: &str, default: &str| {
                    argument(args, index, name)
                        .and_then(|value| value.as_str().map(str::to_owned))
                        .unwrap_or_else(|| default.to_owned())
                };
                self.isoformat(&text(0, "sep", "T"), &text(1, "timespec", "auto"))
                    .map(Value::from)
            }
            "replace" => {
                // `datetime.replace(year, month, day, hour, minute, second, microsecond)`, each
                // by position or by keyword.
                let component = |index: usize, key: &str, default: i64| -> Result<i64, Error> {
                    match argument(args, index, key) {
                        None => Ok(default),
                        Some(value) if value.is_integer() => {
                            value.as_i64().ok_or_else(|| fail("date out of range"))
                        }
                        Some(_) => Err(fail("expected a whole number")),
                    }
                };
                let unsigned = |index: usize, key: &str, default: u32| -> Result<u32, Error> {
                    u32::try_from(component(index, key, i64::from(default))?)
                        .map_err(|_| fail("date out of range"))
                };
                let year = i32::try_from(component(0, "year", i64::from(dt.year()))?)
                    .map_err(|_| fail("date out of range"))?;
                let naive = NaiveDate::from_ymd_opt(
                    year,
                    unsigned(1, "month", dt.month())?,
                    unsigned(2, "day", dt.day())?,
                )
                .and_then(|date| {
                    date.and_hms_micro_opt(
                        unsigned(3, "hour", dt.hour()).ok()?,
                        unsigned(4, "minute", dt.minute()).ok()?,
                        unsigned(5, "second", dt.second()).ok()?,
                        unsigned(6, "microsecond", dt.timestamp_subsec_micros()).ok()?,
                    )
                })
                .ok_or_else(|| fail("date out of range"))?;
                dt.timezone()
                    .from_local_datetime(&naive)
                    .single()
                    .map(moment)
                    .ok_or_else(|| fail("date out of range"))
            }
            "date" => Ok(day(dt.date_naive())),
            "timestamp" => Ok(Value::from(
                dt.timestamp() as f64 + f64::from(dt.timestamp_subsec_micros()) / 1e6,
            )),
            "weekday" => Ok(Value::from(i64::from(dt.weekday().num_days_from_monday()))),
            "isoweekday" => Ok(Value::from(i64::from(dt.weekday().number_from_monday()))),
            _ => Err(Error::from(ErrorKind::UnknownMethod)),
        }
    }

    fn render(self: &Arc<Self>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }

    fn custom_cmp(self: &Arc<Self>, other: &minijinja::value::DynObject) -> Option<Ordering> {
        Some(self.0.cmp(&other.downcast_ref::<Self>()?.0))
    }
}

impl fmt::Display for Day {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.format("%Y-%m-%d").to_string())
    }
}

impl Object for Day {
    fn repr(self: &Arc<Self>) -> ObjectRepr {
        ObjectRepr::Plain
    }

    fn get_value(self: &Arc<Self>, key: &Value) -> Option<Value> {
        Some(Value::from(match key.as_str()? {
            "year" => i64::from(self.0.year()),
            "month" => i64::from(self.0.month()),
            "day" => i64::from(self.0.day()),
            _ => return None,
        }))
    }

    fn call_method(
        self: &Arc<Self>,
        _state: &mut State<'_, '_>,
        method: &str,
        args: &[Value],
    ) -> Result<Value, Error> {
        match method {
            "strftime" => {
                let at = midnight(self.0)?;
                crate::pycompat::strftime(&at, &text_arg(args, 0, "format")?)
                    .map(Value::from)
                    .map_err(|crate::pycompat::PyError(message)| fail(message))
            }
            "isoformat" => Ok(Value::from(self.0.format("%Y-%m-%d").to_string())),
            "weekday" => Ok(Value::from(i64::from(
                self.0.weekday().num_days_from_monday(),
            ))),
            "isoweekday" => Ok(Value::from(i64::from(
                self.0.weekday().number_from_monday(),
            ))),
            _ => Err(Error::from(ErrorKind::UnknownMethod)),
        }
    }

    fn render(self: &Arc<Self>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }

    fn custom_cmp(self: &Arc<Self>, other: &minijinja::value::DynObject) -> Option<Ordering> {
        Some(self.0.cmp(&other.downcast_ref::<Self>()?.0))
    }
}

impl fmt::Display for Span {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let IsoDuration { months, micros } = self.0;
        if months != 0 {
            return write!(f, "P{}Y{}M{micros}us", months / 12, months % 12);
        }
        let (days, rest) = (
            micros.div_euclid(MICROS_PER_DAY),
            micros.rem_euclid(MICROS_PER_DAY),
        );
        let (seconds, fraction) = (rest / 1_000_000, rest % 1_000_000);
        let mut clock = format!(
            "{}:{:02}:{:02}",
            seconds / 3600,
            seconds % 3600 / 60,
            seconds % 60
        );
        if fraction != 0 {
            clock.push_str(&format!(".{fraction:06}"));
        }
        match days {
            0 => f.write_str(&clock),
            1 => write!(f, "1 day, {clock}"),
            other => write!(f, "{other} days, {clock}"),
        }
    }
}

impl Object for Span {
    fn repr(self: &Arc<Self>) -> ObjectRepr {
        ObjectRepr::Plain
    }

    fn get_value(self: &Arc<Self>, key: &Value) -> Option<Value> {
        if self.0.months != 0 {
            return None;
        }
        let micros = self.0.micros;
        Some(Value::from(match key.as_str()? {
            "days" => micros.div_euclid(MICROS_PER_DAY),
            "seconds" => micros.rem_euclid(MICROS_PER_DAY) / 1_000_000,
            "microseconds" => micros.rem_euclid(1_000_000),
            _ => return None,
        }))
    }

    fn call_method(
        self: &Arc<Self>,
        _state: &mut State<'_, '_>,
        method: &str,
        _args: &[Value],
    ) -> Result<Value, Error> {
        match method {
            "total_seconds" if self.0.months == 0 => Ok(Value::from(self.0.micros as f64 / 1e6)),
            _ => Err(Error::from(ErrorKind::UnknownMethod)),
        }
    }

    fn is_true(self: &Arc<Self>) -> bool {
        self.0.months != 0 || self.0.micros != 0
    }

    fn render(self: &Arc<Self>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self, f)
    }

    fn custom_cmp(self: &Arc<Self>, other: &minijinja::value::DynObject) -> Option<Ordering> {
        let other = other.downcast_ref::<Self>()?;
        // A span with calendar months has no order against an exact one, as `isodate` has none.
        (self.0.months == 0 && other.0.months == 0).then(|| self.0.micros.cmp(&other.0.micros))
    }
}

/// A moment moved by a span: calendar months first, then the exact part.
fn shift_moment(dt: DateTime<FixedOffset>, by: IsoDuration, sign: i64) -> Result<Value, Error> {
    let months = by
        .months
        .checked_mul(sign)
        .ok_or_else(|| fail("overflow"))?;
    let micros = by
        .micros
        .checked_mul(sign)
        .ok_or_else(|| fail("overflow"))?;
    let months_part = u32::try_from(months.unsigned_abs()).map_err(|_| fail("overflow"))?;
    let moved = if months >= 0 {
        dt.checked_add_months(Months::new(months_part))
    } else {
        dt.checked_sub_months(Months::new(months_part))
    }
    .ok_or_else(|| fail("date out of range"))?;
    moved
        .checked_add_signed(chrono::Duration::microseconds(micros))
        .map(moment)
        .ok_or_else(|| fail("date out of range"))
}

/// A day moves by whole days and months only, as Python's `date + timedelta` drops the rest.
fn shift_day(date: NaiveDate, by: IsoDuration, sign: i64) -> Result<Value, Error> {
    let months = by
        .months
        .checked_mul(sign)
        .ok_or_else(|| fail("overflow"))?;
    let micros = by
        .micros
        .checked_mul(sign)
        .ok_or_else(|| fail("overflow"))?;
    let months_part = u32::try_from(months.unsigned_abs()).map_err(|_| fail("overflow"))?;
    let moved = if months >= 0 {
        date.checked_add_months(Months::new(months_part))
    } else {
        date.checked_sub_months(Months::new(months_part))
    }
    .ok_or_else(|| fail("date out of range"))?;
    moved
        .checked_add_signed(chrono::Duration::days(micros.div_euclid(MICROS_PER_DAY)))
        .map(day)
        .ok_or_else(|| fail("date out of range"))
}

fn add_spans(a: IsoDuration, b: IsoDuration, sign: i64) -> Result<Value, Error> {
    let months = b
        .months
        .checked_mul(sign)
        .and_then(|b| a.months.checked_add(b))
        .ok_or_else(|| fail("overflow"))?;
    let micros = b
        .micros
        .checked_mul(sign)
        .and_then(|b| a.micros.checked_add(b))
        .ok_or_else(|| fail("overflow"))?;
    Ok(span(micros, months))
}

/// The `+` and `-` of dates and spans, or `None` when neither operand is one of them.
pub(super) fn date_arithmetic(
    left: &Value,
    right: &Value,
    sign: i64,
) -> Option<Result<Value, Error>> {
    let moment_of = |value: &Value| value.downcast_object_ref::<Moment>().map(|m| m.0);
    let day_of = |value: &Value| value.downcast_object_ref::<Day>().map(|d| d.0);
    let span_of = |value: &Value| value.downcast_object_ref::<Span>().map(|s| s.0);
    Some(
        match (
            moment_of(left),
            day_of(left),
            span_of(left),
            moment_of(right),
            day_of(right),
            span_of(right),
        ) {
            (Some(dt), _, _, _, _, Some(by)) => shift_moment(dt, by, sign),
            (_, Some(date), _, _, _, Some(by)) => shift_day(date, by, sign),
            (_, _, Some(a), _, _, Some(b)) => add_spans(a, b, sign),
            // A span plus a moment or a day, in either order (Python allows it for `+`).
            (_, _, Some(by), Some(dt), _, _) if sign == 1 => shift_moment(dt, by, 1),
            (_, _, Some(by), _, Some(date), _) if sign == 1 => shift_day(date, by, 1),
            (Some(a), _, _, Some(b), _, _) if sign == -1 => (a - b)
                .num_microseconds()
                .map(|micros| span(micros, 0))
                .ok_or_else(|| fail("date out of range")),
            (_, Some(a), _, _, Some(b), _) if sign == -1 => (a - b)
                .num_microseconds()
                .map(|micros| span(micros, 0))
                .ok_or_else(|| fail("date out of range")),
            (None, None, None, None, None, None) => return None,
            _ => Err(fail("operands do not support this operator")),
        },
    )
}

/// A span scaled by a whole number: `duration('P1D') * 7`.
pub(super) fn scale_span(by: IsoDuration, times: i64) -> Result<Value, Error> {
    Ok(span(
        by.micros
            .checked_mul(times)
            .ok_or_else(|| fail("overflow"))?,
        by.months
            .checked_mul(times)
            .ok_or_else(|| fail("overflow"))?,
    ))
}
