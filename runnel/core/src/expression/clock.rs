//! Dates in expressions: reading a date text, and moving a date by a fixed duration.
use super::{Expr, Result, invalid, quoted};
use chrono::{DateTime, Months, NaiveDate, Utc};

pub(crate) fn parse_datetime(s: &str) -> Result<DateTime<Utc>> {
    // chrono's RFC 3339 also reads a space before the time, so Python's `str(datetime)`
    // (`2026-10-16 12:00:00.123456+00:00`) reads back here.
    if let Ok(d) = DateTime::parse_from_rfc3339(s) {
        return Ok(d.with_timezone(&Utc));
    }
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(d.and_hms_opt(0, 0, 0).ok_or_else(invalid)?.and_utc());
    }
    for format in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"] {
        if let Ok(d) = chrono::NaiveDateTime::parse_from_str(s, format) {
            return Ok(d.and_utc());
        }
    }
    // An offset without the colon (`+0000`), which RFC 3339 does not allow.
    for format in ["%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S%.f%z"] {
        if let Ok(d) = DateTime::parse_from_str(s, format) {
            return Ok(d.with_timezone(&Utc));
        }
    }
    if let Ok(seconds) = s.parse::<i64>() {
        return DateTime::from_timestamp(seconds, 0).ok_or_else(invalid);
    }
    Err(invalid())
}

/// How far a date moves: a fixed span, or calendar months (`P11M`, `P1Y`), which clamp to the
/// last day of a shorter month as Python's `isodate` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shift {
    Micros(i64),
    Months(i32),
}

impl Shift {
    pub(crate) fn apply(self, date: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::Micros(micros) => date.checked_add_signed(chrono::Duration::microseconds(micros)),
            Self::Months(months) if months >= 0 => {
                date.checked_add_months(Months::new(months.unsigned_abs()))
            }
            Self::Months(months) => date.checked_sub_months(Months::new(months.unsigned_abs())),
        }
    }

    /// `PnM` and `PnY` (no time part), at most 1200 months; every other form is a fixed span.
    fn parse(text: &str, sign: i64) -> Result<Self> {
        let months = text
            .strip_prefix('P')
            .and_then(|t| match (t.strip_suffix('M'), t.strip_suffix('Y')) {
                (Some(n), _) => n.parse::<i32>().ok(),
                (_, Some(n)) => n.parse::<i32>().ok().and_then(|n| n.checked_mul(12)),
                _ => None,
            })
            .filter(|n| (1..=1200).contains(n));
        match months {
            Some(n) => Ok(Self::Months(n * sign as i32)),
            None => crate::time::fixed_span(text, false)
                .map_err(|_| invalid())?
                .num_microseconds()
                .map(|micros| Self::Micros(sign * micros))
                .ok_or_else(invalid),
        }
    }
}

impl Expr {
    /// `str_to_datetime(<expression>)` and `<expression>[:n]`.
    pub(super) fn parse_date_forms(s: &str, depth: usize, page: bool) -> Result<Option<Self>> {
        if let Some(inner) = s
            .strip_prefix("str_to_datetime(")
            .and_then(|s| s.strip_suffix(')'))
        {
            return Ok(Some(Self::StrToDatetime(Box::new(Self::parse_depth(
                inner.trim(),
                depth + 1,
                page,
            )?))));
        }
        // `<expression>[:n]`, the first characters of a string.
        if let Some((head, count)) = s
            .strip_suffix(']')
            .and_then(|s| s.rsplit_once("[:"))
            .filter(|(head, count)| {
                !head.is_empty() && !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit())
            })
            && let Ok(count) = count.parse::<usize>()
            && count <= 64
        {
            return Ok(Some(Self::Head(
                Box::new(Self::parse_depth(head.trim(), depth + 1, page)?),
                count,
            )));
        }
        Ok(None)
    }
}

impl Expr {
    /// `<clock or date> (+|-) duration('<ISO-8601>')`, in parentheses or not, with an optional
    /// `.strftime('<format>')` after the parentheses: a date moved by one fixed duration. The
    /// date is `today_utc()`, `now_utc()` or `str_to_datetime(<expression>)`. `None` when `s`
    /// is not of this shape at all.
    pub(super) fn parse_shift(s: &str, depth: usize, page: bool) -> Result<Option<Self>> {
        let (inner, rest) = match s.strip_prefix('(') {
            Some(group) => {
                // The parenthesis that closes the group.
                let mut open = 1usize;
                let Some(close) = group.char_indices().find_map(|(index, c)| {
                    match c {
                        '(' => open += 1,
                        ')' => open -= 1,
                        _ => {}
                    }
                    (open == 0).then_some(index)
                }) else {
                    return Ok(None);
                };
                (&group[..close], group[close + 1..].trim())
            }
            None => (s, ""),
        };
        // The last ` + duration(` or ` - duration(` is the shift; what precedes it is the date.
        let Some((at, sign)) = [(" - duration(", -1i64), (" + duration(", 1)]
            .into_iter()
            .filter_map(|(marker, sign)| inner.rfind(marker).map(|at| (at, sign)))
            .max_by_key(|(at, _)| *at)
        else {
            return Ok(None);
        };
        let (base, call) = (inner[..at].trim(), inner[at + 3..].trim());
        let Some(text) = call
            .strip_prefix("duration(")
            .and_then(|c| c.strip_suffix(')'))
            .and_then(|c| quoted(c.trim()))
        else {
            return Ok(None);
        };
        let base = Self::parse_depth(base, depth + 1, page)?;
        if !matches!(base, Self::Today | Self::Now | Self::StrToDatetime(_)) {
            return Err(invalid());
        }
        let shifted = Self::Shift(Box::new(base), Shift::parse(text, sign)?);
        match rest {
            "" => Ok(Some(shifted)),
            rest => {
                // Only a parenthesised date takes a method.
                if !s.starts_with('(') {
                    return Err(invalid());
                }
                let format = rest
                    .strip_prefix(".strftime(")
                    .and_then(|r| r.strip_suffix(')'))
                    .and_then(|r| quoted(r.trim()))
                    .filter(|f| super::datetime_format_ok(f))
                    .ok_or_else(invalid)?;
                Ok(Some(Self::Format(Box::new(shifted), format.into())))
            }
        }
    }
}
