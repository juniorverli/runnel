//! Sub-schedule cadence (`interval_seconds`): uniform cron period parsing, validation against
//! the schedule period and run cap, and deadline-overlap warning helper.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::execution::{ConnectionLimits, Limits};
use serde_json::Value;

/// Top-level Connection field configuring sub-schedule repetition inside one scheduled request.
pub const INTERVAL_SECONDS_FIELD: &str = "interval_seconds";
/// Shortest allowed cadence in seconds.
pub const MIN_INTERVAL_SECONDS: u64 = 1;
/// Maximum number of runs one scheduled request may launch (`period / interval_seconds <= 60`).
pub const MAX_INTERVAL_RUNS: u64 = 60;
/// Implicit schedule when a Connection document omits `schedule`.
pub const DEFAULT_CRON_SCHEDULE: &str = "*/15 * * * *";
/// Diagnostic code emitted when `interval_seconds` violates its domain or schedule contract.
pub const INVALID_INTERVAL_CODE: &str = "RNL-INTERVAL-SECONDS-INVALID";

/// Validated sub-schedule interval configuration derived from a Connection document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntervalConfig {
    pub interval_seconds: u64,
    pub period_seconds: u64,
}

/// Parse and validate a single 5-field cron component (`minute`, `hour`, `dom`, `month`, `dow`)
/// into a membership bitmap indexed by value `0..=max`.
fn expand_cron_field(field: &str, min: u32, max: u32) -> Option<Vec<bool>> {
    if field.is_empty() {
        return None;
    }
    let mut active = vec![false; max as usize + 1];
    for item in field.split(',') {
        let mut step_parts = item.split('/');
        let base = step_parts.next()?;
        let step = match step_parts.next() {
            Some(raw) => {
                let parsed = raw.parse::<u32>().ok()?;
                if parsed == 0 || parsed > max {
                    return None;
                }
                parsed
            }
            None => 1,
        };
        if step_parts.next().is_some() {
            return None;
        }
        let (start, end) = if base == "*" {
            (min, max)
        } else if let Some((s, e)) = base.split_once('-') {
            let start = s.parse::<u32>().ok()?;
            let end = e.parse::<u32>().ok()?;
            if start < min || start > max || end < min || end > max || start >= end {
                return None;
            }
            (start, end)
        } else {
            let value = base.parse::<u32>().ok()?;
            if value < min || value > max {
                return None;
            }
            (value, value)
        };
        let mut v = start;
        while v <= end {
            active[v as usize] = true;
            v = v.checked_add(step)?;
        }
    }
    Some(active)
}

/// Uniform period in seconds of a five-field cron expression, or `None` when the expression is
/// invalid or does not fire at constant intervals across days.
///
/// When `schedule` is `None`, the default `*/15 * * * *` (900 seconds) is used.
pub fn schedule_period_seconds(schedule: Option<&str>) -> Option<u64> {
    uniform_schedule(schedule).map(|(period, _)| period)
}

/// The uniform period of a five-field cron expression and the offset of its first firing from
/// midnight UTC, both in seconds: `17 */6 * * *` is `(21600, 1020)`. `None` when the expression is
/// invalid or does not fire at constant intervals across days. A host that keeps its own timer
/// fires at `offset + k × period`, where the scheduler would.
pub fn uniform_schedule(schedule: Option<&str>) -> Option<(u64, u64)> {
    let expr = schedule.unwrap_or(DEFAULT_CRON_SCHEDULE);
    if !crate::validation::valid_schedule(expr) {
        return None;
    }
    let fields: Vec<_> = expr.split_ascii_whitespace().collect();
    if fields.len() != 5 {
        return None;
    }
    let minutes = expand_cron_field(fields[0], 0, 59)?;
    let hours = expand_cron_field(fields[1], 0, 23)?;
    let dom = expand_cron_field(fields[2], 1, 31)?;
    let months = expand_cron_field(fields[3], 1, 12)?;
    let dow = expand_cron_field(fields[4], 0, 7)?;

    let every_day_of_month = (1..=31).all(|day| dom[day]);
    let every_month = (1..=12).all(|month| months[month]);
    let every_day_of_week = (dow[0] || dow[7]) && (1..=6).all(|day| dow[day]);
    if !every_day_of_month || !every_month || !every_day_of_week {
        return None;
    }

    let mut offsets = Vec::new();
    for hour in 0..24u64 {
        if !hours[hour as usize] {
            continue;
        }
        for minute in 0..60u64 {
            if minutes[minute as usize] {
                offsets.push(hour * 60 + minute);
            }
        }
    }
    if offsets.is_empty() {
        return None;
    }
    let first = offsets[0] * 60;
    if offsets.len() == 1 {
        return Some((24 * 60 * 60, first));
    }
    let first_gap = offsets[1] - offsets[0];
    let wrap_gap = (offsets[0] + 24 * 60) - offsets[offsets.len() - 1];
    let uniform = offsets.windows(2).all(|w| w[1] - w[0] == first_gap) && wrap_gap == first_gap;
    uniform.then_some((first_gap * 60, first))
}

fn invalid_interval_diagnostic() -> Diagnostic {
    diagnostic(
        INVALID_INTERVAL_CODE,
        "connection",
        "/interval_seconds",
        "interval_seconds must be an integer >= 1 dividing the schedule's uniform period with at most 60 runs per request.",
    )
}

/// Validate and parse `interval_seconds` against the Connection document's `schedule`.
pub fn parse_interval_config(
    connection: &Value,
) -> std::result::Result<Option<IntervalConfig>, Diagnostic> {
    let Some(raw) = connection.get(INTERVAL_SECONDS_FIELD) else {
        return Ok(None);
    };
    let Some(interval) = raw.as_u64() else {
        return Err(invalid_interval_diagnostic());
    };
    if interval < MIN_INTERVAL_SECONDS {
        return Err(invalid_interval_diagnostic());
    }
    let schedule = match connection.get("schedule") {
        Some(Value::String(expr)) => {
            if !crate::validation::valid_schedule(expr) {
                // RNL-SCHEDULE-INVALID handles malformed schedules separately.
                return Ok(None);
            }
            Some(expr.as_str())
        }
        Some(_) => return Ok(None),
        None => None,
    };
    let Some(period) = schedule_period_seconds(schedule) else {
        return Err(invalid_interval_diagnostic());
    };
    if !period.is_multiple_of(interval) || (period / interval) > MAX_INTERVAL_RUNS {
        return Err(invalid_interval_diagnostic());
    }
    Ok(Some(IntervalConfig {
        interval_seconds: interval,
        period_seconds: period,
    }))
}

pub(crate) fn validate_interval_seconds(connection: &Value, errors: &mut Vec<Diagnostic>) {
    if let Err(error) = parse_interval_config(connection) {
        errors.push(error);
    }
}

/// Effective run deadline in seconds from the Connection's `limits.deadline_seconds` or the
/// default run limit.
pub(crate) fn run_deadline_seconds(connection: &Value) -> u64 {
    ConnectionLimits::from_connection(connection)
        .deadline_seconds
        .unwrap_or_else(|| Limits::run_default().elapsed.as_secs())
}
