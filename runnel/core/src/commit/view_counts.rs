//! Counts per day from the commit pointer alone: what `runnel repair plan --count metadata` shows.
//!
//! Every object of a stream's view is an `ObjectRef` with its row count, and the path of an object
//! of a date-partitioned stream holds one `partition_date=YYYY-MM-DD` segment. Summing by that day
//! needs no data file and no request: one read of the pointer and of the view's segments.
use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Duration as Days, NaiveDate, NaiveTime, Utc};

use super::{CommitControlPort, CommitError, CommitPointer, ObjectRef, view_objects};
use crate::date_partitioning::PartitionDate;

/// Objects and rows of one day, or of the objects that name no day.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DayCount {
    pub objects: u64,
    pub rows: u64,
}

impl DayCount {
    fn add(&mut self, object: &ObjectRef) {
        self.objects += 1;
        self.rows = self.rows.saturating_add(object.records);
    }
}

/// A stream's committed view, summed by the day its object paths name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ViewCounts {
    /// The days some object names, with their counts.
    pub days: BTreeMap<NaiveDate, DayCount>,
    /// Objects whose path names no day: all of them for a stream without date partitioning.
    pub undated: DayCount,
}

impl ViewCounts {
    /// Objects and rows of the whole view.
    pub fn total(&self) -> DayCount {
        self.days
            .values()
            .fold(self.undated, |total, day| DayCount {
                objects: total.objects + day.objects,
                rows: total.rows.saturating_add(day.rows),
            })
    }
}

/// The day an object path names: its `partition_date=` segment. A path with none, with more than
/// one, or with a date that is not canonical names no day.
pub fn object_day(path: &str) -> Option<NaiveDate> {
    let mut segments = path
        .split('/')
        .filter(|segment| segment.starts_with("partition_date="));
    let (Some(segment), None) = (segments.next(), segments.next()) else {
        return None;
    };
    let day = PartitionDate::parse_path_segment(segment)?;
    NaiveDate::parse_from_str(&day.column_value(), "%Y-%m-%d").ok()
}

/// The counts of `stream`'s view in `pointer`, `None` when the pointer holds no view of it.
///
/// # Errors
/// `ViewMaterializationLimitExceeded` for a view too large to list, and `InvalidPointer` for a
/// segment that is missing or corrupt.
pub fn count_view_by_day(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    stream: &str,
    pointer: &CommitPointer,
    timeout: Duration,
) -> Result<Option<ViewCounts>, CommitError> {
    let Some(view) = pointer.streams.get(stream) else {
        return Ok(None);
    };
    let mut counts = ViewCounts::default();
    for object in view_objects(store, connection_id, stream, view, timeout)? {
        match object_day(&object.path) {
            Some(day) => counts.days.entry(day).or_default().add(&object),
            None => counts.undated.add(&object),
        }
    }
    Ok(Some(counts))
}

/// What the plan says of one day of the range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DayFlag {
    /// No row on the day.
    Empty,
    /// Fewer rows than the low ratio times the median of the days that have rows.
    Low,
}

/// One UTC day of the range, with what the view holds for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DayRow {
    pub day: NaiveDate,
    pub count: DayCount,
    pub flag: Option<DayFlag>,
}

/// A run of consecutive flagged days, as a range that can be planned on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Gap {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub days: u64,
}

/// The days of a range read from a view's counts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DayAnalysis {
    /// Every UTC day of the range, oldest first.
    pub days: Vec<DayRow>,
    /// The median of the rows of the days in the range that have rows, rounded down.
    pub median_rows: Option<u64>,
    /// The earliest day of the whole view with rows.
    pub first_day_with_rows: Option<NaiveDate>,
    /// Days from the start date's day to `first_day_with_rows`, `0` when it is not later.
    pub days_missing_before_first: Option<u64>,
    /// Rows on days before the start date's day.
    pub rows_before_start_date: Option<u64>,
    /// Objects and rows of the days in the range.
    pub totals: DayCount,
    pub gaps: Vec<Gap>,
}

/// The UTC days `[from, to)` touches, oldest first: the day of `from` to the day of the last
/// instant before `to`. Empty for an empty range.
pub fn range_days(from: DateTime<Utc>, to: DateTime<Utc>) -> Vec<NaiveDate> {
    if to <= from {
        return Vec::new();
    }
    let last = (to - Days::nanoseconds(1)).date_naive();
    let mut days = Vec::new();
    let mut day = from.date_naive();
    while day <= last {
        days.push(day);
        let Some(next) = day.succ_opt() else { break };
        day = next;
    }
    days
}

/// Read `counts` over the range `[from, to)`: flag the empty and low days and list the gaps.
/// `low_ratio` is the fraction of the median under which a day with rows is `low`.
pub fn analyze_days(
    counts: &ViewCounts,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    start_date: Option<DateTime<Utc>>,
    low_ratio: f64,
) -> DayAnalysis {
    let days = range_days(from, to);
    let of_day = |day: &NaiveDate| counts.days.get(day).copied().unwrap_or_default();
    let mut with_rows: Vec<u64> = days
        .iter()
        .map(|day| of_day(day).rows)
        .filter(|rows| *rows > 0)
        .collect();
    with_rows.sort_unstable();
    let median_rows = median(&with_rows);
    let threshold = median_rows.map(|median| median as f64 * low_ratio);
    let rows: Vec<DayRow> = days
        .iter()
        .map(|day| {
            let count = of_day(day);
            let flag = if count.rows == 0 {
                Some(DayFlag::Empty)
            } else if threshold.is_some_and(|threshold| (count.rows as f64) < threshold) {
                Some(DayFlag::Low)
            } else {
                None
            };
            DayRow {
                day: *day,
                count,
                flag,
            }
        })
        .collect();
    let first_day_with_rows = counts
        .days
        .iter()
        .find(|(_, count)| count.rows > 0)
        .map(|(day, _)| *day);
    let start_day = start_date.map(|start| start.date_naive());
    let totals = rows
        .iter()
        .fold(DayCount::default(), |total, row| DayCount {
            objects: total.objects + row.count.objects,
            rows: total.rows.saturating_add(row.count.rows),
        });
    DayAnalysis {
        gaps: gaps(&rows, from, to),
        median_rows,
        days_missing_before_first: start_day.zip(first_day_with_rows).map(|(start, first)| {
            u64::try_from((first - start).num_days().max(0)).unwrap_or_default()
        }),
        rows_before_start_date: start_day.map(|start| {
            counts
                .days
                .range(..start)
                .map(|(_, count)| count.rows)
                .fold(0, u64::saturating_add)
        }),
        first_day_with_rows,
        totals,
        days: rows,
    }
}

fn median(sorted: &[u64]) -> Option<u64> {
    let middle = sorted.len() / 2;
    match sorted.len() {
        0 => None,
        len if len % 2 == 1 => Some(sorted[middle]),
        _ => Some(
            u64::try_from((u128::from(sorted[middle - 1]) + u128::from(sorted[middle])) / 2)
                .unwrap_or(u64::MAX),
        ),
    }
}

/// Runs of consecutive flagged days, clipped to the range so each can be given to the plan as
/// `--from` and `--to`.
fn gaps(rows: &[DayRow], from: DateTime<Utc>, to: DateTime<Utc>) -> Vec<Gap> {
    let midnight = |day: NaiveDate| day.and_time(NaiveTime::MIN).and_utc();
    let mut gaps = Vec::new();
    let mut open: Option<(NaiveDate, NaiveDate, u64)> = None;
    let close = |run: (NaiveDate, NaiveDate, u64), gaps: &mut Vec<Gap>| {
        let (first, last, days) = run;
        gaps.push(Gap {
            from: midnight(first).max(from),
            to: midnight(last.succ_opt().unwrap_or(last)).min(to),
            days,
        });
    };
    for row in rows {
        match (row.flag, open.as_mut()) {
            (Some(_), Some(run)) => {
                run.1 = row.day;
                run.2 += 1;
            }
            (Some(_), None) => open = Some((row.day, row.day, 1)),
            (None, _) => {
                if let Some(run) = open.take() {
                    close(run, &mut gaps);
                }
            }
        }
    }
    if let Some(run) = open {
        close(run, &mut gaps);
    }
    gaps
}

#[cfg(test)]
#[path = "../../tests/unit/commit/view_counts/tests.rs"]
mod tests;
