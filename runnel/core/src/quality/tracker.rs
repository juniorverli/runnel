//! The streaming state of the checks of one run, and what evaluating it gives. The state is a few
//! counters per checked stream: a record is read and dropped, never kept, so the memory a run uses
//! for its checks does not grow with the records.
use super::{
    CODE_FRESHNESS, CODE_MIN_RECORDS, CODE_NOT_NULL, CODE_VALID_RECORDS, MAX_RESULTS, OnFail,
    QualityConfig, StreamQuality,
};
use crate::execution::SchemaValidation;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// How one evaluation of a check ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    Pass,
    /// The check failed and its `on_fail` is `warn`: recorded, and the commit goes on.
    Warn,
    /// The check failed and its `on_fail` is `fail`: the commit stops.
    Fail,
}

/// One check of one commit unit of one stream.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QualityResult {
    /// The stream key.
    pub stream: String,
    /// `min_records`, `not_null`, `freshness` or `valid_records`.
    pub check: String,
    /// The commit unit of the stream in this run, from 1: a run that checkpoints has one per
    /// checkpoint, and a run that does not has one.
    pub unit: u32,
    pub status: CheckStatus,
    pub on_fail: OnFail,
    /// The registered diagnostic code of a check that did not pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub observed: Value,
    pub expected: Value,
}

/// What a run evaluated: every check of every commit unit, in the order they were evaluated.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QualityReport {
    pub results: Vec<QualityResult>,
    /// Passing results left out once [`MAX_RESULTS`] were kept. A warning or a failure is always kept.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub truncated: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl QualityReport {
    /// Whether a check with `on_fail: fail` did not pass.
    #[must_use]
    pub fn failed(&self) -> bool {
        self.results
            .iter()
            .any(|result| result.status == CheckStatus::Fail)
    }

    /// The results that did not pass.
    pub fn problems(&self) -> impl Iterator<Item = &QualityResult> {
        self.results
            .iter()
            .filter(|result| result.status != CheckStatus::Pass)
    }

    /// The registered codes of the failed checks, once each, in order.
    #[must_use]
    pub fn failed_codes(&self) -> Vec<&'static str> {
        let mut codes: Vec<&'static str> = Vec::new();
        for result in &self.results {
            let code = match (result.status, result.check.as_str()) {
                (CheckStatus::Fail, "min_records") => CODE_MIN_RECORDS,
                (CheckStatus::Fail, "not_null") => CODE_NOT_NULL,
                (CheckStatus::Fail, "freshness") => CODE_FRESHNESS,
                (CheckStatus::Fail, "valid_records") => CODE_VALID_RECORDS,
                _ => continue,
            };
            if !codes.contains(&code) {
                codes.push(code);
            }
        }
        codes
    }
}

/// What the run's validation of a stream counted, cumulative: the numbers `valid_records` reads.
#[derive(Clone, Copy, Debug, Default)]
struct ValidationCounts {
    examined: u64,
    mismatching: u64,
    rows_with_nulled_values: u64,
}

impl ValidationCounts {
    fn of(validation: &SchemaValidation) -> Self {
        let count = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
        Self {
            examined: count(validation.examined),
            mismatching: count(validation.mismatching),
            rows_with_nulled_values: count(validation.rows_with_nulled_values),
        }
    }

    /// What was counted after `earlier`, a snapshot of the same run.
    fn since(self, earlier: Self) -> Self {
        Self {
            examined: self.examined.saturating_sub(earlier.examined),
            mismatching: self.mismatching.saturating_sub(earlier.mismatching),
            rows_with_nulled_values: self
                .rows_with_nulled_values
                .saturating_sub(earlier.rows_with_nulled_values),
        }
    }

    /// The records counted invalid: the larger of the two numbers, as
    /// [`SchemaValidation::invalid_records`] counts.
    fn invalid(self) -> u64 {
        self.mismatching.max(self.rows_with_nulled_values)
    }
}

/// The counters of one checked stream: the commit unit being read.
#[derive(Clone, Debug)]
pub struct StreamTracker {
    key: String,
    config: QualityConfig,
    records: u64,
    nulls: Vec<u64>,
    newest: Option<DateTime<Utc>>,
    unparsable: u64,
    /// Timestamps later than the start of the run plus [`CLOCK_SKEW_ALLOWANCE`].
    future: u64,
    unit: u32,
    /// The run's validation of the stream as of its latest snapshot, and as of the end of the
    /// previous unit: their difference is what the unit being read validated.
    validated: ValidationCounts,
    validated_before_unit: ValidationCounts,
}

impl StreamTracker {
    fn new(stream: &StreamQuality) -> Self {
        Self {
            key: stream.key.clone(),
            nulls: vec![
                0;
                stream
                    .config
                    .not_null
                    .as_ref()
                    .map_or(0, |check| check.fields.len())
            ],
            config: stream.config.clone(),
            records: 0,
            newest: None,
            unparsable: 0,
            future: 0,
            unit: 0,
            validated: ValidationCounts::default(),
            validated_before_unit: ValidationCounts::default(),
        }
    }

    /// Count a page of records into the unit being read. `now` is the start of the run.
    pub fn observe(&mut self, records: &[Value], now: DateTime<Utc>) {
        self.records = self.records.saturating_add(records.len() as u64);
        if self.config.not_null.is_none() && self.config.freshness.is_none() {
            return;
        }
        for record in records {
            if let Some(check) = &self.config.not_null {
                for (field, nulls) in check.fields.iter().zip(&mut self.nulls) {
                    if field.find(record).is_null() {
                        *nulls = nulls.saturating_add(1);
                    }
                }
            }
            if let Some(check) = &self.config.freshness {
                match check.field.find(record).value().and_then(timestamp) {
                    // A value far ahead of the run is a clock error: it says nothing of how
                    // fresh the data is, and it must not hide stale records beside it.
                    Some(instant) if instant > now + CLOCK_SKEW_ALLOWANCE => {
                        self.future = self.future.saturating_add(1);
                    }
                    Some(instant) => {
                        self.newest =
                            Some(self.newest.map_or(instant, |newest| newest.max(instant)));
                    }
                    None => self.unparsable = self.unparsable.saturating_add(1),
                }
            }
        }
    }

    /// Whether the unit being read holds a record.
    #[must_use]
    pub fn has_records(&self) -> bool {
        self.records > 0
    }

    /// The most bytes this tracker keeps, whatever the records it has seen: its counters and
    /// the stream key and configuration.
    #[must_use]
    pub fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.key.capacity()
            + self.nulls.capacity() * std::mem::size_of::<u64>()
    }

    /// Evaluate the unit being read against `now` and start the next one.
    fn evaluate(&mut self, now: DateTime<Utc>) -> Vec<QualityResult> {
        self.unit += 1;
        let (records, unparsable, future, newest) =
            (self.records, self.unparsable, self.future, self.newest);
        let nulls = std::mem::take(&mut self.nulls);
        self.nulls = vec![0; nulls.len()];
        (self.records, self.unparsable, self.future, self.newest) = (0, 0, 0, None);
        let validated = self.validated.since(self.validated_before_unit);
        self.validated_before_unit = self.validated;
        let result =
            |check: &str, on_fail: OnFail, passed: bool, code, observed, expected| QualityResult {
                stream: self.key.clone(),
                check: check.to_owned(),
                unit: self.unit,
                status: match (passed, on_fail) {
                    (true, _) => CheckStatus::Pass,
                    (false, OnFail::Warn) => CheckStatus::Warn,
                    (false, OnFail::Fail) => CheckStatus::Fail,
                },
                on_fail,
                code: (!passed).then(|| String::from(code)),
                observed,
                expected,
            };
        let mut results = Vec::new();
        if let Some(check) = &self.config.min_records {
            results.push(result(
                "min_records",
                check.on_fail,
                records >= check.count,
                CODE_MIN_RECORDS,
                json!({"records": records}),
                json!({"min_records": check.count}),
            ));
        }
        if let Some(check) = &self.config.not_null {
            let counts = check
                .fields
                .iter()
                .zip(&nulls)
                .map(|(field, count)| (field.as_str().to_owned(), json!(count)))
                .collect::<serde_json::Map<_, _>>();
            results.push(result(
                "not_null",
                check.on_fail,
                nulls.iter().all(|count| *count == 0),
                CODE_NOT_NULL,
                json!({"records": records, "null_counts": counts}),
                json!({"fields": check.fields.iter().map(super::FieldPath::as_str).collect::<Vec<_>>()}),
            ));
        }
        if let Some(check) = &self.config.freshness {
            let age = newest.map(|newest| now.signed_duration_since(newest));
            results.push(result(
                "freshness",
                check.on_fail,
                age.is_some_and(|age| age <= check.max_age),
                CODE_FRESHNESS,
                json!({
                    "records": records,
                    "newest": newest.map(|newest| newest.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                    "age_seconds": age.map(|age| age.num_seconds()),
                    "unreadable_values": unparsable,
                    "future_values": future,
                }),
                json!({"field": check.field.as_str(), "max_age_seconds": check.max_age.num_seconds()}),
            ));
        }
        if let Some(check) = &self.config.valid_records {
            // The records the unit was judged on: those the destination received, or those the
            // schema examined when more (a filter may drop records after they were examined).
            let judged = records.max(validated.examined);
            let invalid = validated.invalid();
            let ratio = if judged == 0 {
                0.0
            } else {
                invalid as f64 / judged as f64
            };
            results.push(result(
                "valid_records",
                check.on_fail,
                ratio <= check.max_invalid_ratio,
                CODE_VALID_RECORDS,
                json!({
                    "records": judged,
                    "examined": validated.examined,
                    "mismatching": validated.mismatching,
                    "rows_with_nulled_values": validated.rows_with_nulled_values,
                    "invalid_records": invalid,
                    "invalid_ratio": (ratio * 1_000_000.0).round() / 1_000_000.0,
                }),
                json!({"max_invalid_ratio": check.max_invalid_ratio}),
            ));
        }
        results
    }
}

/// How far past the start of the run a `freshness` timestamp may lie and still count: the skew
/// between the clock of the source and the clock of the run. A later value is set aside as a
/// clock error, counted in `future_values`, and is never the newest.
pub const CLOCK_SKEW_ALLOWANCE: chrono::Duration = chrono::Duration::minutes(5);

/// A timestamp as a record holds it: RFC 3339, an offset-free date and time read as UTC, or a
/// date alone read as the start of that day in UTC.
fn timestamp(value: &Value) -> Option<DateTime<Utc>> {
    let text = value.as_str()?;
    DateTime::parse_from_rfc3339(text)
        .map(|instant| instant.with_timezone(&Utc))
        .ok()
        .or_else(|| crate::time::parse_naive_timestamp(text).map(|naive| naive.and_utc()))
        .or_else(|| {
            chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
                .ok()
                .and_then(|date| date.and_hms_opt(0, 0, 0))
                .map(|naive| naive.and_utc())
        })
}

/// The checks of one run while it reads: the counters of each checked stream and the results so far.
#[derive(Debug)]
pub struct QualityRun {
    now: DateTime<Utc>,
    streams: BTreeMap<usize, StreamTracker>,
    report: QualityReport,
}

impl QualityRun {
    pub(super) fn new(streams: &BTreeMap<usize, StreamQuality>, now: DateTime<Utc>) -> Self {
        Self {
            now,
            streams: streams
                .iter()
                .map(|(index, stream)| (*index, StreamTracker::new(stream)))
                .collect(),
            report: QualityReport::default(),
        }
    }

    /// Whether the stream at `index` has checks.
    #[must_use]
    pub fn checks(&self, index: usize) -> bool {
        self.streams.contains_key(&index)
    }

    /// Take the run's validation numbers so far (cumulative, by source index): what the checked
    /// streams validated, read by their `valid_records` check when the unit ends.
    pub fn schema_validations(&mut self, validations: &BTreeMap<usize, SchemaValidation>) {
        for (index, validation) in validations {
            if let Some(stream) = self.streams.get_mut(index) {
                stream.validated = ValidationCounts::of(validation);
            }
        }
    }

    /// Count a page of the stream at `index`; a stream with no checks is not counted.
    pub fn observe(&mut self, index: usize, records: &[Value]) {
        if let Some(stream) = self.streams.get_mut(&index) {
            stream.observe(records, self.now);
        }
    }

    /// End the commit unit of the stream at `index` (a checkpoint) and evaluate it. Returns
    /// whether a check with `on_fail: fail` did not pass.
    pub fn end_unit(&mut self, index: usize) -> bool {
        let now = self.now;
        let Some(stream) = self.streams.get_mut(&index) else {
            return false;
        };
        let results = stream.evaluate(now);
        self.keep(results)
    }

    /// End the run: evaluate the unit each stream still holds. A stream that checkpointed and
    /// read nothing since has no unit left; one that never checkpointed has its whole run.
    /// Returns the report and whether a check with `on_fail: fail` did not pass in it.
    #[must_use]
    pub fn finish(mut self) -> (QualityReport, bool) {
        let now = self.now;
        let mut failed = self.report.failed();
        let mut results = Vec::new();
        for stream in self.streams.values_mut() {
            if stream.unit == 0 || stream.has_records() {
                results.extend(stream.evaluate(now));
            }
        }
        failed |= self.keep(results);
        (self.report, failed)
    }

    /// The results so far, for a run a failed check stopped.
    #[must_use]
    pub fn into_report(self) -> QualityReport {
        self.report
    }

    fn keep(&mut self, results: Vec<QualityResult>) -> bool {
        #[cfg(feature = "otel")]
        let phase = crate::telemetry::Phase::start("runnel.quality.check");
        let mut failed = false;
        for result in results {
            #[cfg(feature = "otel")]
            crate::telemetry::quality_check(&result.check, result.status);
            failed |= result.status == CheckStatus::Fail;
            if result.status == CheckStatus::Pass && self.report.results.len() >= MAX_RESULTS {
                self.report.truncated += 1;
            } else {
                self.report.results.push(result);
            }
        }
        #[cfg(feature = "otel")]
        phase.finish(failed);
        failed
    }

    /// The most bytes the counters of every checked stream keep.
    #[must_use]
    pub fn retained_bytes(&self) -> usize {
        self.streams
            .values()
            .map(StreamTracker::retained_bytes)
            .sum()
    }
}
