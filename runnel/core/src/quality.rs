//! Data-quality checks on what a run is about to commit (see `docs/reference/quality-checks.md`).
//!
//! A stream declares up to four checks, in its Pipeline entry or as defaults in its source
//! manifest: `min_records` (the least records the commit unit holds), `not_null` (field paths that
//! no record may leave null), `freshness` (the newest value of a timestamp field is no older
//! than a duration) and `valid_records` (the share of records that do not match the declared
//! schema or had a value written as null stays within a ratio). Each check says what a failure does: `on_fail: fail` (the default) stops the
//! commit, so the previous committed result and the cursor stay, and `on_fail: warn` records the
//! failure and lets the commit go on.
//!
//! This module holds the configuration and its validation, the streaming evaluation state (counters
//! only: no record is kept) and the results a run reports. The sink wrapper that feeds the counters
//! is `execution::quality_sink`.
use crate::diagnostics::{Diagnostic, diagnostic};
use chrono::TimeDelta;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

mod path;
mod record;
mod tracker;

pub use path::FieldPath;
pub use record::{QualityRecord, record_path};
pub use tracker::{CheckStatus, QualityReport, QualityResult, QualityRun, StreamTracker};

/// The stream field of a Pipeline (and of a manifest stream) that declares the checks.
pub const QUALITY_FIELD: &str = "quality";
/// The key of the lowered source's `metadata` that holds the manifest streams' default checks, as a
/// list of `{namespace, name, quality}`.
pub const DEFAULTS_METADATA: &str = "runnel_quality";
/// The checks a `quality` block may hold.
pub const QUALITY_CHECKS: &[&str] = &["min_records", "not_null", "freshness", "valid_records"];

/// The code of a malformed `quality` block.
pub const CODE_CONFIG: &str = "RNL-QUALITY-CONFIG-INVALID";
/// The code of a `min_records` check that failed or warned.
pub const CODE_MIN_RECORDS: &str = "RNL-QUALITY-MIN-RECORDS-FAILED";
/// The code of a `not_null` check that failed or warned.
pub const CODE_NOT_NULL: &str = "RNL-QUALITY-NOT-NULL-FAILED";
/// The code of a `freshness` check that failed or warned.
pub const CODE_FRESHNESS: &str = "RNL-QUALITY-FRESHNESS-FAILED";
/// The code of a `valid_records` check that failed or warned.
pub const CODE_VALID_RECORDS: &str = "RNL-QUALITY-VALID-RECORDS-FAILED";
/// The code of a `quality` block on a stream of a source family that has its own document format.
pub const CODE_SOURCE_UNSUPPORTED: &str = "RNL-QUALITY-SOURCE-UNSUPPORTED";
/// The returned and persisted code when a failed check stops a commit.
pub const CODE_CHECK_FAILED: &str = "RNL-QUALITY-CHECK-FAILED";

/// The most records `min_records.count` may name.
pub const MAX_MIN_RECORDS: u64 = 1_000_000_000_000;
/// The most paths one `not_null` check lists.
pub const MAX_NOT_NULL_FIELDS: usize = 32;
/// The shortest and the longest `freshness.max_age`.
pub const MIN_MAX_AGE: TimeDelta = TimeDelta::seconds(1);
pub const MAX_MAX_AGE: TimeDelta = TimeDelta::days(3660);
/// The most results one run keeps; later passing results are counted in `truncated` instead.
pub const MAX_RESULTS: usize = 200;

/// What a failed check does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFail {
    /// Stop the commit: the previous committed result and the cursor stay.
    #[default]
    Fail,
    /// Record the failure and let the commit go on.
    Warn,
}

impl OnFail {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::Warn => "warn",
        }
    }
}

/// `min_records`: the commit unit holds at least `count` records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MinRecords {
    pub count: u64,
    pub on_fail: OnFail,
}

/// `not_null`: no record leaves any of `fields` null or absent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotNull {
    pub fields: Vec<FieldPath>,
    pub on_fail: OnFail,
}

/// `freshness`: the newest value of `field` is at most `max_age` before the run started.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Freshness {
    pub field: FieldPath,
    pub max_age: TimeDelta,
    pub on_fail: OnFail,
}

/// `valid_records`: at most `max_invalid_ratio` of the records of the commit unit do not match the
/// stream's declared schema or had a value written as null. The ratio is `0` unless given: no
/// record may be invalid.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ValidRecords {
    pub max_invalid_ratio: f64,
    pub on_fail: OnFail,
}

/// The checks of one stream.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QualityConfig {
    pub min_records: Option<MinRecords>,
    pub not_null: Option<NotNull>,
    pub freshness: Option<Freshness>,
    pub valid_records: Option<ValidRecords>,
}

fn config_error(path: &str, message: &'static str) -> Diagnostic {
    diagnostic(CODE_CONFIG, "pipeline", path, message)
}

fn on_fail_of(
    object: &Map<String, Value>,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<OnFail> {
    match object.get("on_fail") {
        None => Some(OnFail::Fail),
        Some(Value::String(text)) if text == "fail" => Some(OnFail::Fail),
        Some(Value::String(text)) if text == "warn" => Some(OnFail::Warn),
        Some(_) => {
            errors.push(config_error(
                &format!("{path}/on_fail"),
                "on_fail must be the string fail or warn.",
            ));
            None
        }
    }
}

fn check_object<'a>(
    block: &'a Value,
    path: &str,
    allowed: &[&str],
    errors: &mut Vec<Diagnostic>,
) -> Option<&'a Map<String, Value>> {
    let Some(object) = block.as_object() else {
        errors.push(config_error(path, "This check must be an object."));
        return None;
    };
    for key in object.keys().filter(|key| !allowed.contains(&key.as_str())) {
        errors.push(config_error(
            &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
            "This check does not take this field.",
        ));
    }
    Some(object)
}

fn parse_min_records(
    block: &Value,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<MinRecords> {
    let object = check_object(block, path, &["count", "on_fail"], errors)?;
    let count = object
        .get("count")
        .and_then(Value::as_u64)
        .filter(|count| (1..=MAX_MIN_RECORDS).contains(count));
    if count.is_none() {
        errors.push(config_error(
            &format!("{path}/count"),
            "min_records.count must be a whole number from 1 to 1000000000000.",
        ));
    }
    let on_fail = on_fail_of(object, path, errors);
    Some(MinRecords {
        count: count?,
        on_fail: on_fail?,
    })
}

fn parse_not_null(block: &Value, path: &str, errors: &mut Vec<Diagnostic>) -> Option<NotNull> {
    let object = check_object(block, path, &["fields", "on_fail"], errors)?;
    let fields_path = format!("{path}/fields");
    let listed = object
        .get("fields")
        .and_then(Value::as_array)
        .filter(|list| (1..=MAX_NOT_NULL_FIELDS).contains(&list.len()));
    let Some(listed) = listed else {
        errors.push(config_error(
            &fields_path,
            "not_null.fields must be a list of 1 to 32 field paths.",
        ));
        let _ = on_fail_of(object, path, errors);
        return None;
    };
    let mut fields = Vec::with_capacity(listed.len());
    let mut valid = true;
    for (index, entry) in listed.iter().enumerate() {
        match entry.as_str().and_then(FieldPath::parse) {
            Some(field) if fields.contains(&field) => {
                valid = false;
                errors.push(config_error(
                    &format!("{fields_path}/{index}"),
                    "A field path may be listed once.",
                ));
            }
            Some(field) => fields.push(field),
            None => {
                valid = false;
                errors.push(config_error(
                    &format!("{fields_path}/{index}"),
                    "A field path is a column name or a JSON Pointer such as /customer/id, of at most 256 bytes and 8 segments.",
                ));
            }
        }
    }
    let on_fail = on_fail_of(object, path, errors);
    valid.then_some(())?;
    Some(NotNull {
        fields,
        on_fail: on_fail?,
    })
}

fn parse_freshness(block: &Value, path: &str, errors: &mut Vec<Diagnostic>) -> Option<Freshness> {
    let object = check_object(block, path, &["field", "max_age", "on_fail"], errors)?;
    let field = object
        .get("field")
        .and_then(Value::as_str)
        .and_then(FieldPath::parse);
    if field.is_none() {
        errors.push(config_error(
            &format!("{path}/field"),
            "freshness.field is a column name or a JSON Pointer such as /customer/updated_at, of at most 256 bytes and 8 segments.",
        ));
    }
    let max_age = object
        .get("max_age")
        .and_then(Value::as_str)
        .and_then(|text| crate::time::fixed_span(text, false).ok())
        .filter(|span| (MIN_MAX_AGE..=MAX_MAX_AGE).contains(span));
    if max_age.is_none() {
        errors.push(config_error(
            &format!("{path}/max_age"),
            "freshness.max_age must be an ISO 8601 duration such as PT6H, from PT1S to P3660D, with no months or years.",
        ));
    }
    let on_fail = on_fail_of(object, path, errors);
    Some(Freshness {
        field: field?,
        max_age: max_age?,
        on_fail: on_fail?,
    })
}

/// `valid_records` takes a ratio from 0 to 1, `0` unless given. `max_invalid_ratio` is a number,
/// not text, and not NaN or infinite.
fn parse_valid_records(
    block: &Value,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<ValidRecords> {
    let object = check_object(block, path, &["max_invalid_ratio", "on_fail"], errors)?;
    let ratio = match object.get("max_invalid_ratio") {
        None => Some(0.0),
        Some(value) => value
            .as_f64()
            .filter(|ratio| ratio.is_finite() && (0.0..=1.0).contains(ratio)),
    };
    if ratio.is_none() {
        errors.push(config_error(
            &format!("{path}/max_invalid_ratio"),
            "valid_records.max_invalid_ratio must be a number from 0 to 1.",
        ));
    }
    let on_fail = on_fail_of(object, path, errors);
    Some(ValidRecords {
        max_invalid_ratio: ratio?,
        on_fail: on_fail?,
    })
}

impl QualityConfig {
    /// Read the `quality` block found at `path` (for example `/streams/0/quality`).
    ///
    /// # Errors
    /// Every violation, each at the path of the offending field.
    pub fn parse(value: &Value, path: &str) -> Result<Self, Vec<Diagnostic>> {
        let mut errors = Vec::new();
        let Some(object) = check_object(value, path, QUALITY_CHECKS, &mut errors) else {
            return Err(errors);
        };
        let mut config = Self::default();
        if let Some(block) = object.get("min_records") {
            config.min_records =
                parse_min_records(block, &format!("{path}/min_records"), &mut errors);
        }
        if let Some(block) = object.get("not_null") {
            config.not_null = parse_not_null(block, &format!("{path}/not_null"), &mut errors);
        }
        if let Some(block) = object.get("freshness") {
            config.freshness = parse_freshness(block, &format!("{path}/freshness"), &mut errors);
        }
        if let Some(block) = object.get("valid_records") {
            config.valid_records =
                parse_valid_records(block, &format!("{path}/valid_records"), &mut errors);
        }
        if object.is_empty() {
            errors.push(config_error(
                path,
                "A quality block declares at least one check: min_records, not_null, freshness or valid_records.",
            ));
        }
        if errors.is_empty() {
            Ok(config)
        } else {
            Err(errors)
        }
    }

    /// Whether no check is declared.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.min_records.is_none()
            && self.not_null.is_none()
            && self.freshness.is_none()
            && self.valid_records.is_none()
    }

    /// The checks of `self`, each replaced by the same check of `over` when `over` declares it: a
    /// Pipeline's check replaces the manifest's default of the same name.
    #[must_use]
    pub fn overridden_by(self, over: Self) -> Self {
        Self {
            min_records: over.min_records.or(self.min_records),
            not_null: over.not_null.or(self.not_null),
            freshness: over.freshness.or(self.freshness),
            valid_records: over.valid_records.or(self.valid_records),
        }
    }

    /// The configuration as `inspect` and `status` show it.
    #[must_use]
    pub fn describe(&self) -> Value {
        let mut checks = Map::new();
        if let Some(check) = &self.min_records {
            checks.insert(
                "min_records".into(),
                json!({"count": check.count, "on_fail": check.on_fail.as_str()}),
            );
        }
        if let Some(check) = &self.not_null {
            checks.insert(
                "not_null".into(),
                json!({
                    "fields": check.fields.iter().map(FieldPath::as_str).collect::<Vec<_>>(),
                    "on_fail": check.on_fail.as_str(),
                }),
            );
        }
        if let Some(check) = &self.freshness {
            checks.insert(
                "freshness".into(),
                json!({
                    "field": check.field.as_str(),
                    "max_age_seconds": check.max_age.num_seconds(),
                    "on_fail": check.on_fail.as_str(),
                }),
            );
        }
        if let Some(check) = &self.valid_records {
            checks.insert(
                "valid_records".into(),
                json!({
                    "max_invalid_ratio": check.max_invalid_ratio,
                    "on_fail": check.on_fail.as_str(),
                }),
            );
        }
        Value::Object(checks)
    }
}

/// Validate the `quality` block of one Pipeline stream selection, appending diagnostics.
pub(crate) fn check_selection(selection: &Value, path: &str, errors: &mut Vec<Diagnostic>) {
    if let Some(block) = selection.get(QUALITY_FIELD)
        && let Err(found) = QualityConfig::parse(block, &format!("{path}/{QUALITY_FIELD}"))
    {
        errors.extend(found);
    }
}

/// Refuse a `quality` block on a stream of a source family that has its own document format (a
/// native source such as `files`): such a plan is built outside the loader step that binds checks
/// to streams, and its columnar pages are not counted, so a block there would never run.
pub(crate) fn refuse_for_family(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    let streams = pipeline.get("streams").and_then(Value::as_array);
    for (index, stream) in streams.into_iter().flatten().enumerate() {
        if stream.get(QUALITY_FIELD).is_some() {
            errors.push(diagnostic(
                CODE_SOURCE_UNSUPPORTED,
                "pipeline",
                format!("/streams/{index}/{QUALITY_FIELD}"),
                "A source with its own document format does not take quality checks.",
            ));
        }
    }
}

/// One selected stream's effective checks.
#[derive(Clone, Debug, PartialEq)]
pub struct StreamQuality {
    /// The stream key the results name.
    pub key: String,
    pub config: QualityConfig,
}

/// The checks of a plan, by source index, and the last evaluation of one run. The last evaluation
/// is shared by the clones of the plan's handle so the caller that ran the plan can read it
/// whether the run committed or a check stopped it.
#[derive(Clone, Debug, Default)]
pub struct QualityPlan {
    streams: BTreeMap<usize, StreamQuality>,
    last: Arc<Mutex<Option<QualityReport>>>,
}

impl QualityPlan {
    /// Declare the effective checks of the stream at `index`.
    pub fn insert(&mut self, index: usize, key: String, config: QualityConfig) {
        if !config.is_empty() {
            self.streams.insert(index, StreamQuality { key, config });
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    /// The checked streams, by source index.
    #[must_use]
    pub fn streams(&self) -> &BTreeMap<usize, StreamQuality> {
        &self.streams
    }

    /// The configuration of every checked stream, by stream key, as `inspect` shows it.
    #[must_use]
    pub fn describe(&self) -> Value {
        Value::Object(
            self.streams
                .values()
                .map(|stream| (stream.key.clone(), stream.config.describe()))
                .collect(),
        )
    }

    /// Arm the checks for one run that starts at `now`.
    #[must_use]
    pub fn begin(&self, now: chrono::DateTime<chrono::Utc>) -> QualityRun {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = None;
        QualityRun::new(&self.streams, now)
    }

    /// Keep what the run evaluated, for [`Self::last_report`].
    pub fn finish(&self, report: QualityReport) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(report);
    }

    /// What the latest run of this plan evaluated; `None` before the first run and when the run
    /// ended before its checks did.
    #[must_use]
    pub fn last_report(&self) -> Option<QualityReport> {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[cfg(test)]
#[path = "../tests/unit/quality/tests.rs"]
mod tests;
