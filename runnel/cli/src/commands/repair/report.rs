//! What `repair run` prints: the text and the JSON document of one invocation. The builders read
//! plain data (the entry before and after the runs, how the last run ended), so they are proved
//! without a destination.
use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use runnel_core::commit::{
    DayAnalysis, DayCount, DayFlag, RepairCounts, RepairEntry, RepairStatus, RunManifest,
};
use runnel_core::execution::{RepairSourceDayCount, RepairStop};
use runnel_runtime::result;
use serde_json::{Value, json};

use super::shared::{RunArguments, rfc};

/// How the last run of an invocation ended.
pub(super) struct RunSummary<'a> {
    /// `succeeded`, `failed`, `cancelled` or `unknown`.
    pub state: &'static str,
    pub error_code: Option<String>,
    /// Why a run that did not fail ended before the end of the range.
    pub stop: Option<RepairStop>,
    /// The run's record, when it was materialized.
    pub manifest: Option<&'a RunManifest>,
}

/// What one invocation of `repair run` did.
pub(super) struct Outcome<'a> {
    /// The stream as a person names it.
    pub stream: String,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub dedup: &'static str,
    pub step: String,
    /// The ID of the repair the arguments named before the first run, when one existed.
    pub known_repair_id: Option<String>,
    /// The ID of the last run, `None` when the repair was already complete and nothing ran.
    pub run_id: Option<String>,
    pub before: Option<&'a RepairEntry>,
    pub after: Option<&'a RepairEntry>,
    pub run: Option<RunSummary<'a>>,
    /// The runs this invocation made.
    pub runs: u32,
    /// The windows left from `done_through`, at this invocation's step.
    pub windows_remaining: u64,
    pub arguments: &'a RunArguments,
}

impl Outcome<'_> {
    fn entry(&self) -> Option<&RepairEntry> {
        self.after.or(self.before)
    }

    fn complete(&self) -> bool {
        self.entry()
            .is_some_and(|entry| entry.status == RepairStatus::Complete)
    }

    fn repair_id(&self) -> Option<String> {
        self.entry()
            .map(|entry| entry.id.clone())
            .or_else(|| self.known_repair_id.clone())
    }

    /// The entry's totals this invocation added: windows and rows.
    fn added(&self) -> (u64, RepairCounts) {
        let Some(after) = self.after else {
            return (0, RepairCounts::default());
        };
        let (windows, counts) = self.before.map_or((0, RepairCounts::default()), |entry| {
            (entry.windows_committed, entry.counts)
        });
        let sub = |after: u64, before: u64| after.saturating_sub(before);
        (
            sub(after.windows_committed, windows),
            RepairCounts {
                rows_written: sub(after.counts.rows_written, counts.rows_written),
                rows_skipped_existing: sub(
                    after.counts.rows_skipped_existing,
                    counts.rows_skipped_existing,
                ),
                rows_skipped_unchanged: sub(
                    after.counts.rows_skipped_unchanged,
                    counts.rows_skipped_unchanged,
                ),
                rows_outside_range: sub(after.counts.rows_outside_range, counts.rows_outside_range),
                existing_rows_without_key: sub(
                    after.counts.existing_rows_without_key,
                    counts.existing_rows_without_key,
                ),
                rows_removed: sub(after.counts.rows_removed, counts.rows_removed),
            },
        )
    }

    /// `stopped_by`: the end of the range, or why the run ended before it.
    fn stopped_by(&self) -> Option<&'static str> {
        let run = self.run.as_ref()?;
        if self.complete() {
            return Some("range_end");
        }
        match run.state {
            "cancelled" => Some("cancelled"),
            "failed" | "unknown" => Some("failure"),
            _ => run.stop.map(|stop| match stop {
                RepairStop::WindowLimit => "window_limit",
                RepairStop::Deadline => "deadline",
                RepairStop::Yield => "yield",
            }),
        }
    }

    /// The field of the run record's JSON the manifest gives, `null` without a record.
    fn record_field(&self, name: &str, empty: Value) -> Value {
        let value = self
            .run
            .as_ref()
            .and_then(|run| run.manifest)
            .map(|manifest| result::run_result_value_with(manifest, false, None, |_| None))
            .and_then(|value| value.get(name).cloned())
            .unwrap_or(Value::Null);
        if value.is_null() && !empty.is_null() {
            empty
        } else {
            value
        }
    }

    /// The JSON document of `repair run --json`.
    pub(super) fn value(&self) -> Value {
        let entry = self.entry();
        let (committed_this_run, counts) = self.added();
        let committed_total = entry.map_or(0, |entry| entry.windows_committed);
        let complete = self.complete();
        json!({
            "repair_id": self.repair_id(),
            "repair_status": if complete { "complete" } else { "open" },
            "ran": self.run.is_some(),
            "run_id": self.run.as_ref().and(self.run_id.clone()),
            "run_state": self.run.as_ref().map(|run| run.state),
            "error_code": self.run.as_ref().and_then(|run| run.error_code.clone()),
            "stopped_by": self.stopped_by(),
            "range": { "from": rfc(self.from), "to": rfc(self.to) },
            "dedup": self.dedup,
            "step": self.step,
            "done_through": rfc(entry.map_or(self.from, |entry| entry.done_through)),
            "windows": {
                "committed_this_run": committed_this_run,
                "committed_total": committed_total,
                "total": committed_total + self.windows_remaining,
                "remaining": self.windows_remaining,
            },
            "rows": {
                "written": counts.rows_written,
                "skipped_existing": counts.rows_skipped_existing,
                "skipped_unchanged": counts.rows_skipped_unchanged,
                "outside_range": counts.rows_outside_range,
                "existing_without_key": counts.existing_rows_without_key,
                "removed": counts.rows_removed,
            },
            "checkpoint_outputs": self.record_field("checkpoint_outputs", json!([])),
            "run_record": self.record_field("run_record", Value::Null),
            "publication_warnings": self.record_field("publication_warnings", json!([])),
            "run_arguments": if complete { Value::Null } else { self.arguments.value() },
            "runs": self.runs,
        })
    }

    /// The text of `repair run`.
    pub(super) fn lines(&self) -> Vec<String> {
        let entry = self.entry();
        let id = self
            .repair_id()
            .unwrap_or_else(|| "(not created)".to_owned());
        let complete = self.complete();
        let Some(run) = &self.run else {
            return vec![
                format!(
                    "Repair {id} ({}) is complete: {} to {}. Nothing ran.",
                    self.stream,
                    rfc(self.from),
                    rfc(self.to)
                ),
                "To repeat the range, abandon the repair and run the command again.".to_owned(),
            ];
        };
        let mut lines = vec![
            format!(
                "Repair {id} ({}): {}",
                self.stream,
                if complete { "complete" } else { "open" }
            ),
            format!(
                "Run {}: {}",
                self.run_id.as_deref().unwrap_or_default(),
                run.state
            ),
        ];
        if let Some(code) = &run.error_code {
            lines.push(format!("Outcome code: {code}"));
        }
        let (committed_this_run, counts) = self.added();
        let committed_total = entry.map_or(0, |entry| entry.windows_committed);
        lines.push(format!(
            "Windows: {committed_this_run} committed this run, {committed_total} of {} in all, {} remaining",
            committed_total + self.windows_remaining,
            self.windows_remaining
        ));
        lines.push(format!(
            "Done through: {}",
            rfc(entry.map_or(self.from, |entry| entry.done_through))
        ));
        let mut row_parts = vec![format!("{} written", counts.rows_written)];
        if counts.rows_skipped_existing > 0 {
            row_parts.push(format!("{} skipped existing", counts.rows_skipped_existing));
        }
        if counts.rows_skipped_unchanged > 0 {
            row_parts.push(format!(
                "{} skipped unchanged",
                counts.rows_skipped_unchanged
            ));
        }
        row_parts.push(format!("{} outside the range", counts.rows_outside_range));
        if counts.rows_removed > 0 {
            row_parts.push(format!(
                "{} removed from the replaced period",
                counts.rows_removed
            ));
        }
        if counts.existing_rows_without_key > 0 {
            row_parts.push(format!(
                "{} existing without key",
                counts.existing_rows_without_key
            ));
        }
        lines.push(format!("Rows this run: {}", row_parts.join(", ")));
        if let Some(stopped) = self.stopped_by() {
            lines.push(format!("Stopped by: {stopped}"));
        }
        if let Some(manifest) = run.manifest
            && run.state == "succeeded"
        {
            lines.extend(result::describe_outputs(manifest).lines);
        }
        if !complete {
            lines.push("Continue with:".to_owned());
            lines.push(format!(
                "  {}",
                self.arguments.command().replace('\n', "\n  ")
            ));
        }
        lines
    }
}

/// What the plan names about the repair its arguments continue.
pub(super) enum PlanDisposition {
    /// No repair has these arguments: `run` starts one.
    New,
    Continue {
        id: String,
        done_through: DateTime<Utc>,
    },
    Complete {
        id: String,
    },
}

/// The counts per day of a plan, read from the commit pointer (`metadata`), from decoded
/// committed objects (`data`), or by reading the range from the source (`source`).
pub(super) struct CountReport {
    /// `"metadata"`, `"data"`, or `"source"`.
    pub basis: &'static str,
    /// The source path of the date partitioning, `None` for a stream that is not date-partitioned.
    pub partition_column: Option<String>,
    /// Whether the partition day is read from the cursor field.
    pub partition_is_cursor: bool,
    /// The days read from the view's counts; `None` for an unpartitioned stream under `metadata`/`source`.
    pub analysis: Option<DayAnalysis>,
    /// The UTC days of the range.
    pub days: Vec<NaiveDate>,
    /// Objects and rows of the stream's whole view.
    pub whole_view: DayCount,
    /// Whether a limit stopped a `--count source` read before the end of the range.
    pub partial: bool,
    /// The instant counted through for `--count source`, or `None`.
    pub counted_through: Option<DateTime<Utc>>,
    /// Per-day source and dedup counts when `--count source` ran.
    pub source_days: Option<BTreeMap<NaiveDate, RepairSourceDayCount>>,
    /// The rows were counted in the destination's table, which has no objects: the counts of
    /// objects are `null`.
    pub table: bool,
    /// The table's cursor column cannot be grouped by day, and the repair compares keys: the plan
    /// holds the table's total and no count per day.
    pub daily_unavailable: bool,
}

impl CountReport {
    fn flag_text(flag: Option<DayFlag>) -> Value {
        match flag {
            Some(DayFlag::Empty) => json!("empty"),
            Some(DayFlag::Low) => json!("low"),
            None => Value::Null,
        }
    }

    fn warnings(&self) -> Vec<(&'static str, String)> {
        if self.daily_unavailable {
            return vec![(
                "table_daily_counts_unavailable",
                format!(
                    "the table's cursor column {} is not a date or a timestamp, so the plan counts the whole table only, not each day; the repair compares keys and does not need it",
                    self.partition_column.as_deref().unwrap_or_default()
                ),
            )];
        }
        if self.basis == "data" || self.table {
            return Vec::new();
        }
        match (&self.partition_column, self.partition_is_cursor) {
            (None, _) => vec![(
                "not_date_partitioned",
                "the stream is not date-partitioned, so the plan counts the whole stream only, not each day".to_owned(),
            )],
            (Some(column), false) => vec![(
                "partition_day_is_not_cursor_day",
                format!("the days are the partition days read from {column}, not the days of the cursor"),
            )],
            (Some(_), true) => Vec::new(),
        }
    }

    /// The `count` object of the plan.
    fn count_value(&self) -> Value {
        json!({
            "basis": self.basis,
            "partition_column": self.partition_column,
            "partition_is_cursor": self.partition_is_cursor,
            "partial": self.partial,
            "counted_through": self.counted_through.map(rfc),
        })
    }

    fn source_day_fields(&self, day: NaiveDate) -> (Value, Value, Value) {
        match &self.source_days {
            Some(days) => {
                let entry = days.get(&day).copied().unwrap_or_default();
                (
                    json!(entry.source_rows),
                    json!(entry.would_write),
                    json!(entry.would_skip),
                )
            }
            None => (Value::Null, Value::Null, Value::Null),
        }
    }

    fn days_value(&self) -> Value {
        match &self.analysis {
            Some(analysis) => analysis
                .days
                .iter()
                .map(|row| {
                    let (source_rows, would_write, would_skip) = self.source_day_fields(row.day);
                    json!({
                        "day": row.day.format("%Y-%m-%d").to_string(),
                        "objects": if self.table { Value::Null } else { json!(row.count.objects) },
                        "rows": row.count.rows,
                        "source_rows": source_rows,
                        "would_write": would_write,
                        "would_skip": would_skip,
                        "flag": Self::flag_text(row.flag),
                    })
                })
                .collect(),
            None => self
                .days
                .iter()
                .map(|day| {
                    let (source_rows, would_write, would_skip) = self.source_day_fields(*day);
                    json!({
                        "day": day.format("%Y-%m-%d").to_string(),
                        "objects": Value::Null,
                        "rows": Value::Null,
                        "source_rows": source_rows,
                        "would_write": would_write,
                        "would_skip": would_skip,
                        "flag": Value::Null,
                    })
                })
                .collect(),
        }
    }

    /// The fields of the plan's JSON document that the counts give.
    fn fields(&self) -> serde_json::Map<String, Value> {
        let analysis = self.analysis.as_ref();
        let totals = analysis.map_or(self.whole_view, |analysis| analysis.totals);
        let mut fields = serde_json::Map::new();
        let mut put = |name: &str, value: Value| {
            fields.insert(name.to_owned(), value);
        };
        put("count", self.count_value());
        put("days", self.days_value());
        put(
            "median_rows",
            json!(analysis.and_then(|analysis| analysis.median_rows)),
        );
        put(
            "first_day_with_rows",
            json!(
                analysis
                    .and_then(|analysis| analysis.first_day_with_rows)
                    .map(|day| day.format("%Y-%m-%d").to_string())
            ),
        );
        put(
            "days_missing_before_first",
            json!(analysis.and_then(|analysis| analysis.days_missing_before_first)),
        );
        put(
            "rows_before_start_date",
            json!(analysis.and_then(|analysis| analysis.rows_before_start_date)),
        );
        put(
            "totals",
            json!({ "objects": if self.table { Value::Null } else { json!(totals.objects) }, "rows": totals.rows }),
        );
        put(
            "gaps",
            analysis
                .map(|analysis| {
                    analysis
                        .gaps
                        .iter()
                        .map(|gap| {
                            json!({ "from": rfc(gap.from), "to": rfc(gap.to), "days": gap.days })
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
                .into(),
        );
        fields
    }

    /// The lines of the plan's text that the counts give.
    fn lines(&self) -> Vec<String> {
        let mut lines = match &self.analysis {
            None if self.daily_unavailable => vec![format!(
                "Counts: {} rows in the table, with no count per day (the cursor column is not a date or a timestamp).",
                self.whole_view.rows
            )],
            None => vec![format!(
                "Counts: the stream is not date-partitioned: {} objects, {} rows in all.",
                self.whole_view.objects, self.whole_view.rows
            )],
            Some(analysis) => {
                let mut lines = vec![if self.table {
                    format!(
                        "Counts: {} rows in the table in the range, by the UTC day of {} (read from the table, no request to the source).",
                        analysis.totals.rows,
                        self.partition_column.as_deref().unwrap_or_default()
                    )
                } else if self.basis == "data" {
                    format!(
                        "Counts: {} objects, {} rows committed in the range, by the UTC day of the cursor (read from committed data).",
                        analysis.totals.objects, analysis.totals.rows
                    )
                } else {
                    format!(
                        "Counts: {} objects, {} rows committed in the range, by the day read from {}.",
                        analysis.totals.objects,
                        analysis.totals.rows,
                        self.partition_column.as_deref().unwrap_or_default()
                    )
                }];
                let flagged = |flag: DayFlag| {
                    analysis
                        .days
                        .iter()
                        .filter(|row| row.flag == Some(flag))
                        .count()
                };
                lines.push(format!(
                    "  {} days in the range: {} empty, {} low (under the median of {} rows by the low ratio).",
                    analysis.days.len(),
                    flagged(DayFlag::Empty),
                    flagged(DayFlag::Low),
                    analysis.median_rows.unwrap_or_default()
                ));
                match analysis.first_day_with_rows {
                    Some(first) => lines.push(format!(
                        "  First day with rows: {first}; {} days missing before it; {} rows before the start date.",
                        analysis.days_missing_before_first.unwrap_or_default(),
                        analysis.rows_before_start_date.unwrap_or_default()
                    )),
                    None => lines.push("  The stream has no day with rows.".to_owned()),
                }
                for gap in &analysis.gaps {
                    lines.push(format!(
                        "  Gap: {} to {} ({} days).",
                        rfc(gap.from),
                        rfc(gap.to),
                        gap.days
                    ));
                }
                lines
            }
        };
        if let Some(source_days) = &self.source_days {
            let total_source: u64 = source_days.values().map(|d| d.source_rows).sum();
            let total_write: u64 = source_days.values().map(|d| d.would_write).sum();
            let total_skip: u64 = source_days.values().map(|d| d.would_skip).sum();
            let partial = if self.partial {
                match self.counted_through {
                    Some(at) => format!(" (partial, stopped by limit at {})", rfc(at)),
                    None => " (partial, stopped by limit)".to_owned(),
                }
            } else {
                String::new()
            };
            lines.push(format!(
                "Source count: {total_source} rows from source ({total_write} would write, {total_skip} would skip){partial}."
            ));
        }
        lines
    }
}

/// What `repair plan` resolved, as plain data: the text and the JSON document are built from it.
pub(super) struct PlanReport<'a> {
    pub pipeline_id: String,
    /// The stream as a person names it.
    pub stream: String,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub from_argument: bool,
    pub to_argument: bool,
    pub start_date: DateTime<Utc>,
    /// The live cursor's committed value, as stored.
    pub live_cursor: String,
    pub cursor_field: String,
    pub step: String,
    /// `argument`, `manifest` or `default`.
    pub step_basis: &'static str,
    /// The windows of one partition (of the stream, for a stream without partitions).
    pub windows: u64,
    /// The range is read in one window per partition, to the present, keeping the rows of the range.
    pub whole_range: bool,
    /// What the documents say of the stream's partitions, for a stream that has some.
    pub partitions: Option<PartitionsReport>,
    pub dedup: &'static str,
    /// `argument`, `primary_key`, `no_primary_key` or `write_mode_append_deduped`; the value is `merge` for the last.
    pub dedup_basis: &'static str,
    /// The primary key as dotted paths, `None` when the stream declares none.
    pub primary_key: Option<Vec<String>>,
    /// The counts per day of the range.
    pub count: CountReport,
    /// The repairs of the stream whose range overlaps this one.
    pub overlapping: Vec<RepairEntry>,
    pub disposition: PlanDisposition,
    pub arguments: &'a RunArguments,
}

fn status_text(status: RepairStatus) -> &'static str {
    match status {
        RepairStatus::Open => "open",
        RepairStatus::Complete => "complete",
    }
}

/// What a plan knows of the partitions of a stream before any request.
pub(super) struct PartitionsReport {
    /// How many partitions, when the manifest's lists give them; `None` when a parent stream does.
    pub known: Option<u64>,
    /// The parent streams the partitions come from, as people name streams.
    pub parents: Vec<String>,
    /// The live cursor is kept apart for each partition.
    pub cursor_per_partition: bool,
    /// Each window creates, polls and downloads an asynchronous job.
    pub async_job: bool,
}

impl PartitionsReport {
    /// The fewest requests one window of one partition takes: one page, or for an asynchronous job
    /// its creation, one poll and its download.
    fn requests_per_window(&self) -> u64 {
        if self.async_job { 3 } else { 1 }
    }

    /// The fewest requests the windows take, when the partitions are known; the parents' own
    /// requests and the pages a window pages through come on top, so it bounds nothing from above.
    fn at_least(&self, windows: u64) -> Option<u64> {
        self.known.map(|known| {
            known
                .saturating_mul(windows)
                .saturating_mul(self.requests_per_window())
        })
    }

    fn value(&self, windows: u64) -> Value {
        json!({
            "known": self.known,
            "parents": self.parents,
            "cursor_per_partition": self.cursor_per_partition,
            "asynchronous_job": self.async_job,
            "windows_per_partition": windows,
            "requests_at_least": self.at_least(windows),
            "requests_bounded": false,
        })
    }

    fn lines(&self, windows: u64) -> Vec<String> {
        let mut lines = vec![match (self.known, self.parents.as_slice()) {
            (Some(known), _) => format!("Partitions: {known}, from the lists of the manifest"),
            (None, []) => "Partitions: known at run time".to_owned(),
            (None, parents) => format!(
                "Partitions: one for each record of {}, read at run time",
                parents.join(", ")
            ),
        }];
        lines.push(if self.cursor_per_partition {
            "  Each partition is repaired behind its own live cursor; a partition the live run has not read yet is left to it.".to_owned()
        } else {
            "  One live cursor bounds every partition.".to_owned()
        });
        lines.push(match self.at_least(windows) {
            Some(requests) => format!(
                "Requests: at least {requests} ({windows} windows for each partition{}); the pages of a window and the parents' own requests come on top, so the plan cannot bound them.",
                if self.async_job { ", an asynchronous job of at least 3 requests each" } else { "" }
            ),
            None => format!(
                "Requests: at least {} for each partition ({windows} windows{}), and the partitions are not known before the parents are read, so the plan cannot bound them.",
                windows.saturating_mul(self.requests_per_window()),
                if self.async_job { ", an asynchronous job of at least 3 requests each" } else { "" }
            ),
        });
        lines
    }
}

impl PlanReport<'_> {
    /// Warnings of the plan as `(code, message)`.
    fn warnings(&self) -> Vec<(&'static str, String)> {
        let mut warnings = Vec::new();
        if self.dedup == "replace" {
            warnings.push((
                "period_replaced",
                "the rows the source returns for each window replace what the destination holds for that period, so a row the destination held that the source no longer returns for the period is removed; each window is read in full and written before the rows it replaces are removed".to_owned(),
            ));
        }
        warnings.extend(self.count.warnings());
        warnings
    }

    /// The JSON document of `repair plan --json`.
    pub(super) fn value(&self) -> Value {
        let mut value = json!({
            "pipeline_id": self.pipeline_id,
            "stream": self.stream,
            "range": {
                "from": rfc(self.from),
                "to": rfc(self.to),
                "from_basis": if self.from_argument { "argument" } else { "start_date" },
                "to_basis": if self.to_argument { "argument" } else { "live_cursor" },
            },
            "start_date": rfc(self.start_date),
            "live_cursor": self.live_cursor,
            "cursor_field": self.cursor_field,
            "step": { "value": self.step, "basis": self.step_basis },
            "windows": self.windows,
            "dedup": {
                "value": self.dedup,
                "basis": self.dedup_basis,
                "primary_key": self.primary_key,
            },
            "overlapping_repairs": self.overlapping.iter().map(|entry| json!({
                "id": entry.id,
                "status": status_text(entry.status),
                "from": rfc(entry.from),
                "to": rfc(entry.to),
            })).collect::<Vec<_>>(),
            "warnings": self.warnings().into_iter()
                .map(|(code, message)| json!({ "code": code, "message": message }))
                .collect::<Vec<_>>(),
            "repair_id": match &self.disposition {
                PlanDisposition::New => Value::Null,
                PlanDisposition::Continue { id, .. } | PlanDisposition::Complete { id } => json!(id),
            },
            "run_arguments": self.arguments.value(),
        });
        if let Value::Object(fields) = &mut value {
            fields.extend(self.count.fields());
            // Named only for a stream that has them, so a plan of any other is unchanged.
            if let Some(partitions) = &self.partitions {
                fields.insert("partitions".to_owned(), partitions.value(self.windows));
            }
            if self.whole_range {
                fields.insert("whole_range".to_owned(), json!(true));
            }
        }
        value
    }

    /// The text of `repair plan`.
    pub(super) fn lines(&self) -> Vec<String> {
        let mut lines = vec![
            format!("Repair plan: {}, stream {}", self.pipeline_id, self.stream),
            format!("Range: {} to {}", rfc(self.from), rfc(self.to)),
            format!(
                "  from: {}",
                if self.from_argument {
                    "the --from argument"
                } else {
                    "the stream's start date"
                }
            ),
            format!(
                "  to: {}",
                if self.to_argument {
                    "the --to argument"
                } else {
                    "the live cursor"
                }
            ),
            format!(
                "Windows: {} windows of {} ({}), on cursor field {}",
                self.windows,
                self.step,
                match self.step_basis {
                    "argument" => "the --step argument",
                    "manifest" => "the manifest's step",
                    _ => "the default step",
                },
                self.cursor_field
            ),
        ];
        if self.whole_range {
            lines.push(
                "  Each partition is read to the present in one window, and only the rows of the range are kept (--client-side-range)."
                    .to_owned(),
            );
        }
        if let Some(partitions) = &self.partitions {
            lines.extend(partitions.lines(self.windows));
        }
        lines.push(match &self.primary_key {
            Some(key) => format!(
                "Deduplication: {}, on primary key [{}]",
                self.dedup,
                key.join(", ")
            ),
            None => format!("Deduplication: {}", self.dedup),
        });
        lines.extend(self.count.lines());
        for (_, message) in self.warnings() {
            lines.push(format!("Warning: {message}."));
        }
        for entry in &self.overlapping {
            lines.push(format!(
                "Overlaps the {} repair {}: {} to {}.",
                status_text(entry.status),
                entry.id,
                rfc(entry.from),
                rfc(entry.to)
            ));
        }
        match &self.disposition {
            PlanDisposition::Complete { id } => {
                lines.push(format!(
                    "Repair {id} is complete: running it again makes no request."
                ));
            }
            PlanDisposition::Continue { id, done_through } => {
                lines.push(format!(
                    "Repair {id} is open: the run continues after {}.",
                    rfc(*done_through)
                ));
            }
            PlanDisposition::New => {}
        }
        lines.push(String::new());
        lines.push("Run this repair with:".to_owned());
        lines.push(format!(
            "  {}",
            self.arguments.command().replace('\n', "\n  ")
        ));
        lines
    }
}
