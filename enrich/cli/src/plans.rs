//! From a checked block and the files it names to what the executor runs: one planned operation per
//! operation, and the items of a window.

use arrow::array::RecordBatch;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use runnel_enrich::{
    AudioInput, EnrichBlock, ExecItem, OperationKind, OutputSpec, PlannedOperation, SkipConfig,
    TaxonomyIdentity, TaxonomyRef,
};
use runnel_runtime::derived::convert::batches_to_rows;
use runnel_runtime::derived::run::Relations;
use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::path::Path;

use crate::validate::Files;

/// The planned operations of one output table, in the order of the block, and the taxonomy
/// identities the run locks.
pub struct TablePlan {
    pub operations: Vec<PlannedOperation>,
    /// Classifications of a smart taxonomy that has no approved file yet: their column stays null.
    pub waiting: Vec<String>,
    pub taxonomies: Vec<TaxonomyIdentity>,
}

/// Plans every operation of `output` over the files `validate` read.
pub fn plan_output(block: &EnrichBlock, output: &OutputSpec, files: &Files) -> TablePlan {
    let mut plan = TablePlan {
        operations: Vec::with_capacity(output.operations.len()),
        waiting: Vec::new(),
        taxonomies: Vec::new(),
    };
    for operation in &output.operations {
        let key = (output.table.clone(), operation.name.clone());
        let prompt_text = files.prompts.get(&key).cloned();
        let (labels, identity, smart) = match &operation.kind {
            OperationKind::Classification(classification) => match &classification.taxonomy {
                TaxonomyRef::Manual { labels, .. } => (
                    Some(labels.clone()),
                    runnel_enrich::manual_identity(classification),
                    false,
                ),
                TaxonomyRef::File { .. } => match files.taxonomies.get(&key) {
                    Some(taxonomy) => (
                        Some(taxonomy.labels.clone()),
                        Some(taxonomy.identity()),
                        true,
                    ),
                    None => {
                        plan.waiting.push(operation.name.clone());
                        (None, None, true)
                    }
                },
            },
            _ => (None, None, false),
        };
        if let Some(identity) = &identity {
            plan.taxonomies.push(identity.clone());
        }
        plan.operations.push(PlannedOperation {
            digest: runnel_enrich::operation_digest(
                &block.model,
                operation,
                prompt_text.as_deref(),
                identity.as_ref().filter(|_| smart),
            ),
            operation: operation.clone(),
            prompt_text,
            labels,
            taxonomy_version: identity.map(|identity| identity.to_string()),
        });
    }
    plan
}

/// The rows a window left out, counted by the first guard that left each one out. The guards run in
/// this order, and a row is counted once:
///
/// 1. `skip_list`: its key is in the stage's `skip` (a list of rows to leave out).
/// 2. `not_in_population`: the stage's `only` is set and its key is not in that list.
/// 3. `status`: the audio status is not one of `audio.status_in`. With `audio.list`, the guard is
///    `no_file` instead: no element of the row's list matches `audio.pick`, with a status in
///    `audio.status_in`.
/// 4. `too_old`: its `recency` timestamp is older than `max_age_days`.
/// 5. `media_too_small`: its audio is under `audio.min_bytes`.
/// 6. `media_too_large`: its audio is over `audio.max_bytes`.
/// 7. `over_run_cap`: the rows of the window that wait for a later run under
///    `limits.max_calls_per_run`. Only the plan counts them, from its estimate of the calls.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Skips {
    pub skip_list: u64,
    pub not_in_population: u64,
    pub status: u64,
    /// With `audio.list`: rows whose list has no file that `audio.pick` takes.
    pub no_file: u64,
    pub too_old: u64,
    pub media_too_small: u64,
    pub media_too_large: u64,
    pub over_run_cap: u64,
}

impl Skips {
    /// Every row left out, waiting ones included.
    pub fn total(&self) -> u64 {
        self.skip_list
            + self.not_in_population
            + self.status
            + self.no_file
            + self.too_old
            + self.media_too_small
            + self.media_too_large
            + self.over_run_cap
    }

    pub fn add(&mut self, other: &Skips) {
        self.skip_list += other.skip_list;
        self.not_in_population += other.not_in_population;
        self.status += other.status;
        self.no_file += other.no_file;
        self.too_old += other.too_old;
        self.media_too_small += other.media_too_small;
        self.media_too_large += other.media_too_large;
        self.over_run_cap += other.over_run_cap;
    }

    /// The counts as the `skipped_reasons` object of a run or a plan.
    pub fn to_json(&self) -> Value {
        json!({
            "not_in_population": self.not_in_population,
            "too_old": self.too_old,
            "media_too_small": self.media_too_small,
            "media_too_large": self.media_too_large,
            "status": self.status,
            "no_file": self.no_file,
            "skip_list": self.skip_list,
            "over_run_cap": self.over_run_cap,
        })
    }
}

/// The items of a window, and the rows the guards left out.
pub struct Window {
    pub items: Vec<ExecItem>,
    pub skipped: Skips,
}

/// A refusal of the window: the registered code, the JSON pointer of the value and a message.
#[derive(Debug)]
pub struct RowError {
    pub code: &'static str,
    pub path: String,
    pub message: String,
    /// The column the refusal concerns, when it names one.
    pub column: Option<String>,
}

impl RowError {
    fn input(path: &str, message: &str) -> Self {
        Self {
            code: "ENR-INPUT-INVALID",
            path: path.to_owned(),
            message: message.to_owned(),
            column: None,
        }
    }

    fn list(code: &'static str, path: &str, message: String) -> Self {
        Self {
            code,
            path: path.to_owned(),
            message,
            column: None,
        }
    }

    fn with_column(mut self, column: &str) -> Self {
        self.column = Some(column.to_owned());
        self
    }
}

const SKIP_LIST: &str = "RNL-ENRICH-SKIP-INVALID";
const ONLY_LIST: &str = "ENR-ONLY-LIST-INVALID";

/// Reads the rows of the stream as items, through the guards in the order of [`Skips`]. A row without
/// a primary key value, or without a readable recency timestamp when the recency guard is set, is a
/// refusal: its output row could not be deduplicated, or its age is unknown.
pub fn window(
    block: &EnrichBlock,
    output: &OutputSpec,
    rows: &[Value],
    has_status_column: bool,
    relations: &Relations,
    base: &Path,
    now: DateTime<Utc>,
) -> Result<Window, RowError> {
    WindowFilter::new(block, output, has_status_column, relations, base, now)?
        .read(rows.iter().cloned())
}

type Keys<'a> = Option<(&'a str, HashSet<String>)>;

/// The allow-list names only columns the input stream has: a path that starts with a column the
/// window lacks would send nothing and hide the mistake. Offline the check runs when the input
/// columns are declared; here it runs against the columns the window really has.
fn check_allowed_columns(block: &EnrichBlock, relations: &Relations) -> Result<(), RowError> {
    let Some(allow) = &block.allow_input else {
        return Ok(());
    };
    let Some(schema) = relations
        .get(&block.stream)
        .and_then(|batches| batches.first())
        .map(|batch| batch.schema())
    else {
        return Ok(());
    };
    for (index, entry) in allow.iter().enumerate() {
        let column = entry.split('.').next().unwrap_or(entry);
        if schema.column_with_name(column).is_none() {
            return Err(RowError::list(
                "ENR-ALLOW-PATH-UNKNOWN",
                &format!("/enrich/allow_input/{index}"),
                format!("the input has no column `{column}` for the entry `{entry}`"),
            )
            .with_column(column));
        }
    }
    Ok(())
}

/// Row guards whose lists and cutoff are shared across the batches in a table.
pub(crate) struct WindowFilter<'a> {
    block: &'a EnrichBlock,
    output: &'a OutputSpec,
    has_status_column: bool,
    skip: Keys<'a>,
    only: Keys<'a>,
    cutoff: Option<DateTime<Utc>>,
}

impl<'a> WindowFilter<'a> {
    pub fn new(
        block: &'a EnrichBlock,
        output: &'a OutputSpec,
        has_status_column: bool,
        relations: &Relations,
        base: &Path,
        now: DateTime<Utc>,
    ) -> Result<Self, RowError> {
        let skip = match &block.skip {
            Some(list) => Some((
                list.input_key.as_str(),
                load_keys(list, relations, base, SKIP_LIST, "/enrich/skip")?,
            )),
            None => None,
        };
        let only = match &block.only {
            Some(list) => Some((
                list.input_key.as_str(),
                load_keys(list, relations, base, ONLY_LIST, "/enrich/only")?,
            )),
            None => None,
        };
        let cutoff = block
            .recency
            .as_ref()
            .map(|recency| now - chrono::Duration::days(i64::from(recency.max_age_days)));
        check_allowed_columns(block, relations)?;
        Ok(Self {
            block,
            output,
            has_status_column,
            skip,
            only,
            cutoff,
        })
    }

    pub fn read(&self, rows: impl IntoIterator<Item = Value>) -> Result<Window, RowError> {
        let Self {
            block,
            output,
            has_status_column,
            skip,
            only,
            cutoff,
        } = self;
        let audio = &block.audio;
        let mut skipped = Skips::default();
        let rows = rows.into_iter();
        let mut items = Vec::with_capacity(rows.size_hint().0);
        for row in rows {
            let Value::Object(columns) = row else {
                return Err(RowError::input(
                    &format!("/enrich/outputs/{}", output.table),
                    "an input row is not an object",
                ));
            };
            if let Some((key, keys)) = skip
                && keys.contains(&matched_key(&columns, key, SKIP_LIST, "/enrich/skip")?)
            {
                skipped.skip_list += 1;
                continue;
            }
            if let Some((key, keys)) = only
                && !keys.contains(&matched_key(&columns, key, ONLY_LIST, "/enrich/only")?)
            {
                skipped.not_in_population += 1;
                continue;
            }
            // With `audio.list` the row names its file by the pick; otherwise by the single-file
            // columns, whose status is the guard.
            let file = match (&audio.list, &audio.pick) {
                (Some(list), Some(pick)) => {
                    let Some(file) = pick_file(&columns, list, pick, &audio.status_in) else {
                        skipped.no_file += 1;
                        continue;
                    };
                    Some(file)
                }
                _ => {
                    if *has_status_column {
                        let status = columns.get(&audio.status).and_then(Value::as_str);
                        if !status
                            .is_some_and(|status| audio.status_in.iter().any(|ok| ok == status))
                        {
                            skipped.status += 1;
                            continue;
                        }
                    }
                    None
                }
            };
            if let (Some(recency), Some(cutoff)) = (&block.recency, cutoff) {
                let started = columns.get(&recency.column).and_then(timestamp_of);
                let Some(started) = started else {
                    return Err(RowError::input(
                        "/enrich/recency/column",
                        "an input row has no readable timestamp in the recency column",
                    )
                    .with_column(&recency.column));
                };
                if started < *cutoff {
                    skipped.too_old += 1;
                    continue;
                }
            }
            let bytes = match &file {
                Some(file) => Some(file.bytes),
                None => columns.get(&audio.size).and_then(Value::as_u64),
            };
            if let Some(bytes) = bytes {
                if bytes < audio.min_bytes {
                    skipped.media_too_small += 1;
                    continue;
                }
                if bytes > audio.max_bytes {
                    skipped.media_too_large += 1;
                    continue;
                }
            }
            items.push(ExecItem {
                key: key_of(output, &columns)?,
                audio: file.or_else(|| audio_of(block, &columns)),
                columns,
            });
        }
        Ok(Window { items, skipped })
    }
}

pub(crate) const BATCH_ROWS: usize = 128;

/// The default reserves one quarter of instance memory at 16 KiB per captured row. Use the
/// workspace's 256 MiB target when the instance memory is unavailable.
pub(crate) fn item_limit(block: &EnrichBlock) -> u64 {
    block
        .limits
        .as_ref()
        .and_then(|limits| limits.max_items_per_run)
        .unwrap_or_else(|| {
            let memory = runnel_runtime::resources::instance_limits()
                .map_or(256 << 20, |limits| limits.memory_bytes);
            memory / (64 << 10)
        })
}

pub(crate) fn input_count(batches: &[RecordBatch]) -> u64 {
    batches.iter().map(|batch| batch.num_rows() as u64).sum()
}

/// The value of `key` in a row, as the list is keyed. A row without one is a refusal: the list cannot
/// say whether the row is in it.
fn matched_key(
    columns: &Map<String, Value>,
    key: &str,
    code: &'static str,
    path: &str,
) -> Result<String, RowError> {
    columns.get(key).and_then(key_value).ok_or_else(|| {
        RowError::list(
            code,
            path,
            format!("input key `{key}` is missing or invalid"),
        )
        .with_column(key)
    })
}

/// The timestamp of a recency column. Arrow writes a timestamp with its zone; a value without one is
/// UTC, and a date is its midnight. Anything else has no age.
fn timestamp_of(value: &Value) -> Option<DateTime<Utc>> {
    let text = value.as_str()?;
    if let Ok(time) = DateTime::parse_from_rfc3339(text) {
        return Some(time.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(text, format) {
            return Some(naive.and_utc());
        }
    }
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|naive| naive.and_utc())
}

fn key_of(output: &OutputSpec, columns: &Map<String, Value>) -> Result<String, RowError> {
    let mut parts = Vec::with_capacity(output.primary_key.len());
    for column in &output.primary_key {
        match columns.get(column) {
            Some(Value::String(text)) => parts.push(text.clone()),
            Some(value) if !value.is_null() => parts.push(value.to_string()),
            _ => {
                return Err(RowError::input(
                    &format!("/enrich/outputs/{}/primary_key", output.table),
                    &format!("an input row has no value for the primary key column `{column}`"),
                )
                .with_column(column));
            }
        }
    }
    Ok(parts.join("/"))
}

/// The file of a row that lists its files: the first element of the list column whose content type
/// starts with the prefix of `pick` and whose status is one of `status_in`. The column holds the
/// list as JSON text, or as the array itself.
fn pick_file(
    columns: &Map<String, Value>,
    list: &str,
    pick: &runnel_enrich::AudioPick,
    status_in: &[String],
) -> Option<AudioInput> {
    let parsed;
    let elements = match columns.get(list)? {
        Value::Array(elements) => elements,
        Value::String(text) => {
            parsed = serde_json::from_str::<Value>(text).ok()?;
            parsed.as_array()?
        }
        _ => return None,
    };
    elements.iter().find_map(|element| {
        let text = |name: &str| {
            element
                .get(name)
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
        };
        let content_type = text("content_type")?;
        let status = text("status")?;
        if !content_type.starts_with(&pick.content_type_prefix)
            || !status_in.iter().any(|ok| ok == status)
        {
            return None;
        }
        Some(AudioInput {
            uri: text("path")?.to_owned(),
            mime_type: content_type.to_owned(),
            sha256: text("sha256")?.to_owned(),
            bytes: element.get("bytes").and_then(Value::as_u64)?,
            duration_seconds: None,
        })
    })
}

/// The audio object a row names, when it names one: a path, a content type and a size.
fn audio_of(block: &EnrichBlock, columns: &Map<String, Value>) -> Option<AudioInput> {
    let audio = &block.audio;
    let text = |name: &str| {
        columns
            .get(name)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    Some(AudioInput {
        uri: text(&audio.path)?.to_owned(),
        mime_type: text(&audio.content_type)?.to_owned(),
        sha256: text(&audio.sha256)?.to_owned(),
        bytes: columns.get(&audio.size).and_then(Value::as_u64)?,
        duration_seconds: None,
    })
}

fn key_value(value: &Value) -> Option<String> {
    match value {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        _ => None,
    }
}

/// The keys of a list, read from its file or its stream. A list that cannot be read is refused under
/// `code`, at `path`.
fn load_keys(
    list: &SkipConfig,
    relations: &Relations,
    base: &Path,
    code: &'static str,
    path: &str,
) -> Result<HashSet<String>, RowError> {
    let invalid = |message: String| RowError::list(code, path, message);
    let mut values = HashSet::new();
    if let Some(file) = &list.path {
        let file = base.join(file);
        let handle =
            std::fs::File::open(&file).map_err(|e| invalid(format!("cannot open list: {e}")))?;
        if file.extension().and_then(|v| v.to_str()) == Some("csv") {
            let mut reader = csv::Reader::from_reader(handle);
            let headers = reader
                .headers()
                .map_err(|e| invalid(e.to_string()))?
                .clone();
            let positions: Vec<_> = headers
                .iter()
                .enumerate()
                .filter(|(_, h)| *h == list.list_key)
                .map(|(i, _)| i)
                .collect();
            if positions.len() != 1 {
                return Err(invalid(format!(
                    "list must have exactly one `{}` column",
                    list.list_key
                )));
            }
            for row in reader.records() {
                let row = row.map_err(|e| invalid(e.to_string()))?;
                let value = row
                    .get(positions[0])
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("empty list key".into()))?;
                values.insert(value.to_owned());
            }
        } else if file.extension().and_then(|v| v.to_str()) == Some("parquet") {
            let builder =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(handle)
                    .map_err(|e| invalid(e.to_string()))?;
            if builder.schema().column_with_name(&list.list_key).is_none() {
                return Err(invalid(format!("missing list column `{}`", list.list_key)));
            }
            let reader = builder.build().map_err(|e| invalid(e.to_string()))?;
            let batches: Vec<_> = reader
                .collect::<Result<_, _>>()
                .map_err(|e: arrow::error::ArrowError| invalid(e.to_string()))?;
            for row in
                batches_to_rows(&batches).map_err(|_| invalid("cannot decode list".into()))?
            {
                values.insert(
                    row.get(&list.list_key)
                        .and_then(key_value)
                        .ok_or_else(|| invalid("missing or invalid list key".into()))?,
                );
            }
        } else {
            return Err(invalid("list path must end in .csv or .parquet".into()));
        }
    } else if let Some(stream) = &list.stream {
        let batches = relations
            .get(stream)
            .ok_or_else(|| invalid(format!("list stream `{stream}` is missing")))?;
        if batches
            .first()
            .is_none_or(|b| b.schema().column_with_name(&list.list_key).is_none())
        {
            return Err(invalid(format!("missing list column `{}`", list.list_key)));
        }
        for row in
            batches_to_rows(batches).map_err(|_| invalid("cannot decode list stream".into()))?
        {
            values.insert(
                row.get(&list.list_key)
                    .and_then(key_value)
                    .ok_or_else(|| invalid("missing or invalid list key".into()))?,
            );
        }
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;
    use std::path::PathBuf;

    /// The day the guards measure age from.
    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 22, 12, 0, 0).unwrap()
    }

    /// The Pipeline a companion reads, rebuilt from the one stage of the example `text`: `enrich` is the
    /// tool's own block (the stage without `input` and `output`, with `stream` and its tables without
    /// `schema`), and `output.stream_schemas` holds the schema of each table.
    fn rebuilt(text: &str) -> Value {
        let mut pipeline: Value = serde_saphyr::from_str(text).unwrap();
        let id = pipeline["enrich"]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .unwrap()
            .clone();
        let mut stage = pipeline["enrich"][&id].take();
        let stream = stage["input"]["stream"].clone();
        let placement = stage.as_object_mut().unwrap().remove("output");
        stage.as_object_mut().unwrap().remove("input");
        stage["stream"] = stream;
        let mut schemas = serde_json::Map::new();
        for (table, output) in stage["outputs"].as_object_mut().unwrap() {
            schemas.insert(
                table.clone(),
                output.as_object_mut().unwrap().remove("schema").unwrap(),
            );
        }
        let mut output = placement.unwrap_or_else(|| json!({}));
        output["write_mode"] = json!("append_deduped");
        output["schema"] = json!({"type": "object"});
        output["stream_schemas"] = Value::Object(schemas);
        pipeline["enrich"] = stage;
        pipeline["output"] = output;
        pipeline
    }

    /// The example pipeline with `edit` applied, parsed into its enrich block.
    fn block(edit: impl FnOnce(&mut Value)) -> (EnrichBlock, Value) {
        let text =
            include_str!("../../examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml");
        let mut pipeline = rebuilt(text);
        edit(&mut pipeline);
        let block = runnel_enrich::parse_enrich(&pipeline["enrich"], &pipeline, None).unwrap();
        (block, pipeline)
    }

    /// A landed memo row: its status, its start time and the size of its audio.
    fn row(memo: &str, status: &str, started: Option<&str>, bytes: u64) -> Value {
        let mut columns = json!({
            "survey_id": format!("conv-{memo}"),
            "memo_id": memo,
            "_runnel_file_path": format!("gs://example-bucket/{memo}.webm"),
            "_runnel_file_sha256": "a".repeat(64),
            "_runnel_file_content_type": "audio/webm",
            "_runnel_file_bytes": bytes,
            "_runnel_file_status": status,
        });
        if let Some(started) = started {
            columns["started_at"] = json!(started);
        }
        columns
    }

    /// A directory of one test, with the given lists written into it.
    fn dir_with(files: &[(&str, &str)]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("enrich-window-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        for (name, text) in files {
            std::fs::write(dir.join(name), text).unwrap();
        }
        dir
    }

    fn window_of(block: &EnrichBlock, rows: &[Value], dir: &Path) -> Result<Window, RowError> {
        window(
            block,
            &block.outputs[0],
            rows,
            true,
            &Relations::new(),
            dir,
            now(),
        )
    }

    /// A population list of survey_memos, a skip list, a 30-day recency guard and a media floor
    /// of 1000 bytes, with a cap of 2000 bytes.
    fn guarded() -> (EnrichBlock, Value) {
        block(|c| {
            c["enrich"]["only"] =
                json!({"path": "listed_memos.csv", "input_key": "memo_id", "list_key": "memo_id"});
            c["enrich"]["skip"] =
                json!({"path": "skip.csv", "input_key": "memo_id", "list_key": "memo_id"});
            c["enrich"]["recency"] = json!({"column": "started_at", "max_age_days": 30});
            c["enrich"]["audio"]["min_bytes"] = json!(1000);
            c["enrich"]["audio"]["max_bytes"] = json!(2000);
        })
    }

    #[test]
    fn each_row_is_left_out_under_the_first_guard_it_fails_and_the_rest_are_kept() {
        let dir = dir_with(&[
            ("skip.csv", "memo_id\nr-listed\nr-both\n"),
            (
                "listed_memos.csv",
                "memo_id\nr-listed\nr-both\nr-failed\nr-old\nr-small\nr-big\nr-ok\n",
            ),
        ]);
        let (block, _) = guarded();
        let rows = vec![
            // In the skip list and in the population: the skip list wins.
            row("r-listed", "stored", Some("2026-11-20T10:00:00Z"), 5000),
            // Not in the population.
            row("r-out", "stored", Some("2026-11-20T10:00:00Z"), 5000),
            // Failed, and also too small: the status is the reason.
            row("r-failed", "failed", Some("2026-11-20T10:00:00Z"), 10),
            // Stored, in the population, 40 days old.
            row("r-old", "stored", Some("2026-10-13T10:00:00Z"), 5000),
            // Stored and recent, but under the floor.
            row("r-small", "stored", Some("2026-11-20T10:00:00Z"), 999),
            // Stored and recent, but over the cap.
            row("r-big", "stored", Some("2026-11-20T10:00:00Z"), 2001),
            row("r-ok", "reused", Some("2026-11-20T10:00:00Z"), 1000),
        ];
        let found = window_of(&block, &rows, &dir).unwrap_or_else(|e| panic!("{}", e.message));
        assert_eq!(found.items.len(), 1);
        assert_eq!(found.items[0].key, "conv-r-ok/r-ok");
        assert_eq!(
            found.skipped,
            Skips {
                skip_list: 1,
                not_in_population: 1,
                status: 1,
                no_file: 0,
                too_old: 1,
                media_too_small: 1,
                media_too_large: 1,
                over_run_cap: 0,
            }
        );
        assert_eq!(found.skipped.total(), 6);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_status_other_than_stored_or_reused_is_skipped_as_status_with_no_other_guard() {
        let (block, _) = block(|_| {});
        let rows = vec![
            row("r-failed", "failed", None, 5000),
            row("r-pending", "pending", None, 5000),
            row("r-stored", "stored", None, 5000),
            row("r-reused", "reused", None, 5000),
        ];
        let found = window_of(&block, &rows, &dir_with(&[])).unwrap();
        assert_eq!(found.items.len(), 2);
        assert_eq!(
            found.skipped,
            Skips {
                status: 2,
                ..Skips::default()
            }
        );
    }

    /// A row of a stream that lists its files: the list is JSON text, one element per file.
    fn listed_row(memo: &str, files: &[(&str, &str, u64)]) -> Value {
        let list: Vec<Value> = files
            .iter()
            .map(|(content_type, status, bytes)| {
                json!({
                    "path": format!("gs://example-bucket/{memo}/{content_type}"),
                    "sha256": "b".repeat(64),
                    "content_type": content_type,
                    "bytes": bytes,
                    "status": status,
                })
            })
            .collect();
        json!({
            "survey_id": format!("conv-{memo}"),
            "memo_id": memo,
            "_runnel_files": if list.is_empty() { Value::Null } else { json!(Value::Array(list).to_string()) },
        })
    }

    fn listing() -> (EnrichBlock, Value) {
        block(|c| {
            c["enrich"]["audio"] = json!({
                "list": "_runnel_files",
                "pick": {"content_type_prefix": "audio/"},
                "max_bytes": 2000,
            });
        })
    }

    #[test]
    fn a_row_with_two_files_picks_the_audio_one_and_a_row_with_none_is_skipped_as_no_file() {
        let (block, _) = listing();
        let rows = vec![
            listed_row(
                "r-two",
                &[("image/png", "stored", 500), ("audio/webm", "stored", 1500)],
            ),
            listed_row("r-pdf", &[("application/pdf", "stored", 500)]),
            listed_row("r-empty", &[]),
            // An audio file that did not land is not one the stage reads.
            listed_row("r-failed", &[("audio/webm", "failed", 1500)]),
            // The first audio file that landed wins.
            listed_row(
                "r-first",
                &[
                    ("audio/mp4", "failed", 10),
                    ("audio/mp4", "reused", 900),
                    ("audio/webm", "stored", 1100),
                ],
            ),
            listed_row("r-big", &[("audio/webm", "stored", 3000)]),
        ];
        let found = window_of(&block, &rows, &dir_with(&[])).unwrap();
        let picked: Vec<_> = found
            .items
            .iter()
            .map(|item| {
                item.audio
                    .as_ref()
                    .map(|audio| (audio.mime_type.clone(), audio.bytes))
            })
            .collect();
        assert_eq!(
            picked,
            [
                Some(("audio/webm".to_owned(), 1500)),
                Some(("audio/mp4".to_owned(), 900)),
            ]
        );
        assert_eq!(
            found.items[0].audio.as_ref().unwrap().uri,
            "gs://example-bucket/r-two/audio/webm"
        );
        assert_eq!(
            found.skipped,
            Skips {
                no_file: 3,
                media_too_large: 1,
                ..Skips::default()
            }
        );
    }

    #[test]
    fn a_list_column_may_hold_the_array_itself() {
        let (block, _) = listing();
        let mut row = listed_row("r-array", &[("audio/webm", "stored", 1500)]);
        let text = row["_runnel_files"].as_str().unwrap().to_owned();
        row["_runnel_files"] = serde_json::from_str(&text).unwrap();
        let found = window_of(&block, &[row], &dir_with(&[])).unwrap();
        assert_eq!(found.items.len(), 1);
    }

    #[test]
    fn a_population_list_keeps_its_rows_and_counts_the_rest() {
        let dir = dir_with(&[("listed_memos.csv", "memo_id\nr1\n")]);
        let (block, _) = block(|c| {
            c["enrich"]["only"] =
                json!({"path": "listed_memos.csv", "input_key": "memo_id", "list_key": "memo_id"});
        });
        let rows = vec![
            row("r1", "stored", None, 5000),
            row("r2", "stored", None, 5000),
        ];
        let found = window_of(&block, &rows, &dir).unwrap();
        assert_eq!(found.items.len(), 1);
        assert_eq!(found.skipped.not_in_population, 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_row_with_no_readable_recency_timestamp_refuses_the_window() {
        let (block, _) = block(|c| {
            c["enrich"]["recency"] = json!({"column": "started_at", "max_age_days": 30});
        });
        let rows = vec![row("r1", "stored", None, 5000)];
        let error = window_of(&block, &rows, &dir_with(&[]))
            .err()
            .expect("refused");
        assert_eq!(error.code, "ENR-INPUT-INVALID");
        assert_eq!(error.path, "/enrich/recency/column");
        let rows = vec![row("r1", "stored", Some("last tuesday"), 5000)];
        assert!(window_of(&block, &rows, &dir_with(&[])).is_err());
    }

    #[test]
    fn a_recency_timestamp_is_read_in_the_forms_arrow_and_a_date_write() {
        let text = |value: &str| json!(value);
        for value in [
            "2026-11-20T10:00:00.000000Z",
            "2026-11-20T10:00:00+00:00",
            "2026-11-20 10:00:00",
            "2026-11-20T10:00:00",
            "2026-11-20",
        ] {
            let parsed = timestamp_of(&text(value)).unwrap_or_else(|| panic!("{value}"));
            assert_eq!(parsed.date_naive().to_string(), "2026-11-20", "{value}");
        }
        assert!(timestamp_of(&json!(null)).is_none());
        assert!(timestamp_of(&json!(1_700_000_000)).is_none());
    }

    #[test]
    fn the_media_floor_and_cap_include_their_bounds() {
        let (block, _) = guarded();
        let rows = vec![
            row("r-floor", "stored", Some("2026-11-20T10:00:00Z"), 1000),
            row("r-cap", "stored", Some("2026-11-20T10:00:00Z"), 2000),
        ];
        let dir = dir_with(&[
            ("skip.csv", "memo_id\n"),
            ("listed_memos.csv", "memo_id\nr-floor\nr-cap\n"),
        ]);
        let found = window_of(&block, &rows, &dir).unwrap();
        assert_eq!(found.items.len(), 2);
        assert_eq!(found.skipped.total(), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_population_list_that_cannot_be_read_is_refused_under_its_own_code() {
        let (block, _) = block(|c| {
            c["enrich"]["only"] =
                json!({"path": "missing.csv", "input_key": "memo_id", "list_key": "memo_id"});
        });
        let error = window_of(&block, &[row("r1", "stored", None, 5000)], &dir_with(&[]))
            .err()
            .expect("refused");
        assert_eq!(error.code, "ENR-ONLY-LIST-INVALID");
        assert_eq!(error.path, "/enrich/only");
    }

    #[test]
    fn a_population_list_without_its_key_column_is_refused_under_its_own_code() {
        let dir = dir_with(&[("listed_memos.csv", "wrong_column\nr1\n")]);
        let (block, _) = block(|c| {
            c["enrich"]["only"] =
                json!({"path": "listed_memos.csv", "input_key": "memo_id", "list_key": "memo_id"});
        });
        let error = window_of(&block, &[row("r1", "stored", None, 5000)], &dir)
            .err()
            .expect("refused");
        assert_eq!(error.code, "ENR-ONLY-LIST-INVALID");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_memo_skip_list_keeps_its_code() {
        let (block, _) = block(|c| {
            c["enrich"]["skip"] =
                json!({"path": "missing.csv", "input_key": "memo_id", "list_key": "memo_id"});
        });
        let error = window_of(&block, &[row("r1", "stored", None, 5000)], &dir_with(&[]))
            .err()
            .expect("refused");
        assert_eq!(error.code, "RNL-ENRICH-SKIP-INVALID");
        assert_eq!(error.path, "/enrich/skip");
    }

    #[test]
    fn skip_filter_reloads_and_rejects_bad_lists() {
        let text =
            include_str!("../../examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml");
        let mut pipeline = rebuilt(text);
        pipeline["enrich"]["skip"] =
            json!({"path":"skip.csv", "input_key":"memo_id", "list_key":"id"});
        let block = runnel_enrich::parse_enrich(&pipeline["enrich"], &pipeline, None).unwrap();
        let dir = std::env::temp_dir().join(format!("enrich-skip-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("skip.csv");
        let rows = vec![
            json!({"survey_id":"c", "memo_id":"r1"}),
            json!({"survey_id":"c", "memo_id":"r2"}),
        ];
        std::fs::write(&path, "id\nr1\n").unwrap();
        let first = window(
            &block,
            &block.outputs[0],
            &rows,
            false,
            &Relations::new(),
            &dir,
            now(),
        )
        .unwrap_or_else(|e| panic!("{}", e.message));
        assert_eq!((first.items.len(), first.skipped.skip_list), (1, 1));
        std::fs::write(&path, "id\nr1\nr2\n").unwrap();
        let second = window(
            &block,
            &block.outputs[0],
            &rows,
            false,
            &Relations::new(),
            &dir,
            now(),
        )
        .unwrap_or_else(|e| panic!("{}", e.message));
        assert_eq!((second.items.len(), second.skipped.skip_list), (0, 2));
        std::fs::write(&path, "wrong\nr1\n").unwrap();
        assert!(
            window(
                &block,
                &block.outputs[0],
                &rows,
                false,
                &Relations::new(),
                &dir,
                now()
            )
            .is_err()
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn skip_filter_reads_stream_with_prod_columns() {
        use arrow::array::{Date32Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let text =
            include_str!("../../examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml");
        let mut pipeline = rebuilt(text);
        pipeline["streams"] = json!([
            {"name": "survey_memos", "sync_mode": "incremental"},
            {"name": "memo_skip", "sync_mode": "full_refresh"}
        ]);
        pipeline["enrich"]["skip"] =
            json!({"stream": "memo_skip", "input_key": "memo_id", "list_key": "memo_id"});
        let block = runnel_enrich::parse_enrich(&pipeline["enrich"], &pipeline, None).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("pipeline", DataType::Utf8, false),
            Field::new("unit_id", DataType::Utf8, false),
            Field::new("survey_date", DataType::Date32, false),
            Field::new("survey_id", DataType::Utf8, false),
            Field::new("memo_id", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![
                    "herbarium_growth_cause",
                    "herbarium_pollination_check",
                ])),
                Arc::new(StringArray::from(vec![
                    "11111111-1111-4111-8111-111111111111",
                    "11111111-1111-4111-8111-111111111111",
                ])),
                Arc::new(Date32Array::from(vec![20_700, 20_700])),
                Arc::new(StringArray::from(vec![
                    "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                    "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                ])),
                Arc::new(StringArray::from(vec![
                    "11111111-1111-4111-8111-111111111111",
                    "11111111-1111-4111-8111-111111111111",
                ])),
            ],
        )
        .unwrap();
        let mut relations = Relations::new();
        relations.insert("memo_skip".to_owned(), vec![batch]);

        let rows = vec![
            json!({
                "survey_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                "memo_id": "11111111-1111-4111-8111-111111111111"
            }),
            json!({
                // Same survey_id, different memo_id: must NOT be skipped.
                "survey_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                "memo_id": "22222222-2222-4222-8222-222222222222"
            }),
        ];
        let found = window(
            &block,
            &block.outputs[0],
            &rows,
            false,
            &relations,
            Path::new("."),
            now(),
        )
        .unwrap_or_else(|e| panic!("{}", e.message));
        assert_eq!((found.items.len(), found.skipped.skip_list), (1, 1));
        assert_eq!(
            found.items[0].columns["memo_id"],
            "22222222-2222-4222-8222-222222222222"
        );
    }

    #[test]
    fn skip_filter_reads_raw_survey_memos_columns() {
        use arrow::array::{Date32Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        // The example reads the raw survey_memos stream (raw/herbarium/survey_memos), which names the
        // memo `id` and the survey `surveyId`. The skip list names the same
        // memo `memo_id`, so the skip input key is `id`.
        let text =
            include_str!("../../examples/herbarium-memos/pipelines/herbarium-memos-memo-skip.yaml");
        let pipeline = rebuilt(text);
        let block = runnel_enrich::parse_enrich(&pipeline["enrich"], &pipeline, None).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("pipeline", DataType::Utf8, false),
            Field::new("unit_id", DataType::Utf8, false),
            Field::new("survey_date", DataType::Date32, false),
            Field::new("survey_id", DataType::Utf8, false),
            Field::new("memo_id", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["herbarium_growth_cause"])),
                Arc::new(StringArray::from(vec![
                    "11111111-1111-4111-8111-111111111111",
                ])),
                Arc::new(Date32Array::from(vec![20_700])),
                Arc::new(StringArray::from(vec![
                    "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                ])),
                Arc::new(StringArray::from(vec![
                    "11111111-1111-4111-8111-111111111111",
                ])),
            ],
        )
        .unwrap();
        let mut relations = Relations::new();
        relations.insert("memo_skip".to_owned(), vec![batch]);

        // Rows with the real raw column names: the first is in the skip list, the second is new
        // and stored, the third is new but its audio is deferred.
        let audio = |status: &str| {
            json!({
                "surveyId": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                "startTime": "2026-11-20T10:00:00Z",
                "endTime": "2026-11-20T10:05:00Z",
                "_runnel_record_json": "{}",
                "_runnel_file_path": "gs://example-bucket/raw/herbarium/_files/survey_memos/a.webm",
                "_runnel_file_sha256": "0000000000000000000000000000000000000000000000000000000000000000",
                "_runnel_file_content_type": "audio/webm",
                "_runnel_file_bytes": 1024,
                "_runnel_file_status": status
            })
        };
        let mut listed = audio("stored");
        listed["id"] = json!("11111111-1111-4111-8111-111111111111");
        let mut new = audio("stored");
        new["id"] = json!("22222222-2222-4222-8222-222222222222");
        let mut deferred = audio("deferred");
        deferred["id"] = json!("33333333-3333-4333-8333-333333333333");
        let rows = vec![listed, new, deferred];

        let found = window(
            &block,
            &block.outputs[0],
            &rows,
            true,
            &relations,
            Path::new("."),
            Utc::now(),
        )
        .unwrap_or_else(|e| panic!("{}", e.message));
        assert_eq!(
            (
                found.items.len(),
                found.skipped.total(),
                found.skipped.skip_list
            ),
            (1, 2, 1)
        );
        assert_eq!(
            found.items[0].key,
            "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa/22222222-2222-4222-8222-222222222222"
        );
    }
}
