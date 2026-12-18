//! Parses and checks the `enrich` block of a Pipeline document. Every refusal is collected, so
//! one run reports them all, each with its JSON pointer and a registered `ENR-*` code.

use std::collections::BTreeSet;

use serde_json::{Map, Value};

use crate::block::{
    AudioConfig, AudioPick, BatchConfig, BudgetConfig, EnrichBlock, LimitsConfig, Mode,
    ModelConfig, OutputSpec, Period, Pricing, Provider, RateConfig, Recency, SkipConfig, Source,
};
use crate::diagnostics::Diagnostic;
use crate::operations::read_operations;
use crate::read::{INVALID, Reader, is_column_name, is_identifier, segment};

/// The most output tables one block may name.
pub const MAX_OUTPUTS: usize = 16;
/// The most operations one output may name.
pub(crate) const MAX_OPERATIONS: usize = 32;
/// The most columns one primary key may name.
const MAX_KEY_COLUMNS: usize = 16;
pub(crate) const MAX_NAME_BYTES: usize = 64;

/// The default names of the columns Runnel puts on a record row of a raw-file pipeline.
const DEFAULT_PATH: &str = "_runnel_file_path";
const DEFAULT_SHA256: &str = "_runnel_file_sha256";
const DEFAULT_CONTENT_TYPE: &str = "_runnel_file_content_type";
const DEFAULT_SIZE: &str = "_runnel_file_bytes";
const DEFAULT_STATUS: &str = "_runnel_file_status";
/// The statuses of a raw-file row whose object is stored and can be read.
const DEFAULT_STATUS_IN: [&str; 2] = ["stored", "reused"];
const DEFAULT_MAX_BYTES: u64 = 104_857_600;
const DEFAULT_MAX_SECONDS: u64 = 3600;
/// The longest recency window, in days: a century.
const MAX_AGE_DAYS: u64 = 36_500;
const LIST_SOURCE: &str = "A key list names its source: exactly one of path or stream.";
const LIST_STREAM: &str =
    "The list must be a separate stream selected with full_refresh so every run reads all keys.";

/// The registered codes of a key list's refusals: the skip list and the population list are read the
/// same way, and refused under their own codes.
#[derive(Clone, Copy)]
struct ListCodes {
    /// The list names no source, or both.
    source: &'static str,
    /// The list's stream is not a full-refresh stream of its own.
    stream: &'static str,
}

const SKIP_CODES: ListCodes = ListCodes {
    source: "ENR-FIELD-INVALID",
    stream: "RNL-ENRICH-SKIP-INVALID",
};
const ONLY_CODES: ListCodes = ListCodes {
    source: "ENR-ONLY-LIST-INVALID",
    stream: "ENR-ONLY-LIST-INVALID",
};

/// Parses `block` (the value of `enrich`) against its Pipeline document. `input_columns` are the
/// columns the input rows are known to have, when the caller knows them (a `files` source that
/// declares its columns). They are the names an operation may not take and the columns `from:
/// input.<column>` may read. `None` means unknown: those two checks are skipped.
pub fn parse(
    block: &Value,
    pipeline: &Value,
    input_columns: Option<&BTreeSet<String>>,
) -> Result<EnrichBlock, Vec<Diagnostic>> {
    let mut reader = Reader::new("pipeline");
    if pipeline.get("transform").is_some() {
        reader.push(
            "ENR-TRANSFORM-BLOCK-PRESENT",
            "/transform",
            "A pipeline holds a transform block or an enrich block, not both: run the transform on the pipeline that reads this one's output.",
        );
    }
    let Some(map) = reader.object(block, "/enrich") else {
        return Err(reader.errors);
    };
    reader.only(
        map,
        &[
            "stream",
            "skip",
            "only",
            "recency",
            "allow_input",
            "mode",
            "batch",
            "audio",
            "model",
            "rate",
            "budget",
            "limits",
            "outputs",
        ],
        "/enrich",
    );
    let mode = match map.get("mode").map(Value::as_str) {
        None => Mode::Online,
        Some(Some("online")) => Mode::Online,
        Some(Some("batch")) => Mode::Batch,
        Some(_) => {
            reader.invalid("/enrich/mode", "`online` or `batch`");
            Mode::Online
        }
    };
    let stream = reader.required_string(
        map,
        "stream",
        "/enrich",
        MAX_NAME_BYTES,
        |_| true,
        "a stream name",
    );
    if let Some(stream) = &stream {
        let streams: Vec<&str> = pipeline
            .get("streams")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|s| s.get("name").and_then(Value::as_str))
            .collect();
        if !streams.contains(&stream.as_str()) {
            reader.push(
                "ENR-STREAM-UNKNOWN",
                "/enrich/stream",
                "The stream is not one of the pipeline's streams.",
            );
        }
    }
    let skip = read_list(&mut reader, map.get("skip"), "/enrich/skip", SKIP_CODES);
    check_list_stream(
        &mut reader,
        skip.as_ref(),
        stream.as_ref(),
        pipeline,
        "/enrich/skip/stream",
        SKIP_CODES,
    );
    let only = read_list(&mut reader, map.get("only"), "/enrich/only", ONLY_CODES);
    check_list_stream(
        &mut reader,
        only.as_ref(),
        stream.as_ref(),
        pipeline,
        "/enrich/only/stream",
        ONLY_CODES,
    );
    let recency = read_recency(&mut reader, map.get("recency"), input_columns);
    let allow_input = read_allow_input(&mut reader, map.get("allow_input"), input_columns);
    let batch = read_batch(&mut reader, map.get("batch"), mode);
    let audio = read_audio(&mut reader, map.get("audio"));
    let model = read_model(&mut reader, map.get("model"));
    let rate = read_rate(&mut reader, map.get("rate"));
    let budget = read_budget(&mut reader, map.get("budget"));
    let limits = read_limits(&mut reader, map.get("limits"));
    let mut known: BTreeSet<String> = audio.columns().iter().map(|c| (*c).to_owned()).collect();
    if let Some(columns) = input_columns {
        known.extend(columns.iter().cloned());
    }
    let inputs = Inputs {
        names: known,
        declared: input_columns,
    };
    let outputs = read_outputs(&mut reader, map.get("outputs"), &inputs);
    if let Some(allow) = &allow_input {
        check_reads_allowed(&mut reader, &outputs, allow);
    }
    if !reader.errors.is_empty() {
        return Err(reader.errors);
    }
    let (Some(stream), Some(model)) = (stream, model) else {
        return Err(reader.errors);
    };
    Ok(EnrichBlock {
        stream,
        skip,
        only,
        recency,
        allow_input,
        mode,
        batch,
        audio,
        model,
        rate,
        budget,
        limits,
        outputs,
    })
}

/// The input columns an operation's name and `from` are checked against.
pub(crate) struct Inputs<'a> {
    /// The audio columns and the declared input columns.
    pub(crate) names: BTreeSet<String>,
    /// The caller's declared input columns, when it has them.
    pub(crate) declared: Option<&'a BTreeSet<String>>,
}

/// A key list: a file or a stream of the pipeline that holds the keys, and the input column and the
/// list column they are matched on.
fn read_list(
    reader: &mut Reader,
    value: Option<&Value>,
    at: &str,
    codes: ListCodes,
) -> Option<SkipConfig> {
    let object = reader.object(value?, at)?;
    reader.only(object, &["path", "stream", "input_key", "list_key"], at);
    let path = reader.string(object, "path", at, 4096, |_| true, "a path");
    let stream = reader.string(
        object,
        "stream",
        at,
        MAX_NAME_BYTES,
        |_| true,
        "a stream name",
    );
    if path.is_some() == stream.is_some() {
        reader.push(codes.source, at, LIST_SOURCE);
    }
    let input_key = reader.required_string(
        object,
        "input_key",
        at,
        MAX_NAME_BYTES,
        is_column_name,
        "a column name",
    );
    let list_key = reader.required_string(
        object,
        "list_key",
        at,
        MAX_NAME_BYTES,
        is_column_name,
        "a column name",
    );
    Some(SkipConfig {
        path,
        stream,
        input_key: input_key?,
        list_key: list_key?,
    })
}

/// A list that reads a stream must read a stream of the pipeline that is not the input stream and
/// is selected with `full_refresh`, so that every run reads every key.
fn check_list_stream(
    reader: &mut Reader,
    list: Option<&SkipConfig>,
    input: Option<&String>,
    pipeline: &Value,
    at: &str,
    codes: ListCodes,
) {
    let Some(list_stream) = list.and_then(|list| list.stream.as_ref()) else {
        return;
    };
    let selected = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .and_then(|streams| {
            streams
                .iter()
                .find(|item| item.get("name").and_then(Value::as_str) == Some(list_stream))
        });
    if input == Some(list_stream)
        || selected
            .and_then(|item| item.get("sync_mode"))
            .and_then(Value::as_str)
            != Some("full_refresh")
    {
        reader.push(codes.stream, at, LIST_STREAM);
    }
}

/// The recency guard: an input column that holds a timestamp, and the age in days past which a row is
/// too old. The column must be one of the declared input columns, when the caller declares them.
fn read_recency(
    reader: &mut Reader,
    value: Option<&Value>,
    input_columns: Option<&BTreeSet<String>>,
) -> Option<Recency> {
    let at = "/enrich/recency";
    let map = reader.object(value?, at)?;
    reader.only(map, &["column", "max_age_days"], at);
    let column = reader.required_string(
        map,
        "column",
        at,
        MAX_NAME_BYTES,
        is_column_name,
        "a column name",
    );
    if !map.contains_key("max_age_days") {
        reader.required(&format!("{at}/max_age_days"));
    }
    let days = reader.integer(map, "max_age_days", at, 1, MAX_AGE_DAYS);
    if let (Some(column), Some(declared)) = (&column, input_columns)
        && !declared.contains(column)
    {
        reader.push_detail(
            "ENR-FIELD-INVALID",
            &format!("{at}/column"),
            INVALID,
            format!("`{column}` is not one of the input columns"),
        );
    }
    Some(Recency {
        column: column?,
        max_age_days: days? as u32,
    })
}

/// The allow-list of input fields: columns, or paths into a JSON column. Each entry is a name or
/// names joined by dots; its first name must be an input column when the caller declares them.
fn read_allow_input(
    reader: &mut Reader,
    value: Option<&Value>,
    input_columns: Option<&BTreeSet<String>>,
) -> Option<Vec<String>> {
    let at = "/enrich/allow_input";
    let value = value?;
    let Some(items) = value.as_array() else {
        reader.invalid(at, "a list of input columns or paths");
        return None;
    };
    if items.is_empty() || items.len() > crate::allow::MAX_ENTRIES {
        reader.invalid(at, "1 to 64 entries");
        return None;
    }
    let mut found: Vec<String> = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let here = format!("{at}/{index}");
        let Some(text) = item
            .as_str()
            .filter(|text| crate::allow::segments(text).is_some())
        else {
            reader.invalid(
                &here,
                "a column name, or names joined by dots (`column.key.key`, at most 8 names)",
            );
            continue;
        };
        if found.iter().any(|entry| entry == text) {
            reader.invalid(&here, "an entry that is not repeated");
            continue;
        }
        let column = text.split('.').next().unwrap_or(text);
        if input_columns.is_some_and(|declared| !declared.contains(column)) {
            reader.push_detail(
                "ENR-ALLOW-PATH-UNKNOWN",
                &here,
                "An allow_input entry starts with a name that is not an input column.",
                format!("`{text}`"),
            );
            continue;
        }
        found.push(text.to_owned());
    }
    Some(found)
}

/// An operation that reads `input.<column>` reads a whole column, so the list must name it.
fn check_reads_allowed(reader: &mut Reader, outputs: &[OutputSpec], allow: &[String]) {
    for output in outputs {
        for operation in &output.operations {
            if let Source::Input(column) = &operation.from
                && !allow.iter().any(|entry| entry == column)
            {
                reader.push_detail(
                    "ENR-INPUT-NOT-ALLOWED",
                    &format!(
                        "/enrich/outputs/{}/operations/{}/from",
                        segment(&output.table),
                        segment(&operation.name)
                    ),
                    "An operation reads an input column that enrich.<stage>.allow_input does not list.",
                    format!("`input.{column}`"),
                );
            }
        }
    }
}

/// The `batch` block: valid only with `mode: batch`, where the defaults fill what it leaves out.
fn read_batch(reader: &mut Reader, value: Option<&Value>, mode: Mode) -> Option<BatchConfig> {
    let at = "/enrich/batch";
    if mode != Mode::Batch {
        if value.is_some() {
            reader.push(
                "ENR-BATCH-REQUIRES-BATCH-MODE",
                at,
                "A batch block sets the cadence of batch mode: set `mode: batch`, or remove the block.",
            );
        }
        return None;
    }
    let mut batch = BatchConfig::default();
    let Some(map) = value.and_then(|v| reader.object(v, at)) else {
        return Some(batch);
    };
    reader.only(
        map,
        &[
            "submit_interval_seconds",
            "poll_interval_seconds",
            "min_items",
            "max_wait_seconds",
            "max_open_jobs",
        ],
        at,
    );
    // The submit and the wait are up to a week; a poll is up to a day.
    if let Some(n) = reader.integer(map, "submit_interval_seconds", at, 60, 604_800) {
        batch.submit_interval_seconds = n as u32;
    }
    if let Some(n) = reader.integer(map, "poll_interval_seconds", at, 10, 86_400) {
        batch.poll_interval_seconds = n as u32;
    }
    if let Some(n) = reader.integer(map, "min_items", at, 1, 10_000_000) {
        batch.min_items = n as u32;
    }
    if let Some(n) = reader.integer(map, "max_wait_seconds", at, 60, 604_800) {
        batch.max_wait_seconds = n as u32;
    }
    if let Some(n) = reader.integer(map, "max_open_jobs", at, 1, 64) {
        batch.max_open_jobs = n as u32;
    }
    Some(batch)
}

fn read_audio(reader: &mut Reader, value: Option<&Value>) -> AudioConfig {
    let mut audio = AudioConfig {
        path: DEFAULT_PATH.to_owned(),
        sha256: DEFAULT_SHA256.to_owned(),
        content_type: DEFAULT_CONTENT_TYPE.to_owned(),
        size: DEFAULT_SIZE.to_owned(),
        status: DEFAULT_STATUS.to_owned(),
        status_in: DEFAULT_STATUS_IN.iter().map(|s| (*s).to_owned()).collect(),
        max_bytes: DEFAULT_MAX_BYTES,
        max_seconds: DEFAULT_MAX_SECONDS as u32,
        min_bytes: 0,
        allow_inline_audio: false,
        list: None,
        pick: None,
    };
    let at = "/enrich/audio";
    let Some(map) = value.and_then(|v| reader.object(v, at)) else {
        return audio;
    };
    reader.only(
        map,
        &[
            "path",
            "sha256",
            "content_type",
            "size",
            "status",
            "status_in",
            "max_bytes",
            "max_seconds",
            "min_bytes",
            "allow_inline_audio",
            "list",
            "pick",
        ],
        at,
    );
    for (key, slot) in [
        ("path", &mut audio.path),
        ("sha256", &mut audio.sha256),
        ("content_type", &mut audio.content_type),
        ("size", &mut audio.size),
        ("status", &mut audio.status),
    ] {
        if let Some(name) = reader.string(
            map,
            key,
            at,
            MAX_NAME_BYTES,
            is_column_name,
            "a column name of letters, digits and underscores",
        ) {
            *slot = name;
        }
    }
    if let Some(items) = map.get("status_in") {
        match items.as_array().filter(|a| !a.is_empty() && a.len() <= 16) {
            Some(items) => {
                let mut statuses = Vec::new();
                for (index, item) in items.iter().enumerate() {
                    match item.as_str().filter(|s| !s.is_empty() && s.len() <= 32) {
                        Some(status) => statuses.push(status.to_owned()),
                        None => reader.invalid(
                            &format!("{at}/status_in/{index}"),
                            "a status of 1 to 32 bytes",
                        ),
                    }
                }
                if statuses.len() == items.len() {
                    audio.status_in = statuses;
                }
            }
            None => reader.invalid(&format!("{at}/status_in"), "a list of 1 to 16 statuses"),
        }
    }
    if let Some(n) = reader.integer(map, "max_bytes", at, 1, 1 << 40) {
        audio.max_bytes = n;
    }
    if let Some(n) = reader.integer(map, "max_seconds", at, 1, 86_400) {
        audio.max_seconds = n as u32;
    }
    if let Some(n) = reader.integer(map, "min_bytes", at, 0, 1 << 40) {
        audio.min_bytes = n;
    }
    if audio.min_bytes > audio.max_bytes {
        reader.push_detail(
            "ENR-FIELD-INVALID",
            &format!("{at}/min_bytes"),
            INVALID,
            "at most max_bytes".to_owned(),
        );
    }
    if let Some(flag) = reader.boolean(map, "allow_inline_audio", at) {
        audio.allow_inline_audio = flag;
    }
    read_audio_list(reader, map, at, &mut audio);
    audio
}

/// The longest content type prefix `audio.pick` may name, in bytes.
const MAX_PICK_PREFIX_BYTES: usize = 64;

/// `audio.list` and `audio.pick`: the stage reads one element of the list column of a row. The two
/// go together, and `list` replaces the single-file columns, so it cannot be set beside them.
fn read_audio_list(
    reader: &mut Reader,
    map: &serde_json::Map<String, Value>,
    at: &str,
    audio: &mut AudioConfig,
) {
    let list = reader.string(
        map,
        "list",
        at,
        MAX_NAME_BYTES,
        is_column_name,
        "a column name of letters, digits and underscores",
    );
    let pick = match map.get("pick") {
        None => None,
        Some(value) => {
            let pick_at = format!("{at}/pick");
            reader.object(value, &pick_at).and_then(|pick| {
                reader.only(pick, &["content_type_prefix"], &pick_at);
                if !pick.contains_key("content_type_prefix") {
                    reader.invalid(
                        &format!("{pick_at}/content_type_prefix"),
                        "a content type prefix such as `audio/`",
                    );
                }
                reader
                    .string(
                        pick,
                        "content_type_prefix",
                        &pick_at,
                        MAX_PICK_PREFIX_BYTES,
                        |prefix| !prefix.chars().any(char::is_control),
                        "a content type prefix such as `audio/`",
                    )
                    .map(|content_type_prefix| AudioPick {
                        content_type_prefix,
                    })
            })
        }
    };
    match (list, pick) {
        (Some(list), Some(pick)) => {
            for single in ["path", "sha256", "content_type", "size", "status"] {
                if map.contains_key(single) {
                    reader.invalid(
                        &format!("{at}/{single}"),
                        "left out: list names the files, so the single-file columns are not used",
                    );
                }
            }
            audio.list = Some(list);
            audio.pick = Some(pick);
        }
        (Some(_), None) if !map.contains_key("pick") => {
            reader.invalid(&format!("{at}/pick"), "a pick, beside list");
        }
        (None, Some(_)) if !map.contains_key("list") => {
            reader.invalid(&format!("{at}/list"), "a list, beside pick");
        }
        _ => {}
    }
}

/// The longest `model.endpoint`, in bytes.
const MAX_ENDPOINT_BYTES: usize = 256;

fn read_model(reader: &mut Reader, value: Option<&Value>) -> Option<ModelConfig> {
    let at = "/enrich/model";
    let Some(value) = value else {
        reader.required(at);
        return None;
    };
    let map = reader.object(value, at)?;
    reader.only(
        map,
        &[
            "provider",
            "project",
            "location",
            "name",
            "thinking_budget",
            "pricing",
            "endpoint",
            "allow_custom_endpoint",
        ],
        at,
    );
    let provider = match map.get("provider").map(Value::as_str) {
        None => {
            reader.required("/enrich/model/provider");
            None
        }
        Some(Some("vertex")) => Some(Provider::Vertex),
        Some(_) => {
            reader.invalid("/enrich/model/provider", "`vertex`");
            None
        }
    };
    let project = reader.required_string(
        map,
        "project",
        at,
        128,
        |p| {
            p.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == ':' || c == '.')
        },
        "a Google Cloud project ID",
    );
    let location = reader.required_string(
        map,
        "location",
        at,
        64,
        |l| {
            l.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        },
        "a Vertex AI location such as `us-central1` or `global`",
    );
    let name = reader.required_string(
        map,
        "name",
        at,
        128,
        is_model_name,
        "a model name of letters, digits, dots, hyphens and underscores",
    );
    let thinking_budget = reader
        .integer(map, "thinking_budget", at, 0, 32_768)
        .map(|n| n as u32);
    let pricing = map.get("pricing").and_then(|v| read_pricing(reader, v));
    let allow_custom_endpoint = reader
        .boolean(map, "allow_custom_endpoint", at)
        .unwrap_or(false);
    let endpoint = reader.string(
        map,
        "endpoint",
        at,
        MAX_ENDPOINT_BYTES,
        |endpoint| crate::endpoint::is_acceptable(endpoint, allow_custom_endpoint),
        "a Vertex HTTPS origin, or an HTTP origin on a loopback host with a port. Set allow_custom_endpoint: true to trust another HTTPS origin with the Vertex token",
    );
    Some(ModelConfig {
        provider: provider?,
        project: project?,
        location: location?,
        name: name?,
        thinking_budget,
        pricing,
        endpoint,
        allow_custom_endpoint,
    })
}

pub(crate) fn is_model_name(name: &str) -> bool {
    !matches!(name, "." | "..")
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
}

fn read_pricing(reader: &mut Reader, value: &Value) -> Option<Pricing> {
    let at = "/enrich/model/pricing";
    let map = reader.object(value, at)?;
    reader.only(map, &["input_text", "input_audio", "output"], at);
    let mut price = |key: &str| {
        if map.contains_key(key) {
            reader.number(map, key, at, 0.0, None)
        } else {
            reader.required(&format!("{at}/{key}"));
            None
        }
    };
    let input_text = price("input_text");
    let input_audio = price("input_audio");
    let output = price("output");
    Some(Pricing {
        input_text: input_text?,
        input_audio: input_audio?,
        output: output?,
    })
}

fn read_rate(reader: &mut Reader, value: Option<&Value>) -> RateConfig {
    let mut rate = RateConfig::default();
    let at = "/enrich/rate";
    let Some(map) = value.and_then(|v| reader.object(v, at)) else {
        return rate;
    };
    reader.only(
        map,
        &[
            "max_concurrency",
            "requests_per_minute",
            "tokens_per_minute",
            "max_attempts",
            "request_timeout_seconds",
        ],
        at,
    );
    if let Some(n) = reader.integer(map, "max_concurrency", at, 1, 256) {
        rate.max_concurrency = n as u32;
    }
    if let Some(n) = reader.integer(map, "requests_per_minute", at, 1, 1_000_000) {
        rate.requests_per_minute = n as u32;
    }
    if let Some(n) = reader.integer(map, "tokens_per_minute", at, 1, 1 << 40) {
        rate.tokens_per_minute = n;
    }
    if let Some(n) = reader.integer(map, "max_attempts", at, 1, 10) {
        rate.max_attempts = n as u32;
    }
    if let Some(n) = reader.integer(map, "request_timeout_seconds", at, 1, 3600) {
        rate.request_timeout_seconds = n as u32;
    }
    rate
}

/// The caps that earlier versions of the block allowed and that no longer exist, with where each
/// one went. Naming them says what to write instead of only that the key is unknown.
const REMOVED_CAPS: [(&str, &str); 5] = [
    (
        "max_usd_per_run",
        "USD limits were removed: set budget.max_tokens, and keep model.pricing for the USD figures of reports.",
    ),
    (
        "max_usd_per_day",
        "USD limits were removed: set budget.max_tokens with period: day, and keep model.pricing for reports.",
    ),
    (
        "max_tokens_per_run",
        "The per-run token cap was removed because one run is not a bound: set budget.max_tokens, the total of the stage across all its runs.",
    ),
    (
        "max_tokens_per_day",
        "Renamed: set budget.max_tokens with period: day.",
    ),
    (
        "max_calls_per_run",
        "Moved: set enrich.<stage>.limits.max_calls_per_run.",
    ),
];

fn read_budget(reader: &mut Reader, value: Option<&Value>) -> Option<BudgetConfig> {
    let at = "/enrich/budget";
    let map = reader.object(value?, at)?;
    const KEYS: [&str; 4] = [
        "max_input_tokens_per_item",
        "max_output_tokens_per_item",
        "max_tokens",
        "period",
    ];
    for (key, message) in REMOVED_CAPS {
        if map.contains_key(key) {
            reader.push("ENR-UNKNOWN-KEY", &format!("{at}/{key}"), message);
        }
    }
    if map.contains_key("max_items_per_run") {
        reader.push(
            "ENR-UNKNOWN-KEY",
            &format!("{at}/max_items_per_run"),
            "Moved: set enrich.<stage>.limits.max_items_per_run.",
        );
    }
    let removed: Vec<&str> = REMOVED_CAPS
        .iter()
        .map(|(key, _)| *key)
        .chain(["max_items_per_run"])
        .collect();
    let known: Vec<&str> = KEYS.iter().copied().chain(removed).collect();
    reader.only(map, &known, at);
    let tokens = |reader: &mut Reader, key: &str| reader.integer(map, key, at, 1, 1 << 50);
    let period = match map.get("period").map(Value::as_str) {
        None => None,
        Some(Some("day")) => Some(Period::Day),
        Some(Some("month")) => Some(Period::Month),
        Some(_) => {
            reader.invalid("/enrich/budget/period", "`day` or `month`");
            None
        }
    };
    let budget = BudgetConfig {
        max_input_tokens_per_item: tokens(reader, "max_input_tokens_per_item"),
        max_output_tokens_per_item: tokens(reader, "max_output_tokens_per_item"),
        max_tokens: tokens(reader, "max_tokens"),
        period,
    };
    if period.is_some() && !map.contains_key("max_tokens") {
        reader.invalid(
            "/enrich/budget/period",
            "a `max_tokens` for the period to restart",
        );
    }
    if !KEYS.iter().any(|key| map.contains_key(*key)) {
        reader.invalid(at, "at least one limit");
    }
    Some(budget)
}

fn read_limits(reader: &mut Reader, value: Option<&Value>) -> Option<LimitsConfig> {
    let at = "/enrich/limits";
    let map = reader.object(value?, at)?;
    reader.only(map, &["max_calls_per_run", "max_items_per_run"], at);
    let limits = LimitsConfig {
        max_calls_per_run: reader.integer(map, "max_calls_per_run", at, 1, 1 << 32),
        max_items_per_run: reader.integer(map, "max_items_per_run", at, 1, 1 << 32),
    };
    if map.is_empty() {
        reader.invalid(at, "at least one limit");
    }
    Some(limits)
}

fn read_outputs(reader: &mut Reader, value: Option<&Value>, inputs: &Inputs) -> Vec<OutputSpec> {
    let at = "/enrich/outputs";
    let Some(value) = value else {
        reader.required(at);
        return Vec::new();
    };
    let Some(map) = reader.object(value, at) else {
        return Vec::new();
    };
    if map.is_empty() || map.len() > MAX_OUTPUTS {
        reader.invalid(at, "1 to 16 output tables");
        return Vec::new();
    }
    let mut parsed = Vec::new();
    for (table, output) in sorted(map) {
        let base = format!("{at}/{}", segment(table));
        if !is_identifier(table, MAX_NAME_BYTES) {
            reader.invalid(
                &base,
                "a table name of lower-case letters, digits and underscores",
            );
        }
        if let Some(spec) = read_output(reader, table, output, &base, inputs) {
            parsed.push(spec);
        }
    }
    parsed
}

/// The entries of `map` in key order, whatever order the map keeps.
pub(crate) fn sorted(map: &Map<String, Value>) -> Vec<(&String, &Value)> {
    let mut entries: Vec<_> = map.iter().collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));
    entries
}

fn read_output(
    reader: &mut Reader,
    table: &str,
    value: &Value,
    base: &str,
    inputs: &Inputs,
) -> Option<OutputSpec> {
    let map = reader.object(value, base)?;
    reader.only(map, &["primary_key", "order_by", "operations"], base);
    let primary_key = read_primary_key(reader, map.get("primary_key"), base);
    let order_by = reader.string(
        map,
        "order_by",
        base,
        MAX_NAME_BYTES,
        is_column_name,
        "a column name",
    );
    let operations = match map.get("operations") {
        Some(value) => read_operations(reader, value, &format!("{base}/operations"), inputs),
        None => {
            reader.required(&format!("{base}/operations"));
            None
        }
    };
    let (operations, order) = operations?;
    Some(OutputSpec {
        table: table.to_owned(),
        primary_key: primary_key?,
        order_by,
        operations,
        order,
    })
}

fn read_primary_key(reader: &mut Reader, value: Option<&Value>, base: &str) -> Option<Vec<String>> {
    let at = format!("{base}/primary_key");
    let Some(value) = value else {
        reader.required(&at);
        return None;
    };
    let Some(items) = value
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= MAX_KEY_COLUMNS)
    else {
        reader.invalid(&at, "a list of 1 to 16 column names");
        return None;
    };
    let mut columns: Vec<String> = Vec::new();
    for (index, item) in items.iter().enumerate() {
        match item.as_str().filter(|c| is_column_name(c)) {
            Some(column) if !columns.iter().any(|c| c == column) => columns.push(column.to_owned()),
            _ => reader.invalid(
                &format!("{at}/{index}"),
                "a distinct column name of letters, digits and underscores",
            ),
        }
    }
    (columns.len() == items.len()).then_some(columns)
}
