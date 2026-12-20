//! The telemetry names of the code and the names of `docs/operations/observability.md` are the
//! same set.
//!
//! The test reads the source of every crate (the code that is not a test) and the page, both at
//! test time, and checks three kinds of name, each in both directions:
//!
//! - **events**: the `runnel_*` names written as the `"message"` or `"event"` of an event line, as
//!   an `*_EVENT` constant or through the credential log, and `enrich.limit_reached`;
//! - **metrics**: every instrument built from a meter, the ones built through a helper (listed in
//!   [`HELPER_METRICS`] with the helper) and the `{binary}.commands` and `{binary}.start_failures`
//!   pair of each binary that starts `ProcessTelemetry` (listed in [`COMMAND_FAMILY`]);
//! - **spans**: every span the code starts, through `Phase`, `FileSpan`, `Operation`, the command
//!   wrappers, the tables of the command wrappers and `span_builder`.
//!
//! A name the extraction cannot place fails with the list it belongs on. Nothing here runs the
//! code it describes. The MCP tool call is covered by the same extraction and by one test of its own.

use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

const PAGE: &str = "docs/operations/observability.md";
const THIS_TEST: &str = "runnel/core/tests/telemetry_docs.rs";

// ---------------------------------------------------------------------------------------------
// What the extraction cannot read by itself. Every entry has a reason, and a test fails when an
// entry no longer matches the code, so a list cannot go stale.
// ---------------------------------------------------------------------------------------------

/// Files whose `runnel_` strings are the names of events they read, not events they write.
const EVENT_CONSUMERS: &[(&str, &str)] = &[
    (
        "runnel/cli/src/commands/serve/relay.rs",
        "the list of the events of a child that the serve relay forwards: a child writes them",
    ),
    (
        "common/runtime/src/log.rs",
        "the one-line summary of a few events on the console: it matches names the producers write",
    ),
];

/// Events written only by a test hook, never by a build that ships. They are not operator events.
const TEST_HOOKS: &[(&str, &str)] = &[
    (
        "runnel_test_abort",
        "the WARNING line before a crash point stops the process (`RUNNEL_TEST_ABORT_AT`); the repair point exists only with the `crash-points` feature",
    ),
    (
        "runnel_test_hold",
        "the WARNING line of a process held at a named point (`RUNNEL_TEST_HOLD_AT`); documented as a test-only variable in deployment-contract.md",
    ),
];

/// Events that another page documents (name, page, reason). The test checks that the page names the
/// event. An event leaves this list when the observability page gets its row.
const DOCUMENTED_ELSEWHERE: &[(&str, &str, &str)] = &[
    (
        "runnel_credential_removed",
        "docs/reference/runnel-manifest.md",
        "described with the credential pool that writes it",
    ),
    (
        "runnel_credential_rested",
        "docs/reference/runnel-manifest.md",
        "described with the credential pool that writes it",
    ),
    (
        "runnel_gcs_loopback_endpoint_active",
        "docs/operations/deployment-contract.md",
        "described with the environment variable that enables the loopback endpoint",
    ),
    (
        "runnel_run_resources",
        "docs/operations/run-status-and-logs.md",
        "described with the resource summary of a run",
    ),
    (
        "runnel_serve_after_coalesced",
        "docs/operations/transform.md",
        "described with the `after` trigger of a serve project",
    ),
    (
        "runnel_serve_after_finished",
        "docs/operations/transform.md",
        "described with the `after` trigger of a serve project",
    ),
    (
        "runnel_serve_interval_skipped",
        "docs/operations/cloud-run-scheduling.md",
        "described with the interval loop of a service",
    ),
    (
        "runnel_serve_pubsub_run_failed",
        "docs/operations/cloud-run-scheduling.md",
        "described with the Pub/Sub push route of a service",
    ),
    (
        "runnel_serve_shutdown",
        "docs/operations/cloud-run-scheduling.md",
        "described with the shutdown of a service",
    ),
    (
        "runnel_serve_shutdown_incomplete",
        "docs/operations/cloud-run-scheduling.md",
        "described with the shutdown of a service",
    ),
    (
        "runnel_serve_summary",
        "docs/operations/cloud-run-scheduling.md",
        "described with the shutdown of a service",
    ),
    (
        "runnel_serve_transform_exited",
        "docs/operations/transform.md",
        "described with the Runnel Transform child of a serve project",
    ),
];

/// Events the page names that no code writes (name, reason). Empty: a name on the page that no
/// code emits is a mistake on the page, unless it is listed here with the release that retired it.
const DOCUMENTED_ONLY: &[(&str, &str)] = &[];

/// Event names whose literal the patterns of [`events_of`] do not see (name, file that holds the
/// literal). Add one when an event reaches the emitter through a helper no pattern knows.
const HELPER_EVENTS: &[(&str, &str)] = &[];

/// `runnel_` strings that are not events: a table, a column, a header, a slot, a key (name, what).
const NOT_EVENTS: &[(&str, &str)] = &[
    ("runnel_cdc", "the base of a Postgres replication slot name"),
    (
        "runnel_control_objects",
        "the control table of a SQL destination",
    ),
    (
        "runnel_existing",
        "the alias of the stored row in a repair statement",
    ),
    (
        "runnel_manifest_id",
        "a metadata key of a compiled manifest",
    ),
    ("runnel_operation", "a Databricks query tag key"),
    (
        "runnel_position",
        "a request option of the streaming source",
    ),
    (
        "runnel_property_probe",
        "a value the preflight probes properties with",
    ),
    ("runnel_quality", "the metadata key of the quality defaults"),
    ("runnel_record", "the name of the Avro record"),
    ("runnel_run_id", "a Kafka message header"),
    ("runnel_stage", "the alias of the DuckDB staging table"),
    ("runnel_stage_ordinal", "a column of a repair staging table"),
    ("runnel_stage_rank", "a column of a repair staging table"),
    ("runnel_staging_manifest", "a reserved DuckDB table"),
    ("runnel_staging_rows", "a reserved DuckDB table"),
    (
        "runnel_stream",
        "a Kafka message header and a Pub/Sub attribute",
    ),
    (
        "runnel_table_owners",
        "the owners table of the SQL Server destination",
    ),
    ("runnel_type", "a keyword of the compiled JSON schema"),
    ("runnel_version", "a key of the pipeline lock file"),
    (
        "runnel_winner",
        "the alias of the winning row in a repair statement",
    ),
];

/// An `"event"` key whose value is not a string literal (file, what it is).
const EVENT_KEYS_WITHOUT_LITERAL: &[(&str, &str)] = &[(
    "enrich/cli/src/taxonomy/drift.rs",
    "a field of the JSON result of `taxonomy drift` (the fate of the proposed event), not a log event",
)];

/// Instruments built through a helper (name, file, helper): the helper takes the name as its first
/// argument and builds the instrument from a name it does not show to the extraction.
const HELPER_METRICS: &[(&str, &str, &str)] = &[
    (
        "runnel.streaming.batches",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.streaming.reconnects",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.repair.windows",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.repair.rows",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.quality.checks",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.schema.drift",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.cdc.records",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.partition_states.evicted",
        "runnel/core/src/telemetry/features.rs",
        "counter",
    ),
    (
        "runnel.streaming.batch.window.duration",
        "runnel/core/src/telemetry/features.rs",
        "seconds",
    ),
    (
        "runnel.streaming.batch.commit.lag",
        "runnel/core/src/telemetry/features.rs",
        "seconds",
    ),
    (
        "runnel.cdc.lag",
        "runnel/core/src/telemetry/features.rs",
        "seconds",
    ),
    (
        "runnel.memory.estimate.peak",
        "runnel/cli/src/commands/telemetry.rs",
        "bytes",
    ),
    (
        "runnel.process.rss.peak",
        "runnel/cli/src/commands/telemetry.rs",
        "bytes",
    ),
    (
        "runnel.destination.buffer.peak",
        "runnel/cli/src/commands/telemetry.rs",
        "bytes",
    ),
    (
        "runnel.migrate.parts_rewritten",
        "runnel/ops/src/commands/migrate.rs",
        "count",
    ),
    (
        "runnel.migrate.tables_renamed",
        "runnel/ops/src/commands/migrate.rs",
        "count",
    ),
    (
        "runnel.migrate.failures",
        "runnel/ops/src/commands/migrate.rs",
        "count",
    ),
];

/// Instrument builders whose name is not a literal (file, first word of the argument, why it is
/// read from another list).
const METRIC_BUILDERS: &[(&str, &str, &str)] = &[
    (
        "common/runtime/src/telemetry/command.rs",
        "format!",
        "`{service}.commands` and `{service}.start_failures` of `Providers::new`: COMMAND_FAMILY",
    ),
    (
        "runnel/core/src/telemetry/features.rs",
        "name",
        "the `counter` and `seconds` closures of `FeatureMetrics::new`: HELPER_METRICS",
    ),
    (
        "runnel/cli/src/commands/telemetry.rs",
        "name",
        "the `bytes` closure of `Telemetry::new`: HELPER_METRICS",
    ),
    (
        "runnel/ops/src/commands/migrate.rs",
        "name",
        "the `count` function: HELPER_METRICS",
    ),
];

/// The binaries that start `ProcessTelemetry` (service name, crate directory). `Providers::new`
/// (common/runtime/src/telemetry/command.rs) builds `{service}.commands` and
/// `{service}.start_failures` for each, as `format!("{service}.commands")`.
const COMMAND_FAMILY: &[(&str, &str)] = &[
    ("runnel", "runnel/cli"),
    ("runnel-transform", "transform/cli"),
    ("runnel-enrich", "enrich/cli"),
    ("runnel-ops", "runnel/ops"),
    ("runnel-mcp", "runnel/mcp"),
];

/// Spans whose name the extraction cannot read at the place that starts them (name, file, how).
const HELPER_SPANS: &[(&str, &str, &str)] = &[
    (
        "runnel.file.upload",
        "runnel/core/src/file_download/observation.rs",
        "the `span` argument of `observed`, started there by `FileSpan::start`",
    ),
    (
        "runnel.file.seal",
        "runnel/core/src/file_download/observation.rs",
        "the `span` argument of `observed`, started there by `FileSpan::start`",
    ),
    (
        "runnel.load",
        "runnel/cli/src/commands/telemetry.rs",
        "the array of (name, start, end) that the run's summary ends with `span_builder(name)`",
    ),
    (
        "runnel.execute",
        "runnel/cli/src/commands/telemetry.rs",
        "the array of (name, start, end) that the run's summary ends with `span_builder(name)`",
    ),
];

/// Span starts whose name is not a literal (file, callee, why the names are read elsewhere).
const SPAN_STARTS_WITHOUT_LITERAL: &[(&str, &str, &str)] = &[
    (
        "runnel/core/src/telemetry.rs",
        "span_builder",
        "`Phase::start_with_kind(name, kind)`: its callers are read",
    ),
    (
        "runnel/core/src/file_download/span.rs",
        "Phase::start",
        "`FileSpan::start(name)`: its callers and HELPER_SPANS are read",
    ),
    (
        "runnel/cli/src/commands/telemetry.rs",
        "span_builder",
        "the (name, start, end) array of the run's summary: HELPER_SPANS",
    ),
    (
        "common/runtime/src/telemetry/command.rs",
        "Operation::start",
        "`command` and `observed_command` start the span of the name they were given",
    ),
    (
        "common/runtime/src/telemetry/command.rs",
        "start_with_context",
        "`Operation::start` starts the span of the name it was given",
    ),
    (
        "runnel/cli/src/main.rs",
        "telemetry::observed_command",
        "the operation of the COMMAND_TELEMETRY table, read through `observed(..)` and `operation:`",
    ),
    (
        "transform/cli/src/main.rs",
        "telemetry::observed_command",
        "the operation of the COMMAND_TELEMETRY table, read through `observed(..)` and `operation:`",
    ),
    (
        "enrich/cli/src/main.rs",
        "telemetry::observed_command",
        "the operation of the COMMAND_TELEMETRY table, read through `observed(..)` and `operation:`",
    ),
    (
        "runnel/ops/src/main.rs",
        "telemetry::observed_command",
        "the operation of the COMMAND_TELEMETRY table, read through `observed(..)` and `operation:`",
    ),
];

// ---------------------------------------------------------------------------------------------
// The source of the workspace.
// ---------------------------------------------------------------------------------------------

struct Source {
    path: String,
    text: String,
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn child_directories(dir: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    found.sort();
    found
}

/// The crate directories of the workspace that ship code (the development tools and benchmarks do
/// not).
fn crate_directories(root: &Path) -> Vec<PathBuf> {
    let mut areas: Vec<PathBuf> = [
        "runnel",
        "transform",
        "enrich",
        "common",
        "sources",
        "destinations",
        "adapters",
    ]
    .iter()
    .map(|area| root.join(area))
    .collect();
    areas.extend(child_directories(&root.join("providers")));
    areas
        .iter()
        .flat_map(|area| child_directories(area))
        .collect()
}

fn collect_rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
    {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            if name != "tests" && name != "fixtures" {
                collect_rust_files(&path, out);
            }
        } else if name.ends_with(".rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
            out.push(path);
        }
    }
}

/// `text` with every item under `#[cfg(test)]` (or `cfg(all(test, ..))`) blanked, line for line, so
/// the line numbers of what is left do not move. An item ends at the `}` or `};` that is indented
/// like its attribute, or at its own `;` for `mod tests;` and `use`.
fn without_test_code(text: &str) -> String {
    let attribute = Regex::new(r"^\s*#\[cfg\((?:test|all\(test,.*)\)\]\s*$").expect("cfg pattern");
    let lines: Vec<&str> = text.lines().collect();
    let mut kept: Vec<&str> = Vec::with_capacity(lines.len());
    let mut at = 0;
    while at < lines.len() {
        let line = lines[at];
        if !attribute.is_match(line) {
            kept.push(line);
            at += 1;
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        let mut item = at + 1;
        while item < lines.len() && lines[item].trim_start().starts_with("#[") {
            item += 1;
        }
        let end = if lines
            .get(item)
            .is_some_and(|first| first.trim_end().ends_with(';'))
        {
            item
        } else {
            let pad = " ".repeat(indent);
            let closing = [format!("{pad}}}"), format!("{pad}}};")];
            (item..lines.len())
                .find(|&n| closing.iter().any(|close| lines[n] == close.as_str()))
                .unwrap_or(lines.len() - 1)
        };
        kept.extend(std::iter::repeat_n("", end + 1 - at));
        at = end + 1;
    }
    kept.join("\n")
}

fn read_sources() -> Vec<Source> {
    let root = root();
    let mut files = Vec::new();
    for directory in crate_directories(&root) {
        collect_rust_files(&directory.join("src"), &mut files);
    }
    files.sort();
    assert!(
        !files.is_empty(),
        "no source files under {}",
        root.display()
    );
    files
        .into_iter()
        .map(|path| {
            let text = fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            let relative = path
                .strip_prefix(&root)
                .unwrap_or(&path)
                .display()
                .to_string()
                .replace('\\', "/");
            Source {
                path: relative,
                text: without_test_code(&text),
            }
        })
        .collect()
}

static SOURCES: LazyLock<Vec<Source>> = LazyLock::new(read_sources);
static EMITTED: LazyLock<Emitted> = LazyLock::new(|| emitted_from(&SOURCES));

fn page_text() -> String {
    let path = root().join(PAGE);
    fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn source_text<'a>(sources: &'a [Source], path: &str) -> Option<&'a str> {
    sources
        .iter()
        .find(|source| source.path == path)
        .map(|source| source.text.as_str())
}

fn line_of(text: &str, offset: usize) -> usize {
    text[..offset].bytes().filter(|byte| *byte == b'\n').count() + 1
}

fn site(source: &Source, offset: usize) -> String {
    format!("{}:{}", source.path, line_of(&source.text, offset))
}

/// The executable a constant of `runnel_core::product::binary` names, written as a path.
fn product_binary(path: &str) -> Option<String> {
    use runnel_core::product::binary;
    let constant = path.strip_prefix("runnel_core::product::binary::")?;
    [
        ("CLI", binary::CLI),
        ("OPS", binary::OPS),
        ("MCP", binary::MCP),
        ("TRANSFORM", binary::TRANSFORM),
        ("ENRICH", binary::ENRICH),
    ]
    .iter()
    .find(|(name, _)| *name == constant)
    .map(|(_, value)| (*value).to_owned())
}

/// The binary a crate directory builds: the name of its first `[[bin]]`.
fn binary_of(path: &str) -> Option<String> {
    let directory = path.split("/src/").next()?;
    let manifest = fs::read_to_string(root().join(directory).join("Cargo.toml")).ok()?;
    let mut in_binary = false;
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            in_binary = line == "[[bin]]";
        } else if in_binary && let Some(rest) = line.strip_prefix("name") {
            let value = rest.trim_start().strip_prefix('=')?;
            return Some(value.trim().trim_matches('"').to_owned());
        }
    }
    None
}

// ---------------------------------------------------------------------------------------------
// What the code emits.
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Emitted {
    /// Event, instrument and span names, each with the first place that emits it.
    events: BTreeMap<String, String>,
    metrics: BTreeMap<String, String>,
    spans: BTreeMap<String, String>,
    /// What the extraction found and could not place, each with what to add where.
    unclassified: Vec<String>,
}

fn emitted_from(sources: &[Source]) -> Emitted {
    let mut found = Emitted::default();
    events_of(sources, &mut found);
    metrics_of(sources, &mut found);
    spans_of(sources, &mut found);
    found
}

fn events_of(sources: &[Source], found: &mut Emitted) {
    let shapes: Vec<Regex> = [
        // `"message": "runnel_x"` and `"event": "x"`, also inside a string with escaped quotes.
        r##"\\?"(?P<key>message|event)\\?"\s*:\s*\\?"(?P<name>[A-Za-z0-9_.\-]+)\\?""##,
        // `const RETRY_EVENT: &str = "runnel_x"`.
        r##"const\s+[A-Z0-9_]*(?:EVENT|MESSAGE)[A-Z0-9_]*\s*:\s*&(?:'static\s+)?str\s*=\s*"(?P<name>runnel_[a-z0-9_]+)""##,
        // The credential log: `self.say("runnel_x", ..)`.
        r##"\.say\(\s*"(?P<name>runnel_[a-z0-9_]+)""##,
        // A severity and a name that a builder takes together.
        r##""(?:ERROR|WARNING|INFO|DEBUG|NOTICE)"\s*,\s*"(?P<name>runnel_[a-z0-9_]+)""##,
        // `event["message"] = Value::String("runnel_x".into())`.
        r##"\["message"\]\s*=\s*(?:Value::String\()?\s*"(?P<name>runnel_[a-z0-9_]+)""##,
    ]
    .iter()
    .map(|pattern| Regex::new(pattern).expect("event pattern"))
    .collect();
    let any_literal =
        Regex::new(r##"\\?"(?P<name>runnel_[a-z0-9_]+)\\?""##).expect("literal pattern");
    let computed_key = Regex::new(r##""event"\s*:\s*[^"\s\\]"##).expect("event key pattern");
    let mut elsewhere: BTreeMap<String, String> = BTreeMap::new();
    for source in sources {
        if EVENT_CONSUMERS.iter().any(|(path, _)| *path == source.path) {
            continue;
        }
        let mut explained = BTreeSet::new();
        for shape in &shapes {
            for captures in shape.captures_iter(&source.text) {
                let Some(name) = captures.name("name") else {
                    continue;
                };
                let is_message = captures
                    .name("key")
                    .is_some_and(|key| key.as_str() == "message");
                if is_message && !name.as_str().starts_with("runnel_") {
                    continue;
                }
                explained.insert(name.start());
                found
                    .events
                    .entry(name.as_str().to_owned())
                    .or_insert_with(|| site(source, name.start()));
            }
        }
        for captures in any_literal.captures_iter(&source.text) {
            if let Some(name) = captures.name("name")
                && !explained.contains(&name.start())
            {
                elsewhere
                    .entry(name.as_str().to_owned())
                    .or_insert_with(|| site(source, name.start()));
            }
        }
        if !EVENT_KEYS_WITHOUT_LITERAL
            .iter()
            .any(|(path, _)| *path == source.path)
        {
            for key in computed_key.find_iter(&source.text) {
                found.unclassified.push(format!(
                    "{}: an `\"event\"` key whose value is not a string literal. The test cannot read its name: write the name as a literal, or add the file to EVENT_KEYS_WITHOUT_LITERAL in {THIS_TEST} with what the value is",
                    site(source, key.start())
                ));
            }
        }
    }
    for &(name, file) in HELPER_EVENTS {
        found
            .events
            .entry(name.to_owned())
            .or_insert_with(|| file.to_owned());
    }
    for (name, place) in elsewhere {
        let known = found.events.contains_key(&name)
            || NOT_EVENTS.iter().any(|(not_event, _)| *not_event == name);
        if !known {
            found.unclassified.push(format!(
                "`{name}` ({place}) is a `runnel_` string that is no event the test recognises. If it is an event name, write it as the \"message\" or \"event\" of the line or as an `*_EVENT` constant, or add (name, file) to HELPER_EVENTS in {THIS_TEST}; if it is not an event (a table, a column, a header, a key), add (name, what it is) to NOT_EVENTS there"
            ));
        }
    }
}

/// The method that builds an instrument from a meter, up to its opening parenthesis.
const INSTRUMENT: &str = r"\.(?:u64|f64|i64)_(?:counter|histogram|gauge|up_down_counter|observable_counter|observable_gauge|observable_up_down_counter)\(";

fn metrics_of(sources: &[Source], found: &mut Emitted) {
    let literal =
        Regex::new(&format!(r##"{INSTRUMENT}\s*"(?P<name>[^"]+)""##)).expect("instrument pattern");
    let computed = Regex::new(&format!(r##"{INSTRUMENT}\s*(?P<arg>[^"\s)][^)]*)\)"##))
        .expect("computed instrument pattern");
    let service = Regex::new(
        r##"ProcessTelemetry::from_environment\(\s*(?P<arg>"[^"]*"|env!\("CARGO_BIN_NAME"\)|[^,)\s]+)"##,
    )
    .expect("service pattern");
    let mut services: BTreeMap<String, String> = BTreeMap::new();
    for source in sources {
        for captures in literal.captures_iter(&source.text) {
            if let Some(name) = captures.name("name") {
                found
                    .metrics
                    .entry(name.as_str().to_owned())
                    .or_insert_with(|| site(source, name.start()));
            }
        }
        for captures in computed.captures_iter(&source.text) {
            let (Some(whole), Some(arg)) = (captures.get(0), captures.name("arg")) else {
                continue;
            };
            let head: String = arg
                .as_str()
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == '!')
                .collect();
            if !METRIC_BUILDERS
                .iter()
                .any(|(path, word, _)| *path == source.path && *word == head)
            {
                found.unclassified.push(format!(
                    "{}: an instrument is built from `{}`, a name the test cannot read. Use a string literal, or add (file, `{head}`, why) to METRIC_BUILDERS in {THIS_TEST} and list the names it builds in HELPER_METRICS",
                    site(source, whole.start()),
                    arg.as_str().trim()
                ));
            }
        }
        for captures in service.captures_iter(&source.text) {
            let (Some(whole), Some(arg)) = (captures.get(0), captures.name("arg")) else {
                continue;
            };
            let arg = arg.as_str();
            let name = if let Some(text) = arg.strip_prefix('"').and_then(|a| a.strip_suffix('"')) {
                Some(text.to_owned())
            } else if arg.starts_with("env!") {
                binary_of(&source.path)
            } else {
                product_binary(arg)
            };
            match name {
                Some(name) => {
                    services
                        .entry(name)
                        .or_insert_with(|| site(source, whole.start()));
                }
                None => found.unclassified.push(format!(
                    "{}: `ProcessTelemetry::from_environment({arg}, ..)` names a service the test cannot read. Pass a literal, `env!(\"CARGO_BIN_NAME\")` or a constant of `runnel_core::product::binary`",
                    site(source, whole.start())
                )),
            }
        }
    }
    for (name, place) in &services {
        for counter in ["commands", "start_failures"] {
            found
                .metrics
                .entry(format!("{name}.{counter}"))
                .or_insert_with(|| format!("{place} (`Providers::new`)"));
        }
        if !COMMAND_FAMILY
            .iter()
            .any(|(listed, _)| *listed == name.as_str())
        {
            found.unclassified.push(format!(
                "{place}: the binary `{name}` starts `ProcessTelemetry`, so the code builds `{name}.commands` and `{name}.start_failures`. Add (`{name}`, its crate directory) to COMMAND_FAMILY in {THIS_TEST} and a row for each name to the metrics table of {PAGE}"
            ));
        }
    }
    if !services.is_empty() {
        for &(name, _) in COMMAND_FAMILY {
            if !services.contains_key(name) {
                found.unclassified.push(format!(
                    "COMMAND_FAMILY lists `{name}` but no `ProcessTelemetry::from_environment` starts that service. Remove it from {THIS_TEST}, and its two rows from {PAGE}"
                ));
            }
        }
    }
    for &(name, file, helper) in HELPER_METRICS {
        found
            .metrics
            .entry(name.to_owned())
            .or_insert_with(|| format!("{file} (`{helper}`)"));
    }
    let helpers: BTreeSet<(&str, &str)> = HELPER_METRICS
        .iter()
        .map(|&(_, file, helper)| (file, helper))
        .collect();
    for (file, helper) in helpers {
        let Some(source) = sources.iter().find(|source| source.path == file) else {
            continue;
        };
        let call = Regex::new(&format!(r##"\b{helper}\(\s*"(?P<name>[^"]+)""##))
            .expect("helper call pattern");
        for captures in call.captures_iter(&source.text) {
            let Some(name) = captures.name("name") else {
                continue;
            };
            if !HELPER_METRICS.iter().any(|(listed, path, word)| {
                *listed == name.as_str() && *path == file && *word == helper
            }) {
                found.unclassified.push(format!(
                    "{}: `{helper}(\"{}\")` builds an instrument the test has no entry for. Add (`{}`, `{file}`, `{helper}`) to HELPER_METRICS in {THIS_TEST} and a row to the metrics table of {PAGE}",
                    site(source, name.start()),
                    name.as_str(),
                    name.as_str()
                ));
            }
        }
    }
}

fn spans_of(sources: &[Source], found: &mut Emitted) {
    let start = Regex::new(
        r##"(?P<callee>Phase::start_with_kind|Phase::start|FileSpan::start|Operation::start|telemetry::observed_command|telemetry::command|span_builder|start_with_context)\(\s*(?P<arg>"[^"]*"|[^\s")][^,)]*)"##,
    )
    .expect("span pattern");
    let literal_forms: Vec<Regex> = [
        // The operation of an observed command in a COMMAND_TELEMETRY table.
        r##"\bobserved\(\s*"(?P<name>[^"]+)""##,
        r##"Observed\s*\{\s*operation:\s*"(?P<name>[^"]+)""##,
    ]
    .iter()
    .map(|pattern| Regex::new(pattern).expect("span table pattern"))
    .collect();
    let unsupported = Regex::new(r"\bstart_span\(").expect("start_span pattern");
    let instants = Regex::new(
        r##"\(\s*"(?P<name>runnel\.[a-z_.]+)"\s*,\s*summary\.\w+\s*,\s*summary\.\w+\s*\)"##,
    )
    .expect("interval pattern");
    let optional_name =
        Regex::new(r##"Some\(\s*"(?P<name>runnel\.file\.[a-z_]+)"\s*\)"##).expect("file span");
    for source in sources {
        for captures in start.captures_iter(&source.text) {
            let (Some(whole), Some(callee), Some(arg)) = (
                captures.get(0),
                captures.name("callee"),
                captures.name("arg"),
            ) else {
                continue;
            };
            if let Some(name) = arg
                .as_str()
                .strip_prefix('"')
                .and_then(|a| a.strip_suffix('"'))
            {
                found
                    .spans
                    .entry(name.to_owned())
                    .or_insert_with(|| site(source, arg.start()));
            } else if !SPAN_STARTS_WITHOUT_LITERAL
                .iter()
                .any(|(path, word, _)| *path == source.path && *word == callee.as_str())
            {
                found.unclassified.push(format!(
                    "{}: `{}({})` starts a span with a name the test cannot read. Use a string literal, or add (file, `{}`, why) to SPAN_STARTS_WITHOUT_LITERAL in {THIS_TEST} and list the names in HELPER_SPANS",
                    site(source, whole.start()),
                    callee.as_str(),
                    arg.as_str().trim(),
                    callee.as_str()
                ));
            }
        }
        for form in &literal_forms {
            for captures in form.captures_iter(&source.text) {
                if let Some(name) = captures.name("name") {
                    found
                        .spans
                        .entry(name.as_str().to_owned())
                        .or_insert_with(|| site(source, name.start()));
                }
            }
        }
        for unsupported_call in unsupported.find_iter(&source.text) {
            found.unclassified.push(format!(
                "{}: a span is started with `start_span`, which the test does not read. Start it with `Phase`, `Operation` or `span_builder`, or teach `spans_of` in {THIS_TEST} the new constructor",
                site(source, unsupported_call.start())
            ));
        }
        let listed_in = |name: &str| {
            HELPER_SPANS
                .iter()
                .any(|(listed, file, _)| *listed == name && *file == source.path)
        };
        for form in [&instants, &optional_name] {
            for captures in form.captures_iter(&source.text) {
                let Some(name) = captures.name("name") else {
                    continue;
                };
                if !listed_in(name.as_str()) {
                    found.unclassified.push(format!(
                        "{}: the span `{}` is named where the test cannot read it as a span start. Add (`{}`, `{}`, how) to HELPER_SPANS in {THIS_TEST} and a row to the span table of {PAGE}",
                        site(source, name.start()),
                        name.as_str(),
                        name.as_str(),
                        source.path
                    ));
                }
            }
        }
    }
    for &(name, file, how) in HELPER_SPANS {
        found
            .spans
            .entry(name.to_owned())
            .or_insert_with(|| format!("{file} ({how})"));
    }
}

// ---------------------------------------------------------------------------------------------
// What the page documents.
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Documented {
    events: BTreeSet<String>,
    metrics: BTreeSet<String>,
    spans: BTreeSet<String>,
}

struct Table {
    header: Vec<String>,
    rows: Vec<Vec<String>>,
}

fn cells(line: &str) -> Vec<String> {
    line.trim()
        .trim_matches('|')
        .split('|')
        .map(|cell| cell.trim().to_owned())
        .collect()
}

/// The lines of `page` outside code fences.
fn prose_lines(page: &str) -> Vec<&str> {
    let mut inside = false;
    let mut kept = Vec::new();
    for line in page.lines() {
        if line.trim_start().starts_with("```") {
            inside = !inside;
        } else if !inside {
            kept.push(line);
        }
    }
    kept
}

fn tables(page: &str) -> Vec<Table> {
    let separator = Regex::new(r"^\|[\s:\-|]+\|\s*$").expect("separator pattern");
    let lines = prose_lines(page);
    let mut found = Vec::new();
    let mut at = 0;
    while at < lines.len() {
        if !(lines[at].starts_with('|')
            && lines
                .get(at + 1)
                .is_some_and(|next| separator.is_match(next)))
        {
            at += 1;
            continue;
        }
        let header = cells(lines[at]);
        let mut rows = Vec::new();
        at += 2;
        while at < lines.len() && lines[at].starts_with('|') {
            rows.push(cells(lines[at]));
            at += 1;
        }
        found.push(Table { header, rows });
    }
    found
}

fn inline_tokens(text: &str) -> Vec<String> {
    let code = Regex::new(r"`([^`]+)`").expect("inline code pattern");
    code.captures_iter(text)
        .map(|captures| captures[1].to_owned())
        .collect()
}

fn documented(page: &str) -> Documented {
    let event = Regex::new(r"^runnel_[a-z0-9_]+$").expect("event token");
    let table_event = Regex::new(r"^[a-z][a-z0-9_.]*$").expect("table event token");
    let dotted = Regex::new(r"^[a-z][a-z0-9_-]*(?:\.[a-z0-9_]+)+$").expect("dotted token");
    let mut found = Documented::default();
    for line in prose_lines(page) {
        found.events.extend(
            inline_tokens(line)
                .into_iter()
                .filter(|token| event.is_match(token)),
        );
    }
    for table in tables(page) {
        let column = |wanted: &dyn Fn(&str) -> bool| -> Vec<usize> {
            table
                .header
                .iter()
                .enumerate()
                .filter(|(_, cell)| wanted(cell))
                .map(|(index, _)| index)
                .collect()
        };
        let tokens_of = |index: usize, pattern: &Regex| -> Vec<String> {
            table
                .rows
                .iter()
                .filter_map(|row| row.get(index))
                .flat_map(|cell| inline_tokens(cell))
                .filter(|token| pattern.is_match(token))
                .collect()
        };
        let has = |name: &str| table.header.iter().any(|cell| cell == name);
        if table.header.first().is_some_and(|cell| cell == "Event") {
            found.events.extend(tokens_of(0, &table_event));
        }
        if has("Type") && has("Unit") {
            for index in column(&|cell| cell == "Name") {
                found.metrics.extend(tokens_of(index, &dotted));
            }
        } else {
            let span_columns = column(&|cell| {
                cell.starts_with("Span")
                    || cell.starts_with("Observed span")
                    || cell.starts_with("Own span")
                    || (cell == "Name" && has("Parent"))
            });
            for index in span_columns {
                found.spans.extend(tokens_of(index, &dotted));
            }
        }
    }
    found
}

// ---------------------------------------------------------------------------------------------
// The comparison.
// ---------------------------------------------------------------------------------------------

fn undocumented(
    kind: &str,
    emitted: &BTreeMap<String, String>,
    page: &BTreeSet<String>,
    exempt: &dyn Fn(&str) -> bool,
    how: &str,
) -> Vec<String> {
    emitted
        .iter()
        .filter(|(name, _)| !page.contains(*name) && !exempt(name.as_str()))
        .map(|(name, place)| format!("the {kind} `{name}` ({place}) is not on {PAGE}: {how}"))
        .collect()
}

fn not_emitted(
    kind: &str,
    emitted: &BTreeMap<String, String>,
    page: &BTreeSet<String>,
    exempt: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    page.iter()
        .filter(|name| !emitted.contains_key(*name) && !exempt(name.as_str()))
        .map(|name| {
            format!(
                "the {kind} `{name}` is on {PAGE} but no code emits it. Remove it from the page, or fix its spelling to the name the code uses"
            )
        })
        .collect()
}

fn event_problems(emitted: &Emitted, page: &Documented) -> Vec<String> {
    let elsewhere = |name: &str| {
        TEST_HOOKS.iter().any(|(hook, _)| *hook == name)
            || DOCUMENTED_ELSEWHERE
                .iter()
                .any(|(listed, _, _)| *listed == name)
    };
    let mut problems = undocumented(
        "event",
        &emitted.events,
        &page.events,
        &elsewhere,
        &format!(
            "add a row to the Event table of its section (the name in the first column), or, when another page documents it, add (name, page, reason) to DOCUMENTED_ELSEWHERE in {THIS_TEST}"
        ),
    );
    problems.extend(not_emitted(
        "event",
        &emitted.events,
        &page.events,
        &|name| DOCUMENTED_ONLY.iter().any(|(listed, _)| *listed == name),
    ));
    problems
}

fn metric_problems(emitted: &Emitted, page: &Documented) -> Vec<String> {
    let mut problems = undocumented(
        "metric",
        &emitted.metrics,
        &page.metrics,
        &|_| false,
        "add a row to the metrics table (a table with `Name`, `Type` and `Unit` columns)",
    );
    problems.extend(not_emitted(
        "metric",
        &emitted.metrics,
        &page.metrics,
        &|_| false,
    ));
    problems
}

fn span_problems(emitted: &Emitted, page: &Documented) -> Vec<String> {
    let mut problems = undocumented(
        "span",
        &emitted.spans,
        &page.spans,
        &|_| false,
        "add a row to a span table (the name in the `Name` column of the table with a `Parent` column, or in a `Span` column)",
    );
    problems.extend(not_emitted("span", &emitted.spans, &page.spans, &|_| false));
    problems
}

fn assert_clean(problems: &[String]) {
    assert!(
        problems.is_empty(),
        "{} problem(s):\n- {}",
        problems.len(),
        problems.join("\n- ")
    );
}

// ---------------------------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------------------------

#[test]
fn the_extraction_finds_names_of_every_kind() {
    let emitted = &*EMITTED;
    // Floors, not exact counts: a rename must not hide behind a count, and an extraction that
    // silently finds almost nothing must fail here.
    assert!(
        emitted.events.len() >= 70,
        "events: {}",
        emitted.events.len()
    );
    assert!(
        emitted.metrics.len() >= 80,
        "metrics: {}",
        emitted.metrics.len()
    );
    assert!(emitted.spans.len() >= 70, "spans: {}", emitted.spans.len());
    let page = documented(&page_text());
    assert!(
        page.events.len() >= 60,
        "events on the page: {}",
        page.events.len()
    );
    assert!(
        page.metrics.len() >= 80,
        "metrics on the page: {}",
        page.metrics.len()
    );
    assert!(
        page.spans.len() >= 70,
        "spans on the page: {}",
        page.spans.len()
    );
}

#[test]
fn every_name_in_the_code_is_one_the_test_can_place() {
    assert_clean(&EMITTED.unclassified);
}

#[test]
fn every_event_in_the_code_is_on_the_page_and_every_event_on_the_page_is_in_the_code() {
    assert_clean(&event_problems(&EMITTED, &documented(&page_text())));
}

#[test]
fn every_metric_in_the_code_is_on_the_page_and_every_metric_on_the_page_is_in_the_code() {
    assert_clean(&metric_problems(&EMITTED, &documented(&page_text())));
}

#[test]
fn every_span_in_the_code_is_on_the_page_and_every_span_on_the_page_is_in_the_code() {
    assert_clean(&span_problems(&EMITTED, &documented(&page_text())));
}

#[test]
fn a_name_removed_from_the_page_fails() {
    let page = page_text();
    let event = documented(&page.replace("`runnel_run_terminal`", "`removed`"));
    let problems = event_problems(&EMITTED, &event);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`runnel_run_terminal`") && p.contains("is not on")),
        "{problems:?}"
    );
    let metric = documented(&page.replace("`runnel.runs`", "`removed`"));
    let problems = metric_problems(&EMITTED, &metric);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`runnel.runs`") && p.contains("is not on")),
        "{problems:?}"
    );
    let span = documented(&page.replace("`runnel.sink.finish`", "`removed`"));
    let problems = span_problems(&EMITTED, &span);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`runnel.sink.finish`") && p.contains("is not on")),
        "{problems:?}"
    );
    // The command counters of a binary are named by a family, not a literal, and are checked too.
    let family = documented(&page.replace("`runnel-enrich.commands`", "`removed`"));
    let problems = metric_problems(&EMITTED, &family);
    assert!(
        problems
            .iter()
            .any(|p| p.contains("`runnel-enrich.commands`")),
        "{problems:?}"
    );
}

#[test]
fn a_name_added_to_the_code_without_the_page_fails() {
    let page = documented(&page_text());
    let added = emitted_from(&[Source {
        path: "added/src/lib.rs".to_owned(),
        text: r#"
            log::emit(&json!({"severity": "INFO", "message": "runnel_added_event"}));
            let counter = meter.u64_counter("runnel.added.counter").build();
            let span = Phase::start("runnel.added.span");
        "#
        .to_owned(),
    }]);
    assert!(
        event_problems(&added, &page)
            .iter()
            .any(|p| p.contains("`runnel_added_event`") && p.contains("DOCUMENTED_ELSEWHERE"))
    );
    assert!(
        metric_problems(&added, &page)
            .iter()
            .any(|p| p.contains("`runnel.added.counter`"))
    );
    assert!(
        span_problems(&added, &page)
            .iter()
            .any(|p| p.contains("`runnel.added.span`"))
    );
}

#[test]
fn a_name_on_the_page_that_no_code_emits_fails() {
    let mut page = documented(&page_text());
    page.events.insert("runnel_never_emitted".to_owned());
    page.metrics.insert("runnel.never.emitted".to_owned());
    page.spans.insert("runnel.never_emitted".to_owned());
    assert!(
        event_problems(&EMITTED, &page)
            .iter()
            .any(|p| p.contains("`runnel_never_emitted`") && p.contains("no code emits it"))
    );
    assert!(
        metric_problems(&EMITTED, &page)
            .iter()
            .any(|p| p.contains("`runnel.never.emitted`"))
    );
    assert!(
        span_problems(&EMITTED, &page)
            .iter()
            .any(|p| p.contains("`runnel.never_emitted`"))
    );
}

#[test]
fn a_name_the_extraction_cannot_classify_fails_with_what_to_add() {
    let found = emitted_from(&[Source {
        path: "added/src/lib.rs".to_owned(),
        text: r#"
            const UNKNOWN: &str = "runnel_unplaced_name";
            let counter = meter.u64_counter(name_from_somewhere).build();
            let span = Phase::start(span_name);
            let event = json!({"event": event_name});
        "#
        .to_owned(),
    }]);
    let text = found.unclassified.join("\n");
    assert!(
        text.contains("runnel_unplaced_name") && text.contains("NOT_EVENTS"),
        "{text}"
    );
    assert!(
        text.contains("METRIC_BUILDERS") && text.contains("HELPER_METRICS"),
        "{text}"
    );
    assert!(
        text.contains("SPAN_STARTS_WITHOUT_LITERAL") && text.contains("HELPER_SPANS"),
        "{text}"
    );
    assert!(text.contains("EVENT_KEYS_WITHOUT_LITERAL"), "{text}");
}

#[test]
fn test_code_is_not_scanned() {
    let kept = without_test_code(
        r#"fn real() { emit("runnel_real"); }

#[cfg(test)]
mod tests {
    fn fake() {
        emit("runnel_fake");
    }
}

#[cfg(all(test, feature = "x"))]
#[path = "../tests/unit/x.rs"]
mod x_tests;

fn after() { emit("runnel_after"); }
"#,
    );
    assert!(kept.contains("runnel_real") && kept.contains("runnel_after"));
    assert!(!kept.contains("runnel_fake"));
    assert_eq!(kept.lines().count(), 14, "the line numbers must not move");
}

#[test]
fn the_lists_of_this_test_match_the_code() {
    let mut stale = Vec::new();
    let sources: &[Source] = &SOURCES;
    let text_of = |path: &str| source_text(sources, path);
    let emitted = &*EMITTED;

    for &(path, reason) in EVENT_CONSUMERS {
        if text_of(path).is_none() {
            stale.push(format!(
                "EVENT_CONSUMERS: `{path}` is no source file ({reason})"
            ));
        }
    }
    for &(name, _) in TEST_HOOKS {
        if !emitted.events.contains_key(name) {
            stale.push(format!("TEST_HOOKS: no code writes `{name}` any more"));
        }
    }
    let on_page = documented(&page_text());
    for &(name, page, _) in DOCUMENTED_ELSEWHERE {
        let body = fs::read_to_string(root().join(page)).unwrap_or_default();
        if !emitted.events.contains_key(name) {
            stale.push(format!(
                "DOCUMENTED_ELSEWHERE: no code writes `{name}` any more"
            ));
        } else if !body.contains(name) {
            stale.push(format!(
                "DOCUMENTED_ELSEWHERE: {page} does not name `{name}`"
            ));
        }
        if on_page.events.contains(name) {
            stale.push(format!(
                "DOCUMENTED_ELSEWHERE: `{name}` is on {PAGE} now; remove it from the list"
            ));
        }
    }
    for &(name, _) in DOCUMENTED_ONLY {
        if !on_page.events.contains(name) || emitted.events.contains_key(name) {
            stale.push(format!(
                "DOCUMENTED_ONLY: `{name}` must be on the page and written by no code"
            ));
        }
    }
    for &(name, file) in HELPER_EVENTS {
        if !text_of(file).is_some_and(|text| text.contains(&format!("\"{name}\""))) {
            stale.push(format!("HELPER_EVENTS: `{file}` has no literal `{name}`"));
        }
    }
    let all_text: String = sources
        .iter()
        .filter(|source| !EVENT_CONSUMERS.iter().any(|(path, _)| *path == source.path))
        .map(|source| source.text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    for &(name, _) in NOT_EVENTS {
        if !all_text.contains(&format!("\"{name}\"")) {
            stale.push(format!(
                "NOT_EVENTS: no source has the literal `{name}` any more"
            ));
        }
        if emitted.events.contains_key(name) {
            stale.push(format!(
                "NOT_EVENTS: `{name}` is written as an event; remove it from the list"
            ));
        }
    }
    let event_key = Regex::new(r##""event"\s*:\s*[^"\s\\]"##).expect("event key pattern");
    for &(path, _) in EVENT_KEYS_WITHOUT_LITERAL {
        if !text_of(path).is_some_and(|text| event_key.is_match(text)) {
            stale.push(format!(
                "EVENT_KEYS_WITHOUT_LITERAL: `{path}` has no such key any more"
            ));
        }
    }
    for &(name, file, helper) in HELPER_METRICS {
        let call = Regex::new(&format!(r##"\b{helper}\(\s*"{}""##, regex::escape(name)))
            .expect("helper call");
        if !text_of(file).is_some_and(|text| call.is_match(text)) {
            stale.push(format!(
                "HELPER_METRICS: `{file}` has no `{helper}(\"{name}\")`"
            ));
        }
    }
    for &(file, word, _) in METRIC_BUILDERS {
        let builder =
            Regex::new(&format!(r##"{INSTRUMENT}\s*{}"##, regex::escape(word))).expect("builder");
        if !text_of(file).is_some_and(|text| builder.is_match(text)) {
            stale.push(format!(
                "METRIC_BUILDERS: `{file}` builds no instrument from `{word}` any more"
            ));
        }
    }
    for &(name, file, _) in HELPER_SPANS {
        if !text_of(file).is_some_and(|text| text.contains(&format!("\"{name}\""))) {
            stale.push(format!("HELPER_SPANS: `{file}` has no literal `{name}`"));
        }
    }
    for &(file, callee, _) in SPAN_STARTS_WITHOUT_LITERAL {
        let start =
            Regex::new(&format!(r##"{}\(\s*[^\s")]"##, regex::escape(callee))).expect("callee");
        if !text_of(file).is_some_and(|text| start.is_match(text)) {
            stale.push(format!("SPAN_STARTS_WITHOUT_LITERAL: `{file}` has no `{callee}` with a computed name any more"));
        }
    }
    // The family: the binaries and the one place that builds the names.
    let family_site = "common/runtime/src/telemetry/command.rs";
    for suffix in ["commands", "start_failures"] {
        let built = format!("format!(\"{{service}}.{suffix}\")");
        if !text_of(family_site).is_some_and(|text| text.contains(&built)) {
            stale.push(format!(
                "COMMAND_FAMILY: {family_site} no longer builds `{built}`"
            ));
        }
    }
    for &(service, directory) in COMMAND_FAMILY {
        let binary = binary_of(&format!("{directory}/src/main.rs"));
        let starts = sources.iter().any(|source| {
            source.path.starts_with(directory)
                && source.text.contains("ProcessTelemetry::from_environment(")
        });
        if !starts {
            stale.push(format!(
                "COMMAND_FAMILY: `{directory}` does not start ProcessTelemetry"
            ));
        }
        if binary.as_deref() != Some(service) {
            stale.push(format!(
                "COMMAND_FAMILY: the binary of `{directory}` is {binary:?}, not `{service}`"
            ));
        }
    }
    assert_clean(&stale);
}

#[test]
fn the_page_names_the_test_that_keeps_it_true() {
    let page = page_text();
    assert!(
        page.contains(THIS_TEST),
        "{PAGE} must name {THIS_TEST} in `Keeping this page true`"
    );
}

/// Every call of an MCP tool has a span, a counter and an event, and the guard sees their names.
#[test]
fn mcp_tool_calls_have_a_span_a_counter_and_an_event() {
    let emitted = &*EMITTED;
    let page = documented(&page_text());
    let tools = SOURCES
        .iter()
        .find(|source| source.path == "runnel/mcp/src/tools.rs")
        .expect("the MCP tool dispatch");
    let protocol = SOURCES
        .iter()
        .find(|source| source.path == "runnel/mcp/src/protocol.rs")
        .expect("the MCP protocol");

    // The span: started once, in `call`, before the audit log is written.
    assert!(
        emitted
            .spans
            .get("runnel-mcp.tool.call")
            .is_some_and(|place| place.starts_with("runnel/mcp/src/tools.rs")),
        "{:?}",
        emitted.spans.get("runnel-mcp.tool.call")
    );
    assert!(page.spans.contains("runnel-mcp.tool.call"));
    // The counter: `Operation::finish_with` counts `{service}.commands` for the service
    // `runnel-mcp`, and writes the `runnel_command_finished` event.
    assert!(emitted.metrics.contains_key("runnel-mcp.commands"));
    assert!(page.metrics.contains("runnel-mcp.commands"));
    assert!(
        emitted
            .events
            .get("runnel_command_finished")
            .is_some_and(|place| place.starts_with("common/runtime/src/telemetry/command.rs"))
    );
    assert!(page.events.contains("runnel_command_finished"));

    // The shape of `call`: one start, then every exit finishes the operation, then the audit record.
    let start = tools
        .text
        .find("\"runnel-mcp.tool.call\"")
        .expect("`call` starts the span `runnel-mcp.tool.call`");
    assert!(
        tools.text[..start]
            .trim_end()
            .ends_with("Operation::start("),
        "the span is started by `Operation::start`"
    );
    let begin = tools
        .text
        .find("audit::begin(server, &call)")
        .expect("the audit intent");
    let first_finish = tools.text[start..]
        .find("operation.finish_with(")
        .expect("a finish")
        + start;
    let record = tools.text.find("audit.record(").expect("the audit record");
    assert!(start < begin && begin < first_finish && first_finish < record);
    assert_eq!(tools.text.matches("Operation::start(").count(), 1);
    assert_eq!(
        tools.text.matches("operation.finish_with(").count(),
        2,
        "the audit refusal and the dispatch each finish the operation once"
    );
    // The one caller of `call`.
    assert_eq!(protocol.text.matches("tools::call(").count(), 1);
}
