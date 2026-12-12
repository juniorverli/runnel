//! The serve project (`kind: serve`): the Connection documents one `runnel serve` hosts, and the
//! limits of the whole process. The documents it lists are the one-document Connection form,
//! unchanged; the serve project adds no field to them.
//!
//! ```yaml
//! api_version: runnel/v1
//! kind: serve
//! limits: {max_concurrent_runs: 4, memory_bytes: 1073741824, shutdown_seconds: 9}
//! classes: {backfill: {max_concurrent_runs: 1}}
//! connections:
//!   - connection: frequent/connection.yaml
//!   - connection: frequent-derived/connection.yaml
//!     after: frequent
//!   - connection: dimensions/connection.yaml
//!     class: backfill
//! ```
//!
//! A listed document with a `transform` block is a Runnel Transform connection: Runnel reads only its
//! `connection_id` and its cadence, and each run is a `runnel-transform run` child (see `runnel-transform`). An entry
//! with `after` has no timer: it runs once after each run of the named connection that committed a
//! new generation.
//!
//! Everything here is offline: `runnel validate --serve-project` and the start of `runnel serve`
//! read it the same way.
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use runnel_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use serde_json::{Map, Value};

use super::super::resources::ResourceArgs;

/// The `kind` of a serve project.
const SERVE_KIND: &str = "serve";
/// The only `api_version` a serve project may declare.
const API_VERSION: &str = "runnel/v1";
/// The class of an entry that names none. Its cap is the process's.
pub(crate) const DEFAULT_CLASS: &str = "default";
/// How long a stopping process waits for its runs when the project does not say: Cloud Run sends
/// SIGKILL ten seconds after SIGTERM.
const DEFAULT_SHUTDOWN_SECONDS: u64 = 9;
/// The longest shutdown wait a project may ask for.
const MAX_SHUTDOWN_SECONDS: u64 = 3_600;
/// The most runs one process may hold at once.
const MAX_CONCURRENT_RUNS: u64 = 64;
/// The most connections one project may list.
const MAX_CONNECTIONS: usize = 256;
/// The largest serve project file read.
const MAX_PROJECT_BYTES: u64 = 1024 * 1024;
/// The longest class name, in bytes.
const MAX_CLASS_NAME_BYTES: usize = 64;

const TOP_LEVEL_FIELDS: [&str; 5] = ["api_version", "kind", "limits", "classes", "connections"];
const LIMIT_FIELDS: [&str; 3] = ["max_concurrent_runs", "memory_bytes", "shutdown_seconds"];
const CLASS_FIELDS: [&str; 1] = ["max_concurrent_runs"];
const ENTRY_FIELDS: [&str; 5] = ["connection", "class", "sha256", "after", "stage"];
/// The most `after` links from an entry to a connection with its own timer.
pub(crate) const MAX_CHAIN_DEPTH: usize = 3;
/// The largest Connection document read to tell a Runnel Transform connection from a Runnel one.
const MAX_CONNECTION_BYTES: u64 = 1024 * 1024;

const SHAPE: &str = "RNL-SERVE-PROJECT-INVALID";
const SHAPE_MESSAGE: &str = "A serve project needs api_version runnel/v1, kind serve, a limits block with max_concurrent_runs, and a non-empty connections list; no other key is read.";

/// The limits of the whole process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProcessLimits {
    pub(crate) max_concurrent_runs: u32,
    pub(crate) memory_bytes: Option<usize>,
    pub(crate) shutdown: Duration,
}

/// What runs a listed connection.
pub(crate) enum EntryRunner {
    /// A Runnel connection, loaded and validated offline. Its runs execute in this process.
    InProcess(Box<ValidatedConfiguration>),
    /// A connection with a `transform` block. Each run is a `runnel-transform run` child, and `runnel-transform
    /// validate` is its offline check: Runnel reads only its ID and its cadence.
    Transform(TransformEntry),
}

/// What Runnel reads of a Runnel Transform connection.
pub(crate) struct TransformEntry {
    /// The Connection's `id`, or the stage id when the entry names a stage.
    pub(crate) connection_id: String,
    /// The stage the entry runs: `runnel-transform run --stage <id>`; `None` for the old single block.
    pub(crate) stage: Option<String>,
    /// The SHA-256 of the document's bytes, as `runnel-transform run` computes it for a pin.
    pub(crate) connection_sha256: String,
}

/// When a listed connection runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Trigger {
    /// On its own timer. `cadence` is `interval_seconds`, else the uniform period of `schedule`;
    /// `phase` is where the ticks fall within it, the schedule's first firing after midnight UTC.
    Every { cadence: Duration, phase: Duration },
    /// Once after each run of the named connection that committed a new generation.
    After(String),
}

/// One listed connection, its document read and validated offline.
pub(crate) struct ProjectEntry {
    pub(crate) connection: PathBuf,
    pub(crate) class: String,
    pub(crate) sha256: Option<String>,
    pub(crate) runner: EntryRunner,
    pub(crate) trigger: Trigger,
}

impl ProjectEntry {
    pub(crate) fn connection_id(&self) -> &str {
        match &self.runner {
            EntryRunner::InProcess(loaded) => &loaded.connection_id,
            EntryRunner::Transform(transform) => &transform.connection_id,
        }
    }

    pub(crate) fn connection_sha256(&self) -> &str {
        match &self.runner {
            EntryRunner::InProcess(loaded) => &loaded.report.connection_sha256,
            EntryRunner::Transform(transform) => &transform.connection_sha256,
        }
    }

    /// The stage a Runnel Transform entry runs, when it names one.
    pub(crate) fn stage(&self) -> Option<&str> {
        match &self.runner {
            EntryRunner::Transform(transform) => transform.stage.as_deref(),
            EntryRunner::InProcess(_) => None,
        }
    }

    /// The loaded configuration of a Runnel connection; `None` for a Runnel Transform one.
    pub(crate) fn loaded(&self) -> Option<&ValidatedConfiguration> {
        match &self.runner {
            EntryRunner::InProcess(loaded) => Some(loaded),
            EntryRunner::Transform(_) => None,
        }
    }

    /// The source's request budget group. A Runnel Transform run sends no source request, so it has none.
    pub(crate) fn budget_group(&self) -> Option<&str> {
        self.loaded().and_then(|loaded| loaded.plan.budget_group())
    }

    pub(crate) fn is_transform(&self) -> bool {
        matches!(self.runner, EntryRunner::Transform(_))
    }
}

/// A serve project, read and checked.
pub(crate) struct ServeProject {
    pub(crate) limits: ProcessLimits,
    /// Each class's cap on concurrent runs, the `default` class included.
    pub(crate) classes: BTreeMap<String, u32>,
    pub(crate) entries: Vec<ProjectEntry>,
}

impl ServeProject {
    /// The options of every run: the flags, with the project's `memory_bytes` in place of
    /// `--memory-limit-bytes` when it names one.
    pub(crate) fn resources(&self, flags: &ResourceArgs) -> ResourceArgs {
        match self.limits.memory_bytes {
            Some(bytes) => flags.clone().with_memory_limit_bytes(bytes),
            None => flags.clone(),
        }
    }
}

/// How a listed Connection document is loaded: `validate` reads it, `serve` also refuses an
/// adapter the build left out.
pub(crate) type Loader = dyn Fn(&Path) -> Result<ValidatedConfiguration, ValidationFailure>;

fn diagnostic(code: &'static str, path: String, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        document: SERVE_KIND,
        path,
        message,
        http_error: None,
    }
}

fn shape(path: impl Into<String>) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(SHAPE, path.into(), SHAPE_MESSAGE)])
}

/// Read and check the serve project at `path`, loading each listed document with `load` and
/// checking the flags' resource options against the process's split.
pub(crate) fn read(
    path: &Path,
    load: &Loader,
    flags: &ResourceArgs,
) -> Result<ServeProject, ValidationFailure> {
    let document = read_document(path)?;
    let base = path.parent().unwrap_or(Path::new("."));
    let (limits, classes, listed) = parse(&document, base)?;
    let mut errors = Vec::new();
    let mut entries = Vec::new();
    for (index, listed) in listed.into_iter().enumerate() {
        match load_entry(index, &listed.connection, listed.after, listed.stage, load) {
            Ok((runner, trigger)) => entries.push(ProjectEntry {
                connection: listed.connection,
                class: listed.class,
                sha256: listed.sha256,
                runner,
                trigger,
            }),
            Err(mut failure) => errors.append(&mut failure.0),
        }
    }
    if !errors.is_empty() {
        return Err(ValidationFailure(errors));
    }
    let project = ServeProject {
        limits,
        classes,
        entries,
    };
    check_entries(&project, &mut errors);
    if project
        .resources(flags)
        .validate(project.limits.max_concurrent_runs)
        .is_err()
    {
        errors.push(diagnostic(
            "RNL-SERVE-LIMITS-INVALID",
            "/limits/memory_bytes".into(),
            "Each run's share of the memory (memory_bytes / max_concurrent_runs) must be at least 8 times the batch and record sizes together.",
        ));
    }
    if errors.is_empty() {
        Ok(project)
    } else {
        Err(ValidationFailure(errors))
    }
}

fn read_document(path: &Path) -> Result<Map<String, Value>, ValidationFailure> {
    use std::io::Read;
    let file = std::fs::File::open(path).map_err(|_| shape(""))?;
    let mut text = String::new();
    file.take(MAX_PROJECT_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(|_| shape(""))?;
    if text.len() as u64 > MAX_PROJECT_BYTES {
        return Err(shape(""));
    }
    let value: Value = serde_saphyr::from_str(&text).map_err(|_| shape(""))?;
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(shape("")),
    }
}

/// Keys of `object` outside `allowed`, as a refusal at the first one.
fn only(object: &Map<String, Value>, allowed: &[&str], at: &str) -> Result<(), ValidationFailure> {
    match object.keys().find(|key| !allowed.contains(&key.as_str())) {
        Some(key) => Err(shape(format!("{at}/{key}"))),
        None => Ok(()),
    }
}

fn positive(value: Option<&Value>, at: &str, max: u64) -> Result<Option<u64>, ValidationFailure> {
    match value {
        None => Ok(None),
        Some(value) => value
            .as_u64()
            .filter(|number| (1..=max).contains(number))
            .map(Some)
            .ok_or_else(|| shape(at)),
    }
}

fn valid_class_name(name: &str) -> bool {
    name.len() <= MAX_CLASS_NAME_BYTES
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

/// One entry of `connections`, before its document is read.
#[derive(Debug, PartialEq, Eq)]
struct ListedEntry {
    connection: PathBuf,
    class: String,
    sha256: Option<String>,
    after: Option<String>,
    /// A stage of the Connection to run in place of its extraction.
    stage: Option<String>,
}

type Listed = Vec<ListedEntry>;

fn parse(
    document: &Map<String, Value>,
    base: &Path,
) -> Result<(ProcessLimits, BTreeMap<String, u32>, Listed), ValidationFailure> {
    only(document, &TOP_LEVEL_FIELDS, "")?;
    if document.get("api_version").and_then(Value::as_str) != Some(API_VERSION) {
        return Err(shape("/api_version"));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SERVE_KIND) {
        return Err(shape("/kind"));
    }
    let limits = document
        .get("limits")
        .and_then(Value::as_object)
        .ok_or_else(|| shape("/limits"))?;
    only(limits, &LIMIT_FIELDS, "/limits")?;
    let max_concurrent_runs = positive(
        limits.get("max_concurrent_runs"),
        "/limits/max_concurrent_runs",
        MAX_CONCURRENT_RUNS,
    )?
    .ok_or_else(|| shape("/limits/max_concurrent_runs"))?;
    let memory_bytes = positive(limits.get("memory_bytes"), "/limits/memory_bytes", u64::MAX)?
        .map(|bytes| usize::try_from(bytes).map_err(|_| shape("/limits/memory_bytes")))
        .transpose()?;
    let shutdown = positive(
        limits.get("shutdown_seconds"),
        "/limits/shutdown_seconds",
        MAX_SHUTDOWN_SECONDS,
    )?
    .unwrap_or(DEFAULT_SHUTDOWN_SECONDS);
    let max_concurrent_runs = u32::try_from(max_concurrent_runs).expect("at most 64");
    let limits = ProcessLimits {
        max_concurrent_runs,
        memory_bytes,
        shutdown: Duration::from_secs(shutdown),
    };
    let mut classes = BTreeMap::from([(DEFAULT_CLASS.to_owned(), max_concurrent_runs)]);
    if let Some(declared) = document.get("classes") {
        let declared = declared.as_object().ok_or_else(|| shape("/classes"))?;
        for (name, class) in declared {
            let at = format!("/classes/{name}");
            let class = class.as_object().ok_or_else(|| shape(&at))?;
            only(class, &CLASS_FIELDS, &at)?;
            let cap = positive(
                class.get("max_concurrent_runs"),
                &format!("{at}/max_concurrent_runs"),
                MAX_CONCURRENT_RUNS,
            )?
            .ok_or_else(|| shape(format!("{at}/max_concurrent_runs")))?;
            if !valid_class_name(name) || cap > u64::from(max_concurrent_runs) {
                return Err(ValidationFailure(vec![diagnostic(
                    "RNL-SERVE-CLASS-INVALID",
                    at,
                    "A class name is a lowercase letter, then lowercase letters, digits, hyphens or underscores, and its max_concurrent_runs is at most the process's.",
                )]));
            }
            classes.insert(name.clone(), u32::try_from(cap).expect("at most 64"));
        }
    }
    let connections = document
        .get("connections")
        .and_then(Value::as_array)
        .filter(|connections| (1..=MAX_CONNECTIONS).contains(&connections.len()))
        .ok_or_else(|| shape("/connections"))?;
    let mut listed = Vec::new();
    for (index, entry) in connections.iter().enumerate() {
        let at = format!("/connections/{index}");
        let entry = entry.as_object().ok_or_else(|| shape(&at))?;
        only(entry, &ENTRY_FIELDS, &at)?;
        let connection = entry
            .get("connection")
            .and_then(Value::as_str)
            .filter(|path| !path.is_empty())
            .ok_or_else(|| shape(format!("{at}/connection")))?;
        let class = match entry.get("class") {
            None => DEFAULT_CLASS.to_owned(),
            Some(Value::String(class)) if classes.contains_key(class) => class.clone(),
            Some(_) => {
                return Err(ValidationFailure(vec![diagnostic(
                    "RNL-SERVE-CLASS-UNKNOWN",
                    format!("{at}/class"),
                    "A connection's class must be declared under classes (or left out for the default class).",
                )]));
            }
        };
        let sha256 = match entry.get("sha256") {
            None => None,
            Some(Value::String(digest))
                if digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                Some(digest.to_ascii_lowercase())
            }
            Some(_) => return Err(shape(format!("{at}/sha256"))),
        };
        let after = match entry.get("after") {
            None => None,
            Some(Value::String(after)) if !after.is_empty() => Some(after.clone()),
            Some(_) => return Err(shape(format!("{at}/after"))),
        };
        let stage = match entry.get("stage") {
            None => None,
            Some(Value::String(stage)) if runnel_core::valid_document_id(stage) => {
                Some(stage.clone())
            }
            Some(_) => return Err(shape(format!("{at}/stage"))),
        };
        listed.push(ListedEntry {
            connection: base.join(connection),
            class,
            sha256,
            after,
            stage,
        });
    }
    Ok((limits, classes, listed))
}

/// Load one listed document and find when it runs. Its own diagnostics keep their document and
/// gain the entry's place in their path. A document with a `transform` block is read, not loaded:
/// `runnel-transform validate` is its check.
fn load_entry(
    index: usize,
    connection: &Path,
    after: Option<String>,
    stage: Option<String>,
    load: &Loader,
) -> Result<(EntryRunner, Trigger), ValidationFailure> {
    let prefix = |failure: ValidationFailure| {
        ValidationFailure(
            failure
                .0
                .into_iter()
                .map(|diagnostic| Diagnostic {
                    path: format!("/connections/{index}{}", diagnostic.path),
                    ..diagnostic
                })
                .collect(),
        )
    };
    let stage_document = match &stage {
        Some(wanted) => {
            let (document, bytes) = read_connection_document(connection).ok_or_else(|| {
                ValidationFailure(vec![diagnostic(
                    TRANSFORM_INVALID,
                    format!("/connections/{index}"),
                    TRANSFORM_INVALID_MESSAGE,
                )])
            })?;
            if !has_stage(&document, wanted) {
                return Err(ValidationFailure(vec![diagnostic(
                    "RNL-STAGE-NOT-FOUND",
                    format!("/connections/{index}/stage"),
                    "stage must name a stage of the Connection's transform key: a map of stage ids.",
                )]));
            }
            Some((document, bytes))
        }
        None => None,
    };
    let (runner, document, interval) = match stage_document
        .or_else(|| read_transform_document(connection))
    {
        Some((document, bytes)) => {
            let transform =
                transform_entry(&document, &bytes, stage.as_deref()).ok_or_else(|| {
                    ValidationFailure(vec![diagnostic(
                        TRANSFORM_INVALID,
                        format!("/connections/{index}"),
                        TRANSFORM_INVALID_MESSAGE,
                    )])
                })?;
            let interval = runnel_core::interval::parse_interval_config(&document)
                .map_err(|diagnostic| prefix(ValidationFailure(vec![diagnostic])))?
                .map(|interval| interval.interval_seconds);
            (EntryRunner::Transform(transform), document, interval)
        }
        None => {
            let loaded = load(connection).map_err(prefix)?;
            super::super::check_transform(&loaded).map_err(prefix)?;
            let document = runnel_core::transform::connection_document(&loaded.connection_bytes)
                .unwrap_or(Value::Null);
            let interval = loaded
                .plan
                .interval_config()
                .map(|interval| interval.interval_seconds);
            (EntryRunner::InProcess(Box::new(loaded)), document, interval)
        }
    };
    if let Some(after) = after {
        return Ok((runner, Trigger::After(after)));
    }
    let (cadence, phase) = cadence_seconds(&document, interval).ok_or_else(|| {
        ValidationFailure(vec![diagnostic(
            "RNL-SERVE-CADENCE-UNSUPPORTED",
            format!("/connections/{index}"),
            "A served connection needs interval_seconds or a schedule that fires at a constant interval: the process keeps a timer, not a cron.",
        )])
    })?;
    Ok((
        runner,
        Trigger::Every {
            cadence: Duration::from_secs(cadence),
            phase: Duration::from_secs(phase),
        },
    ))
}

/// The code of a Runnel Transform connection Runnel cannot name, or `runnel-transform validate` refused.
pub(crate) const TRANSFORM_INVALID: &str = "RNL-SERVE-TRANSFORM-INVALID";
pub(crate) const TRANSFORM_INVALID_MESSAGE: &str = "A connection with a transform block must name a valid connection_id, and runnel-transform validate must accept it.";

/// The Connection document at `path` and its bytes. An unreadable or oversize document is left
/// to the loader, whose diagnostics name it.
fn read_connection_document(path: &Path) -> Option<(Value, Vec<u8>)> {
    use std::io::Read;
    let file = std::fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_CONNECTION_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_CONNECTION_BYTES {
        return None;
    }
    let document = runnel_core::transform::connection_document(&bytes)?;
    Some((document, bytes))
}

/// Whether the Connection holds a Runnel Transform stage named `id`.
fn has_stage(document: &Value, id: &str) -> bool {
    runnel_core::transform::stages(document, runnel_core::transform::Tool::Transform)
        .iter()
        .any(|entry| entry.form == runnel_core::transform::Form::Mapped && entry.id == Some(id))
}

/// The Connection document at `path` and its bytes, when it holds a Runnel Transform block in the old
/// single form and no Runnel Enrich one: a Runnel Transform connection of its own. A Connection whose `transform` key
/// is a map of stages is an extraction, and its stages are served by entries that name them.
fn read_transform_document(path: &Path) -> Option<(Value, Vec<u8>)> {
    let (document, bytes) = read_connection_document(path)?;
    let legacy = |tool| {
        runnel_core::transform::stages(&document, tool)
            .iter()
            .any(|entry| entry.form == runnel_core::transform::Form::Legacy)
    };
    (legacy(runnel_core::transform::Tool::Transform)
        && !legacy(runnel_core::transform::Tool::Enrich))
    .then_some((document, bytes))
}

/// The `connection_id` of the Runnel Transform connection at `path`, when it still reads as one.
pub(crate) fn transform_connection_id(path: &Path) -> Option<String> {
    let (document, bytes) = read_transform_document(path)?;
    transform_entry(&document, &bytes, None).map(|entry| entry.connection_id)
}

/// The id of the Runnel Transform stage `stage` of the Connection at `path`, when it is still there.
pub(crate) fn transform_stage_id(path: &Path, stage: &str) -> Option<String> {
    let (document, _) = read_connection_document(path)?;
    has_stage(&document, stage).then(|| stage.to_owned())
}

/// What Runnel keeps of a Runnel Transform connection: its `id`, when valid, and its digest.
fn transform_entry(document: &Value, bytes: &[u8], stage: Option<&str>) -> Option<TransformEntry> {
    document
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| runnel_core::valid_document_id(id))?;
    let connection_id = match stage {
        Some(stage) => stage,
        None => document["id"].as_str()?,
    };
    Some(TransformEntry {
        connection_id: connection_id.to_owned(),
        stage: stage.map(str::to_owned),
        connection_sha256: runnel_core::digest::sha256_hex(bytes),
    })
}

/// `interval`, else the uniform period of the connection's `schedule`, and the offset of the
/// schedule's first firing within it, in seconds.
fn cadence_seconds(connection: &Value, interval: Option<u64>) -> Option<(u64, u64)> {
    let schedule = match connection.get("schedule") {
        None => None,
        Some(Value::String(schedule)) => Some(schedule.as_str()),
        Some(_) => return None,
    };
    let (period, offset) = runnel_core::interval::uniform_schedule(schedule)?;
    let cadence = interval.unwrap_or(period);
    Some((cadence, offset % cadence))
}

/// The checks across entries: one entry per connection, a pin that matches its document, one set
/// of limits per budget group, and `after` chains that name a listed connection, never loop and
/// stay within [`MAX_CHAIN_DEPTH`].
fn check_entries(project: &ServeProject, errors: &mut Vec<Diagnostic>) {
    let mut seen = BTreeSet::new();
    let mut groups: BTreeMap<&str, &ValidatedConfiguration> = BTreeMap::new();
    for (index, entry) in project.entries.iter().enumerate() {
        let at = format!("/connections/{index}");
        if !seen.insert(entry.connection_id()) {
            errors.push(diagnostic(
                "RNL-SERVE-CONNECTION-DUPLICATE",
                at.clone(),
                "Two entries of a serve project name one connection id: each connection is served once.",
            ));
        }
        if entry
            .sha256
            .as_deref()
            .is_some_and(|pin| !entry.connection_sha256().eq_ignore_ascii_case(pin))
        {
            errors.push(diagnostic(
                "RNL-SERVE-CONNECTION-PIN-MISMATCH",
                format!("{at}/sha256"),
                "The connection document's SHA-256 differs from the sha256 its entry pins.",
            ));
        }
        if let (Some(loaded), Some(group)) = (entry.loaded(), entry.budget_group()) {
            match groups.get(group) {
                Some(first) if !first.plan.budget_limits_match(&loaded.plan) => {
                    errors.push(diagnostic(
                        "RNL-SERVE-BUDGET-GROUP-MISMATCH",
                        at,
                        "Connections that share a budget_group must declare the same api_budget limits, or the later run is refused.",
                    ));
                }
                Some(_) => {}
                None => {
                    groups.insert(group, loaded);
                }
            }
        }
    }
    check_chains(project, errors);
}

/// The upstream connection of each entry that runs after another, by connection ID.
fn upstreams(project: &ServeProject) -> BTreeMap<&str, &str> {
    project
        .entries
        .iter()
        .filter_map(|entry| match &entry.trigger {
            Trigger::After(after) => Some((entry.connection_id(), after.as_str())),
            Trigger::Every { .. } => None,
        })
        .collect()
}

fn check_chains(project: &ServeProject, errors: &mut Vec<Diagnostic>) {
    let upstream = upstreams(project);
    let listed: BTreeSet<&str> = project
        .entries
        .iter()
        .map(ProjectEntry::connection_id)
        .collect();
    for (index, entry) in project.entries.iter().enumerate() {
        let Trigger::After(after) = &entry.trigger else {
            continue;
        };
        let at = format!("/connections/{index}/after");
        if !listed.contains(after.as_str()) {
            errors.push(diagnostic(
                "RNL-SERVE-AFTER-UNKNOWN",
                at,
                "after must name the id of another connection of the serve project.",
            ));
            continue;
        }
        match chain_depth(entry.connection_id(), &upstream) {
            None => errors.push(diagnostic(
                "RNL-SERVE-AFTER-CYCLE",
                at,
                "The after links of a serve project must not loop: a connection never runs after itself, directly or through others.",
            )),
            Some(depth) if depth > MAX_CHAIN_DEPTH => errors.push(diagnostic(
                "RNL-SERVE-AFTER-DEPTH-EXCEEDED",
                at,
                "A chain of after links is at most 3 connections long behind the connection with its own timer.",
            )),
            Some(_) => {}
        }
    }
}

/// The `after` links from `start` to a connection that has none, or `None` when they loop. A link
/// to a connection that is not listed ends the chain: it is refused on its own.
fn chain_depth(start: &str, upstream: &BTreeMap<&str, &str>) -> Option<usize> {
    let mut visited = BTreeSet::from([start]);
    let mut current = start;
    let mut depth = 0;
    while let Some(next) = upstream.get(current) {
        depth += 1;
        if !visited.insert(next) {
            return None;
        }
        current = next;
    }
    Some(depth)
}

/// The `runnel validate --serve-project --json` report of a valid project.
pub(crate) fn report(project: &ServeProject) -> Value {
    serde_json::json!({
        "max_concurrent_runs": project.limits.max_concurrent_runs,
        "shutdown_seconds": project.limits.shutdown.as_secs(),
        "classes": project.classes,
        "connections": project.entries.iter().map(|entry| {
            let (cadence, phase, after) = match &entry.trigger {
                Trigger::Every { cadence, phase } => {
                    (Some(cadence.as_secs()), Some(phase.as_secs()), None)
                }
                Trigger::After(after) => (None, None, Some(after.as_str())),
            };
            serde_json::json!({
                "connection_id": entry.connection_id(),
                "runner": if entry.is_transform() { "runnel-transform" } else { "runnel" },
                "class": entry.class,
                "cadence_seconds": cadence,
                "phase_seconds": phase,
                "after": after,
                "budget_group": entry.budget_group(),
                "connection_sha256": entry.connection_sha256(),
            })
        }).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/project_tests.rs"]
mod tests;
