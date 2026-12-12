//! Maintainer tool: measure how often each Airbyte declarative
//! component appears across the registry's `manifest-only` sources at one
//! pinned `airbytehq/airbyte` commit. Not part of the Runnel runtime.
//!
//! `fetch` downloads the registry and the manifests of the MIT-licensed sources into an
//! uncommitted cache, and refuses every other connector (see `licence`);
//! `report` counts from that cache and writes the counts-only report.

mod count;
mod licence;
mod report;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use runnel_core::digest::sha256_hex;
use serde::{Deserialize, Serialize};

use count::{Limits, SchemaIndex, count_manifest};
use report::{ConnectorInput, Outcome};

const REGISTRY_URL: &str = "https://connectors.airbyte.com/files/registries/v0/oss_registry.json";
const COMMIT_API_URL: &str = "https://api.github.com/repos/airbytehq/airbyte/commits/master";
const FETCH_FORMAT: &str = "runnel-airbyte-usage-fetch/v1";
const FETCH_RECORD: &str = "fetch.json";
const REGISTRY_FILE: &str = "oss_registry.json";
const MANIFEST_DIR: &str = "manifests";
const STATUS_OK: &str = "ok";

fn manifest_url(commit: &str, connector: &str) -> String {
    format!(
        "https://raw.githubusercontent.com/airbytehq/airbyte/{commit}/airbyte-integrations/connectors/{connector}/manifest.yaml"
    )
}

fn workspace_path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .join(relative)
}

#[derive(Parser)]
#[command(
    name = "airbyte-usage",
    about = "Measure Airbyte declarative component usage"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Download the registry and the manifest of every MIT-licensed manifest-only source.
    Fetch(FetchArgs),
    /// Count components from the cache and write the report.
    Report(ReportArgs),
}

#[derive(Args)]
struct FetchArgs {
    /// Full 40-character airbytehq/airbyte commit SHA. Defaults to the
    /// current `master` head, resolved once and pinned for the whole run.
    #[arg(long)]
    airbyte_commit: Option<String>,
    /// Cache directory (never committed).
    #[arg(long)]
    cache_dir: Option<PathBuf>,
    /// Per-manifest byte cap.
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    max_manifest_bytes: u64,
    /// Registry byte cap.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    max_registry_bytes: u64,
    /// Per-request timeout in seconds.
    #[arg(long, default_value_t = 30)]
    timeout_secs: u64,
    /// Maximum number of manifests downloaded in one run.
    #[arg(long, default_value_t = 1000)]
    max_files: usize,
    /// Concurrent downloads.
    #[arg(long, default_value_t = 8)]
    workers: usize,
}

#[derive(Args)]
struct ReportArgs {
    /// Refresh derived v2 report fields from a previous aggregate report,
    /// without the manifest fetch cache.
    #[arg(long)]
    from_report: Option<PathBuf>,
    #[arg(long)]
    cache_dir: Option<PathBuf>,
    /// Count the `<name>.yaml` manifests of a local directory instead of the fetch cache. No
    /// registry is read and nothing is downloaded: this is how the in-repository corpus is
    /// measured.
    #[arg(long, conflicts_with_all = ["from_report", "cache_dir"])]
    manifests_dir: Option<PathBuf>,
    #[arg(long)]
    out_md: Option<PathBuf>,
    #[arg(long)]
    out_json: Option<PathBuf>,
    /// Compatibility matrix whose dispositions are reported and whose
    /// zero-usage rejected rows are marked deferred.
    #[arg(long)]
    matrix: Option<PathBuf>,
    /// Earlier report JSON to diff against.
    #[arg(long)]
    previous: Option<PathBuf>,
    /// Do not rewrite the matrix deferral markers.
    #[arg(long)]
    no_matrix_update: bool,
    /// Per-manifest byte cap applied again when reading the cache.
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    max_manifest_bytes: u64,
}

#[derive(Serialize, Deserialize)]
struct FetchRecord {
    format: String,
    airbyte_commit: String,
    registry_url: String,
    registry_sha256: String,
    fetched_at: String,
    /// Connector name to `ok` or a not-counted reason.
    manifests: BTreeMap<String, String>,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Fetch(args) => run_fetch(&args),
        Command::Report(args) => run_report(&ReportPaths::from_args(&args), &args),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("airbyte-usage: {message}");
            ExitCode::FAILURE
        }
    }
}

fn valid_commit(sha: &str) -> bool {
    sha.len() == 40
        && sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// ------------------------------------------------------------------- fetch

#[derive(Debug, PartialEq, Eq)]
enum FetchFailure {
    NotFound,
    HttpStatus(u16),
    Oversize,
    Timeout,
    Transport,
}

impl FetchFailure {
    fn reason(&self) -> String {
        match self {
            FetchFailure::NotFound => "not-found".to_owned(),
            FetchFailure::HttpStatus(code) => format!("http-status-{code}"),
            FetchFailure::Oversize => "oversize".to_owned(),
            FetchFailure::Timeout => "timeout".to_owned(),
            FetchFailure::Transport => "transport-error".to_owned(),
        }
    }
}

/// Read at most `cap` bytes; a longer body is `Oversize`.
fn read_capped(reader: impl Read, cap: u64) -> Result<Vec<u8>, FetchFailure> {
    let mut body = Vec::new();
    reader
        .take(cap.saturating_add(1))
        .read_to_end(&mut body)
        .map_err(|error| {
            if error.kind() == std::io::ErrorKind::TimedOut
                || error.to_string().contains("timed out")
            {
                FetchFailure::Timeout
            } else {
                FetchFailure::Transport
            }
        })?;
    if body.len() as u64 > cap {
        return Err(FetchFailure::Oversize);
    }
    Ok(body)
}

fn get_capped(
    client: &reqwest::blocking::Client,
    url: &str,
    accept: Option<&str>,
    cap: u64,
) -> Result<Vec<u8>, FetchFailure> {
    let mut request = client.get(url);
    if let Some(accept) = accept {
        request = request.header(reqwest::header::ACCEPT, accept);
    }
    let response = request.send().map_err(|error| {
        if error.is_timeout() {
            FetchFailure::Timeout
        } else {
            FetchFailure::Transport
        }
    })?;
    let status = response.status();
    if status == reqwest::StatusCode::NOT_FOUND {
        return Err(FetchFailure::NotFound);
    }
    if !status.is_success() {
        return Err(FetchFailure::HttpStatus(status.as_u16()));
    }
    if response.content_length().is_some_and(|length| length > cap) {
        return Err(FetchFailure::Oversize);
    }
    read_capped(response, cap)
}

fn run_fetch(args: &FetchArgs) -> Result<(), String> {
    let cache = args
        .cache_dir
        .clone()
        .unwrap_or_else(|| workspace_path("target/airbyte-usage"));
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(args.timeout_secs))
        .connect_timeout(Duration::from_secs(args.timeout_secs))
        .redirect(reqwest::redirect::Policy::limited(3))
        .https_only(true)
        .user_agent("runnel-airbyte-usage/0.1 (maintainer tool)")
        .build()
        .map_err(|_| "cannot build the HTTP client".to_owned())?;

    let commit = match &args.airbyte_commit {
        Some(commit) => commit.to_ascii_lowercase(),
        None => {
            let body = get_capped(
                &client,
                COMMIT_API_URL,
                Some("application/vnd.github.sha"),
                128,
            )
            .map_err(|failure| {
                format!(
                    "cannot resolve airbytehq/airbyte master: {}",
                    failure.reason()
                )
            })?;
            String::from_utf8_lossy(&body).trim().to_owned()
        }
    };
    if !valid_commit(&commit) {
        return Err("the Airbyte commit must be a full 40-character hex SHA".to_owned());
    }

    let registry_bytes = get_capped(&client, REGISTRY_URL, None, args.max_registry_bytes)
        .map_err(|failure| format!("cannot download the registry: {}", failure.reason()))?;
    let registry_sha256 = sha256_hex(&registry_bytes);
    let registry = report::parse_registry(&registry_bytes)?;
    for message in &registry.refused {
        eprintln!("airbyte-usage: {message}");
    }
    let fetched_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

    let names: Vec<&String> = registry.in_scope.keys().collect();
    let (download, over_limit) = names.split_at(names.len().min(args.max_files));
    eprintln!(
        "airbyte-usage: commit {commit}, registry {registry_sha256}, {} MIT manifest-only sources, {} refused for their licence",
        names.len(),
        registry.refused.len()
    );

    // Drop the old provenance first, so an interrupted fetch cannot leave a
    // record that describes manifests it no longer matches.
    for stale in [FETCH_RECORD, REGISTRY_FILE] {
        let path = cache.join(stale);
        if path.exists() {
            std::fs::remove_file(&path).map_err(|_| format!("cannot remove {}", path.display()))?;
        }
    }
    let manifest_dir = cache.join(MANIFEST_DIR);
    if manifest_dir.exists() {
        std::fs::remove_dir_all(&manifest_dir)
            .map_err(|_| format!("cannot clear {}", manifest_dir.display()))?;
    }
    std::fs::create_dir_all(&manifest_dir)
        .map_err(|_| format!("cannot create {}", manifest_dir.display()))?;

    let next = AtomicUsize::new(0);
    let statuses: Mutex<BTreeMap<String, String>> = Mutex::new(BTreeMap::new());
    let write_error: Mutex<Option<String>> = Mutex::new(None);
    std::thread::scope(|scope| {
        for _ in 0..args.workers.clamp(1, 32) {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    let Some(name) = download.get(index) else {
                        break;
                    };
                    let url = manifest_url(&commit, name);
                    let status = match get_capped(&client, &url, None, args.max_manifest_bytes) {
                        Ok(bytes) => {
                            let path = manifest_dir.join(format!("{name}.yaml"));
                            if std::fs::write(&path, bytes).is_err() {
                                *write_error.lock().unwrap() =
                                    Some(format!("cannot write {}", path.display()));
                            }
                            STATUS_OK.to_owned()
                        }
                        Err(failure) => failure.reason(),
                    };
                    statuses.lock().unwrap().insert((*name).clone(), status);
                }
            });
        }
    });
    if let Some(error) = write_error.into_inner().unwrap() {
        return Err(error);
    }
    let mut manifests = statuses.into_inner().unwrap();
    for name in over_limit {
        manifests.insert((*name).clone(), "file-count-limit".to_owned());
    }

    std::fs::write(cache.join(REGISTRY_FILE), &registry_bytes)
        .map_err(|_| "cannot write the cached registry".to_owned())?;
    let failed = manifests.values().filter(|s| *s != STATUS_OK).count();
    let record = FetchRecord {
        format: FETCH_FORMAT.to_owned(),
        airbyte_commit: commit,
        registry_url: REGISTRY_URL.to_owned(),
        registry_sha256,
        fetched_at,
        manifests,
    };
    let json = serde_json::to_vec_pretty(&record).map_err(|_| "cannot encode fetch record")?;
    std::fs::write(cache.join(FETCH_RECORD), json)
        .map_err(|_| "cannot write the fetch record".to_owned())?;
    eprintln!(
        "airbyte-usage: fetched {} of {} manifests into {} ({failed} failed)",
        names.len() - failed,
        names.len(),
        cache.display()
    );
    Ok(())
}

// ------------------------------------------------------------------ report

struct ReportPaths {
    cache: PathBuf,
    out_md: PathBuf,
    out_json: PathBuf,
    matrix: PathBuf,
    previous: Option<PathBuf>,
}

impl ReportPaths {
    fn from_args(args: &ReportArgs) -> Self {
        Self {
            cache: args
                .cache_dir
                .clone()
                .unwrap_or_else(|| workspace_path("target/airbyte-usage")),
            out_md: args.out_md.clone().unwrap_or_else(|| {
                workspace_path(&format!(
                    "docs/compatibility/airbyte-component-usage-cdk-v{}.md",
                    runnel_core::PINNED_AIRBYTE_CDK_VERSION
                ))
            }),
            out_json: args.out_json.clone().unwrap_or_else(|| {
                workspace_path(&format!(
                    "docs/compatibility/airbyte-component-usage-cdk-v{}.json",
                    runnel_core::PINNED_AIRBYTE_CDK_VERSION
                ))
            }),
            matrix: args.matrix.clone().unwrap_or_else(|| {
                workspace_path(&format!(
                    "docs/compatibility/airbyte-cdk-v{}.md",
                    runnel_core::PINNED_AIRBYTE_CDK_VERSION
                ))
            }),
            previous: args.previous.clone(),
        }
    }
}

fn read(path: &Path) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|_| format!("cannot read {}", path.display()))
}

fn count_cached(
    path: &Path,
    cap: u64,
    schema: &SchemaIndex,
) -> Result<count::ManifestCounts, String> {
    let file = std::fs::File::open(path).map_err(|_| "missing-from-cache".to_owned())?;
    let bytes = read_capped(file, cap).map_err(|failure| failure.reason())?;
    // The CDK loads manifests with PyYAML, where a repeated key keeps its last value.
    let mut options = serde_saphyr::Options::default();
    options.duplicate_keys = serde_saphyr::DuplicateKeyPolicy::LastWins;
    let manifest: serde_json::Value = serde_saphyr::from_slice_with_options(&bytes, options)
        .map_err(|_| "parse-error".to_owned())?;
    count_manifest(&manifest, schema, Limits::default()).map_err(|error| error.reason().to_owned())
}

type Loaded = (report::Registry, Vec<ConnectorInput>, report::Provenance);

/// The manifests of a directory, one `<name>.yaml` per source, counted as they are.
fn load_local(directory: &Path, cap: u64, schema: &SchemaIndex) -> Result<Loaded, String> {
    let entries =
        std::fs::read_dir(directory).map_err(|_| format!("cannot read {}", directory.display()))?;
    let mut names = BTreeSet::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|extension| extension.to_str()) == Some("yaml")
            && let Some(name) = path.file_stem().and_then(|stem| stem.to_str())
            && report::valid_connector_name(name)
        {
            names.insert(name.to_owned());
        }
    }
    if names.is_empty() {
        return Err(format!("no manifest found in {}", directory.display()));
    }
    let mut digest_input = String::new();
    let mut registry = report::Registry {
        in_scope: BTreeMap::new(),
        refused: Vec::new(),
        invalid_in_scope: 0,
        out_of_scope: BTreeMap::new(),
    };
    let mut inputs = Vec::new();
    for name in names {
        let path = directory.join(format!("{name}.yaml"));
        digest_input.push_str(&format!("{name} {}\n", sha256_hex(&read(&path)?)));
        let outcome = match count_cached(&path, cap, schema) {
            Ok(counts) => Outcome::Counted(counts),
            Err(reason) => Outcome::NotCounted(reason),
        };
        registry
            .in_scope
            .insert(name.clone(), report::Tier::Unknown);
        inputs.push(ConnectorInput {
            name,
            tier: report::Tier::Unknown,
            outcome,
        });
    }
    let provenance = report::Provenance {
        airbyte_commit: "none".to_owned(),
        registry_url: "none".to_owned(),
        registry_sha256: sha256_hex(digest_input.as_bytes()),
        fetched_at: "not fetched".to_owned(),
        schema_cdk_version: report::SCHEMA_CDK_VERSION.to_owned(),
        schema_sha256: runnel_core::pinned_schema_sha256(),
    };
    Ok((registry, inputs, provenance))
}

/// The registry and the manifests `fetch` cached.
fn load_cache(paths: &ReportPaths, cap: u64, schema: &SchemaIndex) -> Result<Loaded, String> {
    let record: FetchRecord = serde_json::from_slice(&read(&paths.cache.join(FETCH_RECORD))?)
        .map_err(|_| "the fetch record is malformed; rerun `fetch`".to_owned())?;
    if record.format != FETCH_FORMAT || !valid_commit(&record.airbyte_commit) {
        return Err("the fetch record is from another tool version; rerun `fetch`".to_owned());
    }
    let registry_bytes = read(&paths.cache.join(REGISTRY_FILE))?;
    if sha256_hex(&registry_bytes) != record.registry_sha256 {
        return Err(
            "the cached registry does not match the recorded SHA-256; rerun `fetch`".to_owned(),
        );
    }
    let registry = report::parse_registry(&registry_bytes)?;

    let inputs: Vec<ConnectorInput> = registry
        .in_scope
        .iter()
        .map(|(name, tier)| {
            let status = record
                .manifests
                .get(name)
                .map_or("not-fetched", String::as_str);
            let outcome = if status == STATUS_OK {
                match count_cached(
                    &paths.cache.join(MANIFEST_DIR).join(format!("{name}.yaml")),
                    cap,
                    schema,
                ) {
                    Ok(counts) => Outcome::Counted(counts),
                    Err(reason) => Outcome::NotCounted(reason),
                }
            } else {
                Outcome::NotCounted(status.to_owned())
            };
            ConnectorInput {
                name: name.clone(),
                tier: *tier,
                outcome,
            }
        })
        .collect();

    let provenance = report::Provenance {
        airbyte_commit: record.airbyte_commit.clone(),
        registry_url: record.registry_url.clone(),
        registry_sha256: record.registry_sha256.clone(),
        fetched_at: record.fetched_at.clone(),
        schema_cdk_version: report::SCHEMA_CDK_VERSION.to_owned(),
        schema_sha256: runnel_core::pinned_schema_sha256(),
    };
    Ok((registry, inputs, provenance))
}

fn run_report(paths: &ReportPaths, args: &ReportArgs) -> Result<(), String> {
    if let Some(snapshot) = &args.from_report {
        return run_report_from_snapshot(paths, args, snapshot);
    }
    let schema = SchemaIndex::pinned();
    let (registry, inputs, provenance) = match &args.manifests_dir {
        Some(directory) => load_local(directory, args.max_manifest_bytes, &schema)?,
        None => load_cache(paths, args.max_manifest_bytes, &schema)?,
    };
    let matrix_text = String::from_utf8(read(&paths.matrix)?)
        .map_err(|_| "the compatibility matrix is not UTF-8".to_owned())?;
    let matrix = report::parse_matrix(&matrix_text)?;
    report::validate_matrix(&matrix, &schema)?;
    let mut built = report::build_report(provenance.clone(), &registry, &inputs, &schema, &matrix);
    report::enforce_not_counted_gate(&built)?;

    let updated_matrix = if args.no_matrix_update {
        None
    } else {
        let deferred = built.deferred_until_requested.iter().cloned().collect();
        let (text, changed) = report::update_matrix(&matrix_text, &deferred);
        let dispositions = report::parse_matrix(&text)?;
        built = report::build_report(provenance, &registry, &inputs, &schema, &dispositions);
        Some((text, changed))
    };

    if let Some(previous) = &paths.previous {
        let previous: report::Report = serde_json::from_slice(&read(previous)?)
            .map_err(|_| "the --previous report is not a usage report JSON".to_owned())?;
        built.diff = Some(report::diff(&previous, &built)?);
    }

    let mut json = serde_json::to_string_pretty(&built).map_err(|_| "cannot encode report")?;
    json.push('\n');
    std::fs::write(&paths.out_json, json)
        .map_err(|_| format!("cannot write {}", paths.out_json.display()))?;
    std::fs::write(&paths.out_md, report::render_markdown(&built))
        .map_err(|_| format!("cannot write {}", paths.out_md.display()))?;
    if let Some((text, changed)) = updated_matrix {
        if !changed.is_empty() {
            std::fs::write(&paths.matrix, text)
                .map_err(|_| format!("cannot write {}", paths.matrix.display()))?;
        }
        eprintln!(
            "airbyte-usage: matrix deferral markers changed on {} rows",
            changed.len()
        );
    }
    eprintln!(
        "airbyte-usage: counted {} of {} in-scope connectors ({} not counted); wrote {} and {}",
        built.scope.counted,
        built.scope.in_scope,
        built.scope.not_counted,
        paths.out_md.display(),
        paths.out_json.display()
    );
    Ok(())
}

fn run_report_from_snapshot(
    paths: &ReportPaths,
    args: &ReportArgs,
    snapshot_path: &Path,
) -> Result<(), String> {
    let mut report: report::Report = serde_json::from_slice(&read(snapshot_path)?)
        .map_err(|_| "the source file is not a compatible usage report JSON".to_owned())?;
    if report.provenance.schema_cdk_version != runnel_core::PINNED_AIRBYTE_CDK_VERSION
        || report.provenance.schema_sha256 != runnel_core::pinned_schema_sha256()
    {
        return Err(
            "the source report uses a different pinned schema; regenerate it from the fetch cache"
                .to_owned(),
        );
    }
    report::refresh_group_ranking_from_snapshot(&mut report)?;
    report.format = report::FORMAT.to_owned();
    let schema = SchemaIndex::pinned();
    report::enforce_not_counted_gate(&report)?;

    let matrix_text = String::from_utf8(read(&paths.matrix)?)
        .map_err(|_| "the compatibility matrix is not UTF-8".to_owned())?;
    let matrix = report::parse_matrix(&matrix_text)?;
    report::validate_matrix(&matrix, &schema)?;
    for component in &mut report.components {
        component.disposition = Some(
            matrix
                .get(&component.name)
                .map_or("Not in matrix", |disposition| disposition.label())
                .to_owned(),
        );
    }
    let dead: BTreeSet<&str> = report
        .unreferenced_only
        .iter()
        .map(|row| row.name.as_str())
        .collect();
    report.deferred_until_requested = report
        .components
        .iter()
        .filter(|row| {
            row.connectors == 0
                && !dead.contains(row.name.as_str())
                && row
                    .disposition
                    .as_deref()
                    .and_then(report::Disposition::classify)
                    .is_some_and(report::Disposition::not_supported_yet)
        })
        .map(|row| row.name.clone())
        .collect();
    let covered_by_group: BTreeSet<&str> = report::GROUPS
        .iter()
        .flat_map(|group| group.components.iter().copied())
        .collect();
    report.uncovered_with_usage = report
        .components
        .iter()
        .filter(|row| {
            row.connectors > 0
                && row.name != "Spec"
                && schema.type_for_definition(&row.name).is_some()
                && row
                    .disposition
                    .as_deref()
                    .and_then(report::Disposition::classify)
                    .is_some_and(report::Disposition::not_supported_yet)
                && !covered_by_group.contains(row.name.as_str())
        })
        .map(|row| row.name.clone())
        .collect();
    // Older snapshots may contain an optimistic acceptance estimate. Component
    // counts do not establish support for fields, expressions, or execution.
    report.connectors_unblocked_order.clear();
    let updated_matrix = if args.no_matrix_update {
        None
    } else {
        let deferred = report.deferred_until_requested.iter().cloned().collect();
        let (text, changed) = report::update_matrix(&matrix_text, &deferred);
        Some((text, changed))
    };
    if let Some(previous) = &paths.previous {
        let previous: report::Report = serde_json::from_slice(&read(previous)?)
            .map_err(|_| "the --previous report is not a usage report JSON".to_owned())?;
        report.diff = Some(report::diff(&previous, &report)?);
    }

    let mut json = serde_json::to_string_pretty(&report).map_err(|_| "cannot encode report")?;
    json.push('\n');
    std::fs::write(&paths.out_json, json)
        .map_err(|_| format!("cannot write {}", paths.out_json.display()))?;
    std::fs::write(&paths.out_md, report::render_markdown(&report))
        .map_err(|_| format!("cannot write {}", paths.out_md.display()))?;
    if let Some((text, changed)) = updated_matrix {
        if !changed.is_empty() {
            std::fs::write(&paths.matrix, text)
                .map_err(|_| format!("cannot write {}", paths.matrix.display()))?;
        }
        eprintln!(
            "airbyte-usage: matrix deferral markers changed on {} rows",
            changed.len()
        );
    }
    eprintln!(
        "airbyte-usage: refreshed derived ranking for {} counted connectors; wrote {} and {}",
        report.scope.counted,
        paths.out_md.display(),
        paths.out_json.display()
    );
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
