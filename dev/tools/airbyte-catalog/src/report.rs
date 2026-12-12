use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::normalize::{CatalogEntry, normalize_catalog};
use crate::registry::load_cache;

const REPORT_FORMAT: &str = "runnel-airbyte-connector-catalog/v1";

#[derive(Clone, Debug)]
pub struct ReportOptions {
    pub cache_dir: PathBuf,
    pub out_json: PathBuf,
    pub out_md: PathBuf,
    pub previous: Option<PathBuf>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Counts {
    sources: usize,
    destinations: usize,
    by_registry: BTreeMap<String, RegistryCounts>,
    by_family: BTreeMap<String, usize>,
    by_disposition: BTreeMap<String, usize>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RegistryCounts {
    sources: usize,
    destinations: usize,
    sha256: String,
    byte_len: u64,
    observed_at: String,
    url: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CatalogReport {
    format: String,
    counts: Counts,
    entries: Vec<CatalogEntry>,
    diff: Option<CatalogDiff>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CatalogDiff {
    previous_format: String,
    registry_changes: Vec<String>,
    added: Vec<String>,
    removed: Vec<String>,
    changed: Vec<String>,
}

pub fn generate_report(options: &ReportOptions) -> Result<String, String> {
    if options.out_json == options.out_md {
        return Err("JSON and Markdown output paths must be different".into());
    }
    let (metadata, roots) = load_cache(&options.cache_dir)?;
    let mut registry_counts = BTreeMap::new();
    for (registry, root) in metadata.iter().zip(&roots) {
        let sources = root
            .get("sources")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("{} registry has no sources array", registry.key))?;
        let destinations = root
            .get("destinations")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("{} registry has no destinations array", registry.key))?;
        registry_counts.insert(
            registry.key.clone(),
            RegistryCounts {
                sources: sources.len(),
                destinations: destinations.len(),
                sha256: registry.sha256.clone(),
                byte_len: registry.byte_len,
                observed_at: registry.observed_at.clone(),
                url: registry.url.clone(),
            },
        );
    }
    let inputs = metadata
        .iter()
        .zip(roots)
        .map(|(registry, root)| (registry.key.clone(), root))
        .collect();
    let entries = normalize_catalog(inputs)?;
    let counts = make_counts(&entries, registry_counts);
    let diff = options
        .previous
        .as_deref()
        .map(|path| make_diff(path, &entries, &counts.by_registry))
        .transpose()?;
    let report = CatalogReport {
        format: REPORT_FORMAT.into(),
        counts,
        entries,
        diff,
    };
    let bytes = serde_json::to_vec_pretty(&report)
        .map_err(|error| format!("serialize catalog report: {error}"))?;
    let markdown = render_markdown(&report);
    write_pair_atomic(
        &options.out_json,
        &bytes,
        &options.out_md,
        markdown.as_bytes(),
    )?;
    Ok(format!(
        "wrote {} definitions to {} and {}",
        report.entries.len(),
        options.out_json.display(),
        options.out_md.display()
    ))
}

fn make_counts(entries: &[CatalogEntry], by_registry: BTreeMap<String, RegistryCounts>) -> Counts {
    let mut by_family = BTreeMap::new();
    let mut by_disposition = BTreeMap::new();
    for entry in entries {
        *by_family
            .entry(format!("{}:{}", entry.role, entry.family))
            .or_insert(0) += 1;
        *by_disposition.entry(entry.disposition.clone()).or_insert(0) += 1;
    }
    Counts {
        sources: entries
            .iter()
            .filter(|entry| entry.role == "source")
            .count(),
        destinations: entries
            .iter()
            .filter(|entry| entry.role == "destination")
            .count(),
        by_registry,
        by_family,
        by_disposition,
    }
}

fn make_diff(
    path: &Path,
    entries: &[CatalogEntry],
    current_registries: &BTreeMap<String, RegistryCounts>,
) -> Result<CatalogDiff, String> {
    let bytes = fs::read(path)
        .map_err(|error| format!("read previous report {}: {error}", path.display()))?;
    let previous: CatalogReport = serde_json::from_slice(&bytes)
        .map_err(|error| format!("parse previous report {}: {error}", path.display()))?;
    if previous.format != REPORT_FORMAT {
        return Err(format!(
            "previous report format {} is incompatible with {REPORT_FORMAT}",
            previous.format
        ));
    }
    let mut old = BTreeMap::new();
    for entry in &previous.entries {
        let key = entry_key(entry);
        if old.contains_key(&key) {
            return Err(format!(
                "previous report contains duplicate definition {key}"
            ));
        }
        old.insert(
            key,
            serde_json::to_vec(entry)
                .map_err(|error| format!("serialize previous catalog entry: {error}"))?,
        );
    }
    let mut new = BTreeMap::new();
    for entry in entries {
        let key = entry_key(entry);
        if new.contains_key(&key) {
            return Err(format!(
                "current catalog contains duplicate definition {key}"
            ));
        }
        new.insert(
            key,
            serde_json::to_vec(entry)
                .map_err(|error| format!("serialize current catalog entry: {error}"))?,
        );
    }
    let mut diff = CatalogDiff {
        previous_format: previous.format,
        registry_changes: Vec::new(),
        added: Vec::new(),
        removed: Vec::new(),
        changed: Vec::new(),
    };
    for (key, value) in &new {
        match old.get(key) {
            None => diff.added.push(key.clone()),
            Some(previous_value) if previous_value != value => diff.changed.push(key.clone()),
            _ => {}
        }
    }
    for key in old.keys() {
        if !new.contains_key(key) {
            diff.removed.push(key.clone());
        }
    }
    for (key, current) in current_registries {
        match previous.counts.by_registry.get(key) {
            Some(old) if old.sha256 != current.sha256 => diff
                .registry_changes
                .push(format!("{key}: {} -> {}", old.sha256, current.sha256)),
            Some(_) => {}
            None => diff
                .registry_changes
                .push(format!("{key}: added {}", current.sha256)),
        }
    }
    for key in previous.counts.by_registry.keys() {
        if !current_registries.contains_key(key) {
            diff.registry_changes.push(format!("{key}: removed"));
        }
    }
    Ok(diff)
}

fn entry_key(entry: &CatalogEntry) -> String {
    format!("{}:{}", entry.role, entry.definition_id)
}

fn render_markdown(report: &CatalogReport) -> String {
    let mut output = String::new();
    output.push_str("# Airbyte connector catalog inventory\n\n");
    output.push_str("This generated catalog describes the public Airbyte OSS and Cloud registries. It does not cover account-private connector definitions and does not imply Runnel can execute connector images. Configuration contracts contain structural fields only; upstream descriptions and raw registry files are not reproduced.\n\n");
    output.push_str("## Provenance and coverage\n\n");
    output.push_str("| Registry | Observed at (UTC) | Sources | Destinations | Bytes | SHA-256 | URL |\n|---|---|---:|---:|---:|---|---|\n");
    for (name, counts) in &report.counts.by_registry {
        output.push_str(&format!(
            "| {} | {} | {} | {} | {} | `{}` | {} |\n",
            name,
            counts.observed_at,
            counts.sources,
            counts.destinations,
            counts.byte_len,
            counts.sha256,
            counts.url
        ));
    }
    output.push_str(&format!(
        "\nThe deduplicated public union contains **{} sources** and **{} destinations**. Dispositions: {}.\n\n",
        report.counts.sources,
        report.counts.destinations,
        map_summary(&report.counts.by_disposition)
    ));
    output.push_str("## Family coverage\n\n| Role and family | Definitions |\n|---|---:|\n");
    for (family, count) in &report.counts.by_family {
        output.push_str(&format!("| {family} | {count} |\n"));
    }
    let manifest_api_sources = report
        .entries
        .iter()
        .filter(|entry| entry.role == "source")
        .filter(|entry| {
            entry
                .variants
                .values()
                .any(|variant| variant.language.as_deref() == Some("manifest-only"))
        })
        .count();
    let relational_sources = family_count(report, "source:source/database_relational");
    let relational_destinations =
        family_count(report, "destination:destination/database_relational");
    let warehouse_destinations = family_count(report, "destination:destination/database_warehouse");
    let cdc_sources = family_count(report, "source:source/database/cdc");
    let file_families = family_count(report, "source:source/files_object_storage")
        + family_count(report, "source:source/files_and_transfer")
        + family_count(report, "destination:destination/files_object_storage")
        + family_count(report, "destination:destination/files_and_transfer");
    let streaming_families = family_count(report, "source:source/stream_messaging")
        + family_count(report, "destination:destination/stream_messaging");
    output.push_str("\n## Adapter roadmap\n\n| Rank | Family increment | Catalog breadth | User value | Rust feasibility and testable contract |\n|---:|---|---:|---|---|\n");
    output.push_str(&format!("| 1 | Declarative HTTP API: REST patterns, then GraphQL and JSON-RPC | {manifest_api_sources} manifest-only sources | High: broadest reusable source family | High: reuse the existing manifest interpreter; each pattern stays gated by the pinned schema and Rust fixtures |\n"));
    output.push_str(&format!("| 2 | Relational database sources and database/warehouse destinations | {} sources; {} relational + {} warehouse destinations | High: covers common operational and analytical stores | Medium: native source protocols differ; schemas provide concrete config contracts and deterministic protocol fixtures |\n", relational_sources, relational_destinations, warehouse_destinations));
    output.push_str(&format!("| 3 | CDC source behavior | {cdc_sources} definitions explicitly expose a CDC/log-based config enum | High for incremental migration; not inferred for every database | Medium-low: requires log-position state, bounded recovery, and source-specific fixture contracts |\n"));
    output.push_str(&format!("| 4 | Files and object storage | {file_families} source/destination definitions | High: common interchange and landing targets | Medium: format, listing, resume, and atomic-publication behavior can be specified and fixture-tested |\n"));
    output.push_str(&format!("| 5 | Streaming and messaging sources/destinations | {streaming_families} definitions | Medium-high: adds continuously produced event families | Medium-low: offsets, acknowledgements, cancellation, and replay need explicit family contracts |\n"));
    output.push_str("| 6 | Vector stores and other catalog families | See family coverage table | Specialized use; rank after broad families | Low until family contracts and deterministic fixtures are defined |\n");
    output.push_str("\nThis rank uses catalog breadth as a proxy for user value; registry counts are not usage measurements. The feasibility and testability judgments are explicit planning estimates. REST, GraphQL, and JSON-RPC do not have authoritative subtype fields in these registry records; name/tag matches are recorded per row and unknowns remain explicit.\n\n");
    if let Some(diff) = &report.diff {
        output.push_str("## Diff from previous normalized baseline\n\n");
        output.push_str(&format!(
            "Previous format: `{}`. Registry baselines changed: {}; added: {}; removed: {}; changed: {}.\n\n",
            diff.previous_format,
            diff.registry_changes.len(),
            diff.added.len(),
            diff.removed.len(),
            diff.changed.len()
        ));
        if !diff.registry_changes.is_empty() {
            output.push_str("### Registry snapshots\n\n");
            for item in &diff.registry_changes {
                output.push_str(&format!("- {item}\n"));
            }
            output.push('\n');
        }
        for (label, values) in [
            ("Added", &diff.added),
            ("Removed", &diff.removed),
            ("Changed", &diff.changed),
        ] {
            if !values.is_empty() {
                output.push_str(&format!("### {label}\n\n"));
                for key in values {
                    output.push_str(&format!("- `{key}`\n"));
                }
                output.push('\n');
            }
        }
        if diff.registry_changes.is_empty()
            && diff.added.is_empty()
            && diff.removed.is_empty()
            && diff.changed.is_empty()
        {
            output.push_str("No normalized entry changes.\n\n");
        }
    }
    output.push_str("## Connector definitions\n\n");
    output.push_str("The JSON file is the complete machine-readable inventory, including every structural configuration field, required flag, enum, credential path, advanced-auth flow, registry variant, evidence, and disposition. This table provides a review index.\n\n");
    output.push_str("| Role | Name | Definition ID | Family | Language | Disposition | Reason code | Evidence |\n|---|---|---|---|---|---|---|---|\n");
    for entry in &report.entries {
        let language = entry
            .variants
            .values()
            .filter_map(|variant| variant.language.as_deref())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
            .join(", ");
        let evidence = entry.evidence.join(", ");
        output.push_str(&format!(
            "| {} | {} | `{}` | {} | {} | {} | `{}` | {} |\n",
            cell(&entry.role),
            cell(&entry.name),
            entry.definition_id,
            cell(&entry.family),
            cell(&language),
            entry.disposition,
            entry.disposition_reason_code,
            cell(&evidence)
        ));
    }
    output
}

fn map_summary(values: &BTreeMap<String, usize>) -> String {
    values
        .iter()
        .map(|(key, value)| format!("{key}: {value}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn family_count(report: &CatalogReport, key: &str) -> usize {
    report
        .counts
        .by_family
        .get(key)
        .copied()
        .unwrap_or_default()
}

fn cell(value: &str) -> String {
    value.replace('|', "\\|").replace(['\n', '\r'], " ")
}

fn write_pair_atomic(
    first: &Path,
    first_bytes: &[u8],
    second: &Path,
    second_bytes: &[u8],
) -> Result<(), String> {
    let first_parent = first.parent().unwrap_or_else(|| Path::new("."));
    let second_parent = second.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(first_parent)
        .map_err(|error| format!("create {}: {error}", first_parent.display()))?;
    fs::create_dir_all(second_parent)
        .map_err(|error| format!("create {}: {error}", second_parent.display()))?;
    let first_stage = sibling_path(first, "stage");
    let second_stage = sibling_path(second, "stage");
    let first_backup = sibling_path(first, "backup");
    let second_backup = sibling_path(second, "backup");
    let stage_result = write_stage(&first_stage, first_bytes)
        .and_then(|_| write_stage(&second_stage, second_bytes));
    if let Err(error) = stage_result {
        let _ = fs::remove_file(first_stage);
        let _ = fs::remove_file(second_stage);
        return Err(error);
    }

    let first_existed = first.exists();
    let second_existed = second.exists();
    if first_existed && let Err(error) = fs::rename(first, &first_backup) {
        let _ = fs::remove_file(first_stage);
        let _ = fs::remove_file(second_stage);
        return Err(format!("backup {}: {error}", first.display()));
    }
    if second_existed && let Err(error) = fs::rename(second, &second_backup) {
        if first_existed {
            let _ = fs::rename(&first_backup, first);
        }
        let _ = fs::remove_file(first_stage);
        let _ = fs::remove_file(second_stage);
        return Err(format!("backup {}: {error}", second.display()));
    }

    let publish_result = fs::rename(&first_stage, first)
        .map_err(|error| format!("publish {}: {error}", first.display()))
        .and_then(|_| {
            fs::rename(&second_stage, second)
                .map_err(|error| format!("publish {}: {error}", second.display()))
        });
    if let Err(error) = publish_result {
        let _ = fs::remove_file(first);
        let _ = fs::remove_file(second);
        if first_existed {
            let _ = fs::rename(&first_backup, first);
        }
        if second_existed {
            let _ = fs::rename(&second_backup, second);
        }
        let _ = fs::remove_file(first_stage);
        let _ = fs::remove_file(second_stage);
        return Err(error);
    }
    if first_existed {
        fs::remove_file(&first_backup)
            .map_err(|error| format!("remove backup {}: {error}", first_backup.display()))?;
    }
    if second_existed {
        fs::remove_file(&second_backup)
            .map_err(|error| format!("remove backup {}: {error}", second_backup.display()))?;
    }
    Ok(())
}

fn write_stage(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file =
        File::create(path).map_err(|error| format!("create {}: {error}", path.display()))?;
    file.write_all(bytes)
        .map_err(|error| format!("write {}: {error}", path.display()))?;
    file.sync_all()
        .map_err(|error| format!("sync {}: {error}", path.display()))
}

fn sibling_path(path: &Path, purpose: &str) -> PathBuf {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("report");
    path.with_file_name(format!(
        ".{name}.{}.{}-{}.tmp",
        purpose,
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ))
}

#[cfg(test)]
#[path = "../tests/unit/report/tests.rs"]
mod tests;
