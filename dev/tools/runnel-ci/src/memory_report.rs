//! Release numbers page from memory-gate evidence (`summary.json`). `render` is pure: no clock, no
//! environment and no I/O, so the same evidence always renders the same markdown. `from_files` and
//! `binary_size` read only the paths they are given.
use crate::support::{Result, json};
use serde_json::Value;
use std::{collections::BTreeMap, path::PathBuf};

const PRODUCTION: &str = "production-binary";
const NFR9_LINE: &str = "NFR-9 (prd.md) requires the production-binary row `gate_cli_run_gcs` at 512 MiB to stay below 409 MiB (80%). The gate margin is 350 MiB (68%).";

struct Summary {
    limit: u64,
    margin: u64,
    passed: bool,
    scaling_failures: Vec<String>,
    runs: Vec<Run>,
}

struct Run {
    workload: String,
    pages: u64,
    passed: bool,
    failures: Vec<String>,
    process: Option<String>,
    outcome: Option<String>,
    cgroup_peak_mib: Option<f64>,
    rss_kib: Option<u64>,
    records: Option<u64>,
}

/// Reads the named `summary.json` files and `arch=path` binaries, then renders the page.
pub fn from_files(
    evidence: &[PathBuf],
    binary: &[String],
    release: &str,
    run_url: &str,
) -> Result<String> {
    let summaries = evidence
        .iter()
        .map(|path| json(path))
        .collect::<Result<Vec<_>>>()?;
    let sizes = binary
        .iter()
        .map(|spec| binary_size(spec))
        .collect::<Result<Vec<_>>>()?;
    render(&summaries, &sizes, release, run_url)
}

/// Parses an `arch=path` spec and reads that file's size with `fs::metadata`.
pub fn binary_size(spec: &str) -> Result<(String, u64)> {
    let (arch, path) = spec.split_once('=').ok_or("--binary must be arch=path")?;
    let bytes = std::fs::metadata(path)
        .map_err(|e| format!("{path}: {e}"))?
        .len();
    Ok((arch.to_string(), bytes))
}

fn field<'a>(value: &'a Value, key: &str) -> Result<&'a Value> {
    value
        .get(key)
        .ok_or_else(|| format!("summary field `{key}` is missing"))
}

fn number(value: &Value, key: &str) -> Result<u64> {
    field(value, key)?
        .as_u64()
        .ok_or_else(|| format!("summary field `{key}` is not a whole number"))
}

fn flag(value: &Value, key: &str) -> Result<bool> {
    field(value, key)?
        .as_bool()
        .ok_or_else(|| format!("summary field `{key}` is not true or false"))
}

fn text(value: &Value, key: &str) -> Result<String> {
    field(value, key)?
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("summary field `{key}` is not text"))
}

fn texts(value: &Value, key: &str) -> Result<Vec<String>> {
    field(value, key)?
        .as_array()
        .ok_or_else(|| format!("summary field `{key}` is not a list"))?
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("summary field `{key}` has an entry that is not text"))
        })
        .collect()
}

// A failed run may hold null measurements (no evidence, or no result line). A present value of the
// wrong type is an error on every run.
fn measured<T>(value: &Value, key: &str, read: impl Fn(&Value) -> Option<T>) -> Result<Option<T>> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(found) => read(found)
            .map(Some)
            .ok_or_else(|| format!("summary field `{key}` has the wrong type")),
    }
}

impl Run {
    fn parse(value: &Value) -> Result<Self> {
        let run = Run {
            workload: text(value, "workload")?,
            pages: number(value, "pages")?,
            passed: flag(value, "passed")?,
            failures: texts(value, "failures")?,
            process: measured(value, "process", |v| v.as_str().map(str::to_owned))?,
            outcome: measured(value, "outcome", |v| v.as_str().map(str::to_owned))?,
            cgroup_peak_mib: measured(value, "cgroup_peak_mib", Value::as_f64)?,
            rss_kib: measured(value, "process_peak_rss_kib", Value::as_u64)?,
            records: measured(value, "records", Value::as_u64)?,
        };
        if run.passed {
            let missing = [
                ("process", run.process.is_none()),
                ("outcome", run.outcome.is_none()),
                ("cgroup_peak_mib", run.cgroup_peak_mib.is_none()),
                ("process_peak_rss_kib", run.rss_kib.is_none()),
                ("records", run.records.is_none()),
            ];
            if let Some((name, _)) = missing.iter().find(|(_, absent)| *absent) {
                return Err(format!(
                    "passed run {} has no `{name}`: the evidence is incomplete",
                    run.workload
                ));
            }
        }
        Ok(run)
    }

    fn sort_key(&self) -> (&str, u64) {
        (self.workload.as_str(), self.pages)
    }
}

impl Summary {
    fn parse(value: &Value) -> Result<Self> {
        let limit = number(value, "limit_mib")?;
        if limit == 0 {
            return Err("summary field `limit_mib` must be positive".into());
        }
        let runs = field(value, "runs")?
            .as_array()
            .ok_or("summary field `runs` is not a list")?
            .iter()
            .map(Run::parse)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            limit,
            margin: number(value, "margin_mib")?,
            passed: flag(value, "passed")?,
            scaling_failures: texts(value, "scaling_failures")?,
            runs,
        })
    }

    fn outcome_count(&self, outcome: &str) -> usize {
        self.runs
            .iter()
            .filter(|run| run.outcome.as_deref() == Some(outcome))
            .count()
    }
}

/// Renders the release numbers page. `summaries` are the parsed `summary.json` values, in any
/// order; `binary_bytes` are `(arch, bytes)` pairs; `release` and `run_url` are printed verbatim.
pub fn render(
    summaries: &[Value],
    binary_bytes: &[(String, u64)],
    release: &str,
    run_url: &str,
) -> Result<String> {
    if release.trim().is_empty() || run_url.trim().is_empty() {
        return Err("release and run URL must not be empty".into());
    }
    if summaries.is_empty() {
        return Err("at least one summary.json is required".into());
    }
    let mut summaries = summaries
        .iter()
        .map(Summary::parse)
        .collect::<Result<Vec<_>>>()?;
    summaries.sort_by_key(|s| (s.limit, s.margin));
    let mut binaries = binary_bytes.to_vec();
    binaries.sort();
    let suffix = if summaries.iter().all(|s| s.passed) {
        ""
    } else {
        " (FAILED)"
    };
    let mut blocks = vec![
        format!("## {release}{suffix}"),
        format!("Run: {run_url}"),
        summary_table(&summaries),
    ];
    for summary in &summaries {
        blocks.extend(limit_section(summary));
    }
    blocks.push(binary_table(&binaries));
    Ok(format!("{}\n", blocks.join("\n\n")))
}

fn table(header: &[&str], numeric: &[bool], rows: &[Vec<String>]) -> String {
    let line = |cells: Vec<String>| format!("| {} |", cells.join(" | "));
    let rule: Vec<String> = numeric
        .iter()
        .map(|&right| {
            if right {
                "---:".to_string()
            } else {
                "---".to_string()
            }
        })
        .collect();
    let mut lines = vec![
        line(header.iter().map(|h| (*h).to_string()).collect()),
        line(rule),
    ];
    lines.extend(rows.iter().map(|row| line(row.clone())));
    lines.join("\n")
}

fn yes_no(flag: bool) -> String {
    String::from(if flag { "yes" } else { "no" })
}

fn summary_table(summaries: &[Summary]) -> String {
    let rows: Vec<Vec<String>> = summaries
        .iter()
        .map(|s| {
            vec![
                format!("{} MiB", s.limit),
                format!("{} MiB", s.margin),
                yes_no(s.passed),
                s.outcome_count("extracted").to_string(),
                s.outcome_count("refused").to_string(),
            ]
        })
        .collect();
    let header = ["Limit", "Margin", "Passed", "Extractions", "Refusals"];
    format!(
        "### Summary\n\n{}",
        table(&header, &[false, false, false, true, true], &rows)
    )
}

fn limit_section(s: &Summary) -> Vec<String> {
    let mut production: Vec<&Run> = s
        .runs
        .iter()
        .filter(|run| run.process.as_deref() == Some(PRODUCTION))
        .collect();
    production.sort_by(|a, b| a.sort_key().cmp(&b.sort_key()));
    let production_block = if production.is_empty() {
        "No production-binary rows at this limit.".to_string()
    } else {
        let rows: Vec<Vec<String>> = production
            .iter()
            .map(|run| {
                vec![
                    run.workload.clone(),
                    run.pages.to_string(),
                    run.cgroup_peak_mib
                        .map_or("n/a".to_string(), |peak| format!("{peak:.1}")),
                    run.rss_kib.map_or("n/a".to_string(), |kib| {
                        format!("{:.1}", kib as f64 / 1024.0)
                    }),
                    run.records.map_or("n/a".to_string(), |r| r.to_string()),
                ]
            })
            .collect();
        let header = [
            "Workload",
            "Pages",
            "cgroup peak (MiB)",
            "child RSS (MiB)",
            "Records",
        ];
        table(&header, &[false, true, true, true, true], &rows)
    };

    // The worst share of each workload across its runs (1x and 4x for scaled rows).
    let mut worst: BTreeMap<&str, Option<f64>> = BTreeMap::new();
    for run in &s.runs {
        let entry = worst.entry(run.workload.as_str()).or_insert(None);
        if let Some(peak) = run.cgroup_peak_mib {
            let share = peak / s.limit as f64 * 100.0;
            let current = *entry;
            *entry = Some(current.map_or(share, |w| w.max(share)));
        }
    }
    let share_rows: Vec<Vec<String>> = worst
        .iter()
        .map(|(workload, share)| {
            vec![
                (*workload).to_string(),
                share.map_or("n/a".to_string(), |v| format!("{v:.1}%")),
            ]
        })
        .collect();
    let share_block = table(
        &["Workload", "Worst cgroup peak (% of limit)"],
        &[false, true],
        &share_rows,
    );

    let mut failed: Vec<&Run> = s.runs.iter().filter(|run| !run.passed).collect();
    failed.sort_by(|a, b| a.sort_key().cmp(&b.sort_key()));
    let mut failure_lines: Vec<String> = failed
        .iter()
        .map(|run| {
            let reason = if run.failures.is_empty() {
                "failed without a recorded reason".to_string()
            } else {
                run.failures.join("; ")
            };
            format!("- {}, {} pages: {reason}", run.workload, run.pages)
        })
        .collect();
    failure_lines.extend(s.scaling_failures.iter().map(|f| format!("- {f}")));
    let failures_block = if failure_lines.is_empty() {
        "None.".to_string()
    } else {
        failure_lines.join("\n")
    };

    vec![
        format!("### {} MiB", s.limit),
        format!("#### Production binary\n\n{production_block}"),
        format!("#### Worst cgroup peak share\n\n{share_block}\n\n{NFR9_LINE}"),
        format!("#### Failures\n\n{failures_block}"),
    ]
}

fn binary_table(binaries: &[(String, u64)]) -> String {
    if binaries.is_empty() {
        return "### Binary size\n\nNo binary sizes supplied.".to_string();
    }
    let rows: Vec<Vec<String>> = binaries
        .iter()
        .map(|(arch, bytes)| vec![arch.clone(), bytes.to_string()])
        .collect();
    format!(
        "### Binary size\n\n{}",
        table(&["Arch", "Bytes"], &[false, true], &rows)
    )
}
