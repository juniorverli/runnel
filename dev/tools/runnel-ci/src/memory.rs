use crate::postman::exact_harness;
use crate::support::{Result, write_json};
use regex::Regex;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path, sync::LazyLock};

const MIB: u64 = 1024 * 1024;
const SCALE: u64 = 4;
static FIELDS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(\w+)=(\S+)").unwrap());
#[derive(Clone, Debug)]
pub struct Workload {
    pub name: String,
    pub scaled: bool,
    pub outcome: String,
    pub process: String,
}
pub fn workloads(table: &str) -> Result<Vec<Workload>> {
    let mut result = Vec::new();
    for (index, line) in table.lines().enumerate() {
        if line.trim().is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<_> = line.split('\t').collect();
        if parts.len() != 4
            || !matches!(parts[1], "single" | "scaled")
            || !matches!(parts[2], "extracted" | "refused")
            || !matches!(parts[3], "test-binary" | "production-binary")
            || !parts[0].starts_with("gate_")
            || !parts[0]
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            || result.iter().any(|w: &Workload| w.name == parts[0])
            || (parts[1] == "scaled" && parts[2] != "extracted")
        {
            return Err(format!("invalid/duplicate workload row {}", index + 1));
        }
        result.push(Workload {
            name: parts[0].into(),
            scaled: parts[1] == "scaled",
            outcome: parts[2].into(),
            process: parts[3].into(),
        });
    }
    if result.is_empty() {
        return Err("workload table is empty".into());
    }
    Ok(result)
}
fn fields(line: &str) -> BTreeMap<String, String> {
    FIELDS
        .captures_iter(line)
        .map(|c| (c[1].into(), c[2].into()))
        .collect()
}
fn number(fields: &BTreeMap<String, String>, name: &str) -> Option<u64> {
    fields
        .get(name)
        .filter(|v| !v.is_empty() && v.bytes().all(|c| c.is_ascii_digit()))
        .and_then(|v| v.parse().ok())
}
fn last_fields(log: &str, prefix: &str) -> Option<BTreeMap<String, String>> {
    log.lines()
        .rev()
        .find(|line| line.starts_with(prefix))
        .map(fields)
}
fn opt_number(value: Option<u64>) -> Value {
    value.map_or(Value::Null, Value::from)
}

pub fn judge(evidence: &Path, workload: &Workload, pages: u64, limit: u64, margin: u64) -> Value {
    let stem = evidence.join(format!("{}-{pages}", workload.name));
    let mut record =
        json!({"workload":workload.name,"pages":pages,"limit_mib":limit,"margin_mib":margin});
    let mut failures = Vec::<String>::new();
    let (Ok(log), Ok(docker)) = (
        fs::read(stem.with_extension("log")),
        fs::read_to_string(stem.with_extension("docker")),
    ) else {
        record["failures"] = json!(["no evidence: the workload was not run"]);
        record["passed"] = json!(false);
        return record;
    };
    let log = String::from_utf8_lossy(&log);
    let docker = fields(&docker);
    let cgroup_line = last_fields(&log, "gate-cgroup ");
    let result_line = last_fields(&log, "gate-result ");
    let cgroup = cgroup_line.clone().unwrap_or_default();
    let result = result_line.clone().unwrap_or_default();
    if docker.get("oom_killed").map(String::as_str) != Some("false") {
        failures.push("the container was OOM-killed".into());
    }
    if docker.get("exit_code").map(String::as_str) != Some("0") {
        failures.push(format!(
            "exit status {}",
            docker.get("exit_code").map_or("None", String::as_str)
        ));
    }
    if !exact_harness(&log) {
        failures.push("the test did not report exactly one passed test".into());
    }
    if result_line.is_none() {
        failures.push("no gate-result line: the workload did not finish its assertions".into());
    }
    if cgroup_line.is_none() {
        failures.push("no cgroup record: the process was killed before it could be read".into());
    } else {
        for event in ["oom", "oom_kill"] {
            match number(&cgroup, &format!("events_{event}")) {
                None => failures.push(format!("cgroup record has no {event} count")),
                Some(0) => (),
                _ => failures.push(format!("cgroup recorded {event} events")),
            }
        }
        if number(&cgroup, "max_bytes") != Some(limit * MIB) {
            failures.push("the container did not run under the requested limit".into());
        }
        match number(&cgroup, "peak_bytes") {
            None => {
                failures.push("memory.peak unavailable (cgroup v2, kernel 5.19 or later)".into())
            }
            Some(peak) => {
                record["cgroup_peak_mib"] =
                    json!((peak as f64 / MIB as f64 * 10.0).round_ties_even() / 10.0);
                record["over_margin"] = json!(peak > margin * MIB);
                if peak > margin * MIB {
                    failures.push(format!(
                        "cgroup peak {:.0} MiB is over the {margin} MiB margin",
                        peak as f64 / MIB as f64
                    ));
                }
            }
        }
    }
    for key in ["records", "heap_peak_bytes", "process_peak_rss_kib"] {
        record[key] = opt_number(number(&result, key));
    }
    record["cgroup_events_max"] = opt_number(number(&cgroup, "events_max"));
    record["process"] = json!(workload.process);
    record["expected_outcome"] = json!(workload.outcome);
    record["outcome"] = result.get("outcome").map_or(Value::Null, |v| json!(v));
    if result_line.is_some() && result.get("outcome") != Some(&workload.outcome) {
        failures.push(format!(
            "the workload ended {}, the table expects {}",
            result.get("outcome").map_or("None", String::as_str),
            workload.outcome
        ));
    }
    // These are required evidence, not optional measurements: malformed/missing values fail closed.
    // Legacy Python could pass missing record counts in single workloads; this is intentional hardening.
    if result_line.is_some() {
        for key in ["records", "heap_peak_bytes", "process_peak_rss_kib"] {
            if number(&result, key).is_none() {
                failures.push(format!("gate-result has no valid {key}"));
            }
        }
    }
    if matches!(
        workload.name.as_str(),
        "gate_repartition_avro" | "gate_repartition_parquet"
    ) {
        for key in [
            "input_bytes",
            "input_files",
            "output_bytes",
            "output_files",
            "writer_batch_records",
            "writer_batch_bytes",
            "elapsed_us",
            "verification_us",
            "rewrite_elapsed_us",
            "records_per_second",
            "decoder_estimate_peak_bytes",
            "writer_estimate_peak_bytes",
        ] {
            let value = number(&result, key);
            record[key] = opt_number(value);
            if value.is_none() || (key != "verification_us" && value == Some(0)) {
                failures.push(format!("gate-result has no valid {key}"));
            }
        }
    }
    record["estimate"] = Value::Object(
        result
            .keys()
            .filter_map(|key| {
                key.strip_prefix("estimate_")
                    .map(|name| (name.into(), opt_number(number(&result, key))))
            })
            .collect(),
    );
    record["passed"] = json!(failures.is_empty());
    record["failures"] = json!(failures);
    record
}

pub fn verify(
    evidence: &Path,
    limit: u64,
    margin: Option<u64>,
    pages: u64,
    table: &str,
) -> Result<bool> {
    let margin = margin.unwrap_or(match limit {
        512 => 350,
        1024 => 700,
        _ => limit.saturating_mul(68) / 100,
    });
    if limit == 0
        || pages == 0
        || margin == 0
        || margin >= limit
        || limit > u64::MAX / MIB
        || pages > u64::MAX / SCALE
    {
        return Err("invalid memory arguments: --limit-mib and --pages must be positive; margin must be positive and leave headroom under the limit; values must not overflow".into());
    }
    let workloads = workloads(table)?;
    let mut runs = Vec::new();
    let mut scaling_failures = Vec::new();
    for workload in workloads.iter().filter(|w| w.scaled) {
        let small = judge(evidence, workload, pages, limit, margin);
        let large = judge(evidence, workload, pages * SCALE, limit, margin);
        let name = &workload.name;
        match (
            small["process_peak_rss_kib"].as_u64(),
            large["process_peak_rss_kib"].as_u64(),
        ) {
            (Some(a), Some(b)) => {
                if u128::from(b) > u128::from(a) * 125 / 100 + 16 * 1024 {
                    scaling_failures.push(format!("{name}: resident set grew from {a} KiB to {b} KiB while its input grew 4x: a streaming path is buffering the run"));
                }
            }
            _ => scaling_failures.push(format!(
                "{name}: no resident-set figure to compare across scales"
            )),
        }
        if let (Some(a), Some(b)) = (
            small["cgroup_peak_mib"].as_f64(),
            large["cgroup_peak_mib"].as_f64(),
        ) && b > a * 1.25 + 32.0
        {
            scaling_failures.push(format!(
                "{name}: cgroup peak grew from {a:.1} MiB to {b:.1} MiB while its input grew 4x"
            ));
        }
        if let Some(a) = small["records"].as_u64()
            && large["records"].as_u64().map(u128::from) != Some(u128::from(a) * 4)
        {
            scaling_failures.push(format!(
                "{name}: {} records at 4x the pages, not 4 times the {a} of the 1x run",
                large["records"]
            ));
        }
        runs.extend([small, large]);
    }
    for workload in workloads.iter().filter(|w| !w.scaled) {
        runs.push(judge(evidence, workload, pages, limit, margin));
    }
    let passed = runs.iter().all(|r| r["passed"] == true) && scaling_failures.is_empty();
    println!(
        "cgroup limit {limit} MiB, margin {margin} MiB, {pages} pages (streaming also at {})",
        pages * SCALE
    );
    for r in &runs {
        let note = if r["passed"] == true && r["expected_outcome"] == "refused" {
            " (a correct early refusal, not an extraction)"
        } else {
            ""
        };
        let failures: Vec<_> = r["failures"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        println!(
            "{:<32} pages={:<4} {:<9} records={} cgroup={} MiB rss={} KiB {}{}",
            r["workload"].as_str().unwrap(),
            r["pages"],
            r["outcome"].as_str().unwrap_or("none"),
            r["records"],
            r["cgroup_peak_mib"],
            r["process_peak_rss_kib"],
            if r["passed"] == true {
                "ok".into()
            } else {
                format!("FAIL: {}", failures.join("; "))
            },
            note
        );
    }
    for failure in &scaling_failures {
        println!("FAIL: {failure}");
    }
    let refusals: Vec<_> = runs
        .iter()
        .filter(|r| r["outcome"] == "refused")
        .map(|r| r["workload"].clone())
        .collect();
    let summary = json!({"limit_mib":limit,"margin_mib":margin,"pages":pages,"passed":passed,"refusals_not_counted_as_extractions":refusals,"scaling_failures":scaling_failures,"runs":runs});
    fs::create_dir_all(evidence).map_err(|e| e.to_string())?;
    write_json(&evidence.join("summary.json"), &summary)?;
    if passed {
        println!("memory gate passed at {limit} MiB");
    } else {
        eprintln!("memory gate FAILED at {limit} MiB");
    }
    Ok(passed)
}
