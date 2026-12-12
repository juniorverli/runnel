use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Parser)]
#[command(name = "runnel-cloud-run-benchmark")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Validate and expand a workload profile into a reproducible trial matrix.
    Plan { workload: PathBuf, output: PathBuf },
    /// Validate raw measurements and produce a cost result (pending without a measured baseline).
    Report {
        workload: PathBuf,
        samples: PathBuf,
        rates: PathBuf,
        #[arg(long)]
        baseline: Option<PathBuf>,
        output: PathBuf,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Grouping {
    PerConnection,
    Grouped,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct WorkloadProfile {
    schema_version: u32,
    region: String,
    #[serde(default = "default_cadence")]
    cadence_default_minutes: u32,
    grouping: Grouping,
    connections: Vec<ConnectionWorkload>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ConnectionWorkload {
    connection_id: String,
    #[serde(default)]
    cadence_minutes: Option<u32>,
    group: String,
}

fn default_cadence() -> u32 {
    15
}

#[derive(Clone, Debug, Serialize)]
struct TrialPlan {
    schema_version: u32,
    workload_sha256: String,
    region: String,
    grouping: Grouping,
    cadence_default_minutes: u32,
    trials: Vec<PlannedTrial>,
}

#[derive(Clone, Debug, Serialize)]
struct PlannedTrial {
    topology: String,
    connection_id: String,
    cadence_minutes: u32,
    group: String,
    concurrent_configurations: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct MeasurementSet {
    schema_version: u32,
    region: String,
    grouping: Grouping,
    samples: Vec<Measurement>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Measurement {
    sample_id: String,
    topology: String,
    connection_id: String,
    group: String,
    concurrency: u32,
    started_at_utc: String,
    startup_ms: u64,
    peak_memory_bytes: u64,
    metrics_export_reference: String,
    startup_observation_count: u32,
    memory_observation_count: u32,
    duration_ms: u64,
    allocated_vcpu: f64,
    allocated_memory_gib: f64,
    billable_vcpu_seconds: f64,
    billable_gib_seconds: f64,
    billed_requests: u64,
    billing_export_reference: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Rates {
    currency: String,
    region: String,
    cost_basis: CostBasis,
    vcpu_second: f64,
    gib_second: f64,
    request: f64,
    shared_gcs_storage_excluded: bool,
    shared_gcs_network_excluded: bool,
    source: String,
    effective_date: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Baseline {
    schema_version: u32,
    workload_sha256: String,
    region: String,
    monthly_execution_cost: f64,
    currency: String,
    cost_basis: CostBasis,
    measured: bool,
    provenance: String,
    shared_gcs_storage_excluded: bool,
    shared_gcs_network_excluded: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum CostBasis {
    List,
    Effective,
}

#[derive(Serialize)]
struct CostResult {
    schema_version: u32,
    status: &'static str,
    comparison: &'static str,
    workload_sha256: String,
    workload: WorkloadProfile,
    region: String,
    grouping: Grouping,
    rates: Rates,
    samples: Vec<Measurement>,
    topology_monthly_cost: BTreeMap<String, f64>,
    baseline: Option<Baseline>,
    baseline_comparison: Option<BTreeMap<String, BaselineComparison>>,
    comparison_provenance: Option<String>,
}

#[derive(Serialize)]
struct BaselineComparison {
    percent_savings: Option<f64>,
    meets_fifty_percent_target: bool,
    baseline_monthly_cost: f64,
    runnel_monthly_cost: f64,
}

fn main() {
    if let Err(error) = run() {
        eprintln!("benchmark error: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Plan { workload, output } => {
            let bytes = fs::read(workload)?;
            let profile: WorkloadProfile = serde_json::from_slice(&bytes)?;
            validate_profile(&profile)?;
            let plan = plan_trials(&bytes, &profile);
            write_json(output, &plan)?;
        }
        Command::Report {
            workload,
            samples,
            rates,
            baseline,
            output,
        } => {
            let workload_bytes = fs::read(workload)?;
            let profile: WorkloadProfile = serde_json::from_slice(&workload_bytes)?;
            validate_profile(&profile)?;
            let workload_sha256 = digest(&workload_bytes);
            let measurements: MeasurementSet = read_json(samples)?;
            let rates: Rates = read_json(rates)?;
            let baseline: Option<Baseline> = baseline.map(read_json).transpose()?;
            let result =
                build_cost_result(profile, measurements, rates, baseline, workload_sha256)?;
            write_json(output, &result)?;
        }
    }
    Ok(())
}

fn build_cost_result(
    profile: WorkloadProfile,
    mut measurements: MeasurementSet,
    rates: Rates,
    baseline: Option<Baseline>,
    workload_sha256: String,
) -> Result<CostResult, String> {
    validate_measurements(&profile, &measurements)?;
    validate_rates(&profile, &rates)?;
    let comparison =
        validate_baseline(baseline.as_ref(), &workload_sha256, &profile.region, &rates)?;
    let costs = monthly_costs(&measurements.samples, &profile, &rates)?;
    let baseline_comparison = baseline.as_ref().map(|base| {
        costs
            .iter()
            .map(|(topology, cost)| {
                let savings = if base.monthly_execution_cost == 0.0 {
                    None
                } else {
                    Some((1.0 - cost / base.monthly_execution_cost) * 100.0)
                };
                (
                    topology.clone(),
                    BaselineComparison {
                        percent_savings: savings,
                        meets_fifty_percent_target: *cost <= base.monthly_execution_cost * 0.5,
                        baseline_monthly_cost: base.monthly_execution_cost,
                        runnel_monthly_cost: *cost,
                    },
                )
            })
            .collect()
    });
    Ok(CostResult {
        schema_version: 1,
        status: "complete",
        comparison,
        workload_sha256,
        region: profile.region.clone(),
        grouping: profile.grouping.clone(),
        workload: profile,
        rates,
        samples: std::mem::take(&mut measurements.samples),
        topology_monthly_cost: costs,
        baseline_comparison,
        comparison_provenance: baseline.as_ref().map(|item| item.provenance.clone()),
        baseline,
    })
}

fn validate_profile(profile: &WorkloadProfile) -> Result<(), String> {
    if profile.schema_version != 1 || profile.region.trim().is_empty() {
        return Err("workload requires schema_version 1 and an explicit region".into());
    }
    if profile.cadence_default_minutes != 15 {
        return Err("normal default cadence must be 15 minutes".into());
    }
    if profile.connections.len() != 20 {
        return Err("workload must contain exactly 20 connection configurations".into());
    }
    let mut ids = BTreeSet::new();
    let mut groups = BTreeSet::new();
    for connection in &profile.connections {
        if connection.connection_id.trim().is_empty()
            || !ids.insert(&connection.connection_id)
            || connection.group.trim().is_empty()
            || connection.cadence_minutes == Some(0)
        {
            return Err("connection IDs must be unique; groups and cadence must be valid".into());
        }
        groups.insert(&connection.group);
    }
    if profile.grouping == Grouping::PerConnection && groups.len() != 20 {
        return Err("per_connection grouping requires 20 distinct group labels".into());
    }
    if profile.grouping == Grouping::Grouped && groups.is_empty() {
        return Err("grouped workload requires a group label".into());
    }
    Ok(())
}

fn plan_trials(bytes: &[u8], profile: &WorkloadProfile) -> TrialPlan {
    let mut trials = Vec::with_capacity(40);
    for topology in ["job", "service"] {
        for connection in &profile.connections {
            let concurrency = profile
                .connections
                .iter()
                .filter(|item| item.group == connection.group)
                .count() as u32;
            trials.push(PlannedTrial {
                topology: topology.into(),
                connection_id: connection.connection_id.clone(),
                cadence_minutes: connection
                    .cadence_minutes
                    .unwrap_or(profile.cadence_default_minutes),
                group: connection.group.clone(),
                concurrent_configurations: concurrency,
            });
        }
    }
    TrialPlan {
        schema_version: 1,
        workload_sha256: digest(bytes),
        region: profile.region.clone(),
        grouping: profile.grouping.clone(),
        cadence_default_minutes: profile.cadence_default_minutes,
        trials,
    }
}

fn validate_measurements(profile: &WorkloadProfile, set: &MeasurementSet) -> Result<(), String> {
    if set.schema_version != 1 || set.region != profile.region || set.grouping != profile.grouping {
        return Err(
            "measurement metadata must match the workload schema, region, and grouping".into(),
        );
    }
    if set.samples.is_empty() {
        return Err("measurement set is empty".into());
    }
    let expected: BTreeSet<_> = profile
        .connections
        .iter()
        .flat_map(|connection| {
            ["job", "service"]
                .into_iter()
                .map(move |topology| (topology, connection.connection_id.as_str()))
        })
        .collect();
    let mut seen = BTreeSet::new();
    let mut sample_ids = BTreeSet::new();
    for sample in &set.samples {
        let key = (sample.topology.as_str(), sample.connection_id.as_str());
        let Some(connection) = profile
            .connections
            .iter()
            .find(|c| c.connection_id == sample.connection_id)
        else {
            return Err(format!("unknown connection in sample {}", sample.sample_id));
        };
        if !expected.contains(&key)
            || !sample_ids.insert(&sample.sample_id)
            || sample.sample_id.trim().is_empty()
            || !["job", "service"].contains(&sample.topology.as_str())
            || sample.group != connection.group
            || sample.concurrency
                != profile
                    .connections
                    .iter()
                    .filter(|item| item.group == connection.group)
                    .count() as u32
            || sample.started_at_utc.trim().is_empty()
            || chrono::DateTime::parse_from_rfc3339(&sample.started_at_utc)
                .map(|timestamp| timestamp.offset().local_minus_utc() != 0)
                .unwrap_or(true)
            || sample.startup_ms == 0
            || sample.peak_memory_bytes == 0
            || sample.metrics_export_reference.trim().is_empty()
            || sample.startup_observation_count == 0
            || sample.memory_observation_count == 0
            || sample.duration_ms < sample.startup_ms
            || !sample.allocated_vcpu.is_finite()
            || sample.allocated_vcpu <= 0.0
            || !sample.allocated_memory_gib.is_finite()
            || sample.allocated_memory_gib <= 0.0
            || !sample.billable_vcpu_seconds.is_finite()
            || sample.billable_vcpu_seconds < 0.0
            || !sample.billable_gib_seconds.is_finite()
            || sample.billable_gib_seconds < 0.0
            || (sample.billable_vcpu_seconds == 0.0
                && sample.billable_gib_seconds == 0.0
                && sample.billed_requests == 0)
            || (sample.topology == "job" && sample.billed_requests != 0)
            || (sample.topology == "service" && sample.billed_requests != 1)
            || sample.billing_export_reference.trim().is_empty()
        {
            return Err(format!(
                "incomplete or duplicate measurement {}",
                sample.sample_id
            ));
        }
        seen.insert(key);
    }
    if seen != expected {
        return Err("both topologies require one complete measurement for every connection".into());
    }
    for topology in ["job", "service"] {
        let samples: Vec<_> = set
            .samples
            .iter()
            .filter(|sample| sample.topology == topology)
            .collect();
        if interval_peak(&samples)? != 20 {
            return Err(format!(
                "{topology} measurements must prove all 20 configurations overlapped"
            ));
        }
        let mut by_group = BTreeMap::<&str, Vec<&Measurement>>::new();
        for sample in samples {
            by_group.entry(&sample.group).or_default().push(sample);
        }
        for (group, members) in by_group {
            let observed = interval_peak(&members)?;
            if members.iter().any(|sample| sample.concurrency != observed) {
                return Err(format!(
                    "{topology} group {group} concurrency does not match overlapping samples"
                ));
            }
        }
    }
    Ok(())
}

fn interval_peak(samples: &[&Measurement]) -> Result<u32, String> {
    let mut events = Vec::<(i128, i8)>::with_capacity(samples.len() * 2);
    for sample in samples {
        let started = chrono::DateTime::parse_from_rfc3339(&sample.started_at_utc)
            .map_err(|_| format!("invalid timestamp in sample {}", sample.sample_id))?
            .timestamp_nanos_opt()
            .ok_or_else(|| format!("timestamp out of range in sample {}", sample.sample_id))?
            as i128;
        let ended = started
            .checked_add(i128::from(sample.duration_ms) * 1_000_000)
            .ok_or_else(|| format!("duration out of range in sample {}", sample.sample_id))?;
        events.push((started, 1));
        events.push((ended, -1));
    }
    events.sort_unstable_by_key(|(time, delta)| (*time, *delta));
    let mut active = 0i32;
    let mut peak = 0i32;
    for (_, delta) in events {
        active += i32::from(delta);
        peak = peak.max(active);
    }
    u32::try_from(peak).map_err(|_| "invalid concurrency interval set".into())
}

fn validate_rates(profile: &WorkloadProfile, rates: &Rates) -> Result<(), String> {
    if rates.region != profile.region
        || rates.currency.trim().is_empty()
        || rates.source.trim().is_empty()
        || rates.effective_date.trim().is_empty()
        || !rates.shared_gcs_storage_excluded
        || !rates.shared_gcs_network_excluded
        || [rates.vcpu_second, rates.gib_second, rates.request]
            .iter()
            .any(|v| !v.is_finite() || *v < 0.0)
    {
        return Err("rates require matching region, dated provenance, valid prices, and both shared GCS exclusions".into());
    }
    Ok(())
}

fn validate_baseline(
    baseline: Option<&Baseline>,
    fingerprint: &str,
    region: &str,
    rates: &Rates,
) -> Result<&'static str, String> {
    let Some(base) = baseline else {
        return Ok("pending");
    };
    if base.schema_version != 1
        || !base.measured
        || base.workload_sha256 != fingerprint
        || base.region != region
        || base.currency != rates.currency
        || base.cost_basis != rates.cost_basis
        || !base.shared_gcs_storage_excluded
        || !base.shared_gcs_network_excluded
        || base.provenance.trim().is_empty()
        || !base.monthly_execution_cost.is_finite()
        || base.monthly_execution_cost < 0.0
    {
        return Err("baseline must be measured, provenance-backed, equivalent, and exclude shared GCS costs".into());
    }
    Ok("compared")
}

fn monthly_costs(
    samples: &[Measurement],
    profile: &WorkloadProfile,
    rates: &Rates,
) -> Result<BTreeMap<String, f64>, String> {
    let mut execution_costs = BTreeMap::<(String, String), Vec<f64>>::new();
    for sample in samples {
        let connection = profile
            .connections
            .iter()
            .find(|item| item.connection_id == sample.connection_id)
            .unwrap();
        let cost = sample.billable_vcpu_seconds * rates.vcpu_second
            + sample.billable_gib_seconds * rates.gib_second
            + sample.billed_requests as f64 * rates.request;
        if !cost.is_finite() {
            return Err("measurement cost overflow".into());
        }
        execution_costs
            .entry((sample.topology.clone(), connection.connection_id.clone()))
            .or_default()
            .push(cost);
    }
    let mut sums = BTreeMap::<String, f64>::new();
    for ((topology, connection_id), costs) in execution_costs {
        let connection = profile
            .connections
            .iter()
            .find(|item| item.connection_id == connection_id)
            .unwrap();
        let cadence = f64::from(
            connection
                .cadence_minutes
                .unwrap_or(profile.cadence_default_minutes),
        );
        let executions_per_month = 30.4375 * 24.0 * 60.0 / cadence;
        let mean_cost = costs.iter().sum::<f64>() / costs.len() as f64;
        let monthly_cost = mean_cost * executions_per_month;
        let sum = sums.entry(topology).or_default();
        *sum += monthly_cost;
        if !monthly_cost.is_finite() || !sum.is_finite() {
            return Err("monthly cost overflow".into());
        }
    }
    Ok(sums)
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn read_json<T: for<'de> Deserialize<'de>>(path: PathBuf) -> Result<T, Box<dyn std::error::Error>> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn write_json(path: PathBuf, value: &impl Serialize) -> Result<(), Box<dyn std::error::Error>> {
    fs::write(path, serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
