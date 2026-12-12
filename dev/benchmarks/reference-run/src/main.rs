use std::{fs::File, io::Read, path::PathBuf, process};

use apache_avro::{Reader, types::Value};
use clap::Parser;
use serde::Serialize;

const MAX_RECORDS: usize = 1;

#[derive(Parser)]
#[command(
    name = "runnel-reference-reconcile",
    about = "Compare the timestamp IDs in two Open Exchange Rates Avro outputs"
)]
struct Args {
    #[arg(long)]
    full_refresh: PathBuf,
    #[arg(long)]
    incremental: PathBuf,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
struct Reconciliation {
    stable_key: &'static str,
    full_refresh_count: usize,
    incremental_count: usize,
    full_refresh_ids: Vec<i64>,
    incremental_ids: Vec<i64>,
    exact_match: bool,
}

fn read_timestamps(reader: impl Read) -> Result<Vec<i64>, &'static str> {
    let reader = Reader::new(reader).map_err(|_| "avro_invalid")?;
    let mut timestamps = Vec::new();
    for record in reader {
        if timestamps.len() == MAX_RECORDS {
            return Err("unexpected_record_count");
        }
        let record = record.map_err(|_| "avro_invalid")?;
        let Value::Record(fields) = record else {
            return Err("record_shape_invalid");
        };
        let timestamp = fields
            .iter()
            .find(|(name, _)| name == "timestamp")
            .and_then(|(_, value)| match value {
                Value::Long(value) => Some(*value),
                Value::Int(value) => Some(i64::from(*value)),
                Value::Union(_, value) => match value.as_ref() {
                    Value::Long(value) => Some(*value),
                    Value::Int(value) => Some(i64::from(*value)),
                    _ => None,
                },
                _ => None,
            })
            .ok_or("timestamp_missing_or_invalid")?;
        timestamps.push(timestamp);
    }
    timestamps.sort_unstable();
    Ok(timestamps)
}

fn reconcile(
    full_refresh: impl Read,
    incremental: impl Read,
) -> Result<Reconciliation, &'static str> {
    let full_refresh_ids = read_timestamps(full_refresh)?;
    let incremental_ids = read_timestamps(incremental)?;
    Ok(Reconciliation {
        stable_key: "timestamp",
        full_refresh_count: full_refresh_ids.len(),
        incremental_count: incremental_ids.len(),
        exact_match: full_refresh_ids == incremental_ids,
        full_refresh_ids,
        incremental_ids,
    })
}

fn run(args: Args) -> Result<Reconciliation, &'static str> {
    let full_refresh = File::open(args.full_refresh).map_err(|_| "full_refresh_unavailable")?;
    let incremental = File::open(args.incremental).map_err(|_| "incremental_unavailable")?;
    reconcile(full_refresh, incremental)
}

fn main() {
    let report = match run(Args::parse()) {
        Ok(report) => report,
        Err(code) => {
            eprintln!("reconciliation failed: {code}");
            process::exit(2);
        }
    };
    println!(
        "{}",
        serde_json::to_string(&report).expect("report serializes")
    );
    if !report.exact_match {
        process::exit(1);
    }
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
