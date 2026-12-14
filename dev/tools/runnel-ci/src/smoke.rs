//! Helpers for the opt-in smoke script. Only owned_tables invokes a provider CLI,
//! read-only; preflight and all mutations remain in the gated shell script.
use crate::support::{Result, read, write_json};
use regex::Regex;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, OpenOptions},
    io::{Read, Write},
    net::TcpListener,
    path::Path,
    process::Command,
    sync::Arc,
    time::Duration,
};

pub fn evidence(rows: &Path, output: &Path, owner: &str, scenarios: &str) -> Result<()> {
    let mut rows: Vec<Value> = read(rows)?
        .lines()
        .map(|line| serde_json::from_str(line).map_err(|e| e.to_string()))
        .collect::<Result<_>>()?;
    for name in scenarios.split_whitespace() {
        if !rows.iter().any(|row| row["scenario"] == name) {
            rows.push(json!({"scenario":name,"status":"not-run","detail":"the run stopped before this scenario"}));
        }
    }
    let complete = rows.iter().all(|row| {
        row["status"] == "passed" || (row["scenario"] == "cleanup" && row["status"] == "skipped")
    });
    write_json(
        output,
        &json!({"owner":owner,"provider":"gcs+bigquery","complete":complete,"scenarios":rows}),
    )
}
fn bq(project: &str, location: &str, args: &[&str]) -> Result<Value> {
    let output = Command::new("bq")
        .args([
            format!("--project_id={project}"),
            format!("--location={location}"),
        ])
        .args(args)
        .output()
        .map_err(|e| format!("could not run bq: {e}"))?;
    if !output.status.success() {
        return Err("could not establish smoke-owned tables: bq read failed".into());
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|_| "could not establish smoke-owned tables: invalid bq JSON".into())
}
pub fn ownership_label(bucket: &str, pipeline: &str) -> String {
    hex::encode(Sha256::digest(
        format!("runnel-bigquery-pipeline-v2\n{bucket}\n{pipeline}").as_bytes(),
    ))[..32]
        .to_string()
}
pub fn owned_tables(
    project: &str,
    dataset: &str,
    location: &str,
    prefix: &str,
    bucket: &str,
    owner: &str,
    selection: &str,
) -> Result<BTreeSet<String>> {
    if !matches!(selection, "all" | "targets") {
        return Err("selection must be all or targets".into());
    }
    let listing = bq(
        project,
        location,
        &[
            "ls",
            "--format=json",
            "--max_results=1000",
            &format!("{project}:{dataset}"),
        ],
    )?;
    let tables = listing.as_array().filter(|rows| rows.len() < 1000).ok_or("could not establish smoke-owned tables: listing malformed or reached the 1000-table discovery cap")?;
    let labels = [
        ownership_label(bucket, &format!("{owner}-bq")),
        ownership_label(bucket, &format!("{owner}-iam")),
    ];
    let valid_table = Regex::new(r"^[A-Za-z0-9_-]+$").unwrap();
    let stage = Regex::new(r"^stage_[0-9a-f]{32}$").unwrap();
    let mut owned = BTreeSet::new();
    for item in tables {
        let reference = &item["tableReference"];
        let table = reference["tableId"]
            .as_str()
            .filter(|t| valid_table.is_match(t))
            .ok_or("could not establish smoke-owned tables: invalid table identity")?;
        if reference["projectId"] != project || reference["datasetId"] != dataset {
            return Err(
                "could not establish smoke-owned tables: unexpected project/dataset identity"
                    .into(),
            );
        }
        if table.starts_with(&format!("{prefix}_")) {
            owned.insert(table.into());
        } else if selection != "targets" && stage.is_match(table) {
            let metadata = bq(
                project,
                location,
                &[
                    "show",
                    "--format=json",
                    &format!("{project}:{dataset}.{table}"),
                ],
            )?;
            if !metadata.is_object() || metadata["tableReference"] != *reference {
                return Err(format!(
                    "could not establish smoke-owned tables: unverified staging-table identity: {table}"
                ));
            }
            let table_labels = match metadata.get("labels") { None => None, Some(value) => Some(value.as_object().ok_or("could not establish smoke-owned tables: invalid staging-table ownership labels")?) };
            if table_labels
                .and_then(|l| l.get("runnel-pipeline"))
                .and_then(Value::as_str)
                .is_some_and(|l| labels.iter().any(|want| l == want))
            {
                owned.insert(table.into());
            }
        }
    }
    // No partial output until every candidate's metadata has passed.
    Ok(owned)
}
#[allow(clippy::too_many_arguments)]
pub fn documents(
    work: &Path,
    port: u16,
    bucket: &str,
    prefix: &str,
    project: &str,
    dataset: &str,
    location: &str,
    table_prefix: &str,
) -> Result<()> {
    write_json(
        &work.join("source.json"),
        &json!({"api_version":"runnel/v1","kind":"manifest","id":"smoke-items","version":"1.0.0","auth":{"type":"none"},"check":{"stream_names":["items"]},"streams":[{"name":"items","url":format!("https://localhost:{port}/items"),"method":"GET","records_path":["items"]}]}),
    )?;
    let schema = json!({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}},"required":["id","name"]});
    for suffix in ["gcs", "bq", "iam"] {
        write_json(
            &work.join(format!("pipeline-{suffix}.json")),
            &json!({"id":format!("OWNER-{suffix}"),"streams":[{"name":"items","sync_mode":"full_refresh"}]}),
        )?;
    }
    write_json(
        &work.join("destination-gcs.json"),
        &json!({"type":"gcs","bucket":bucket,"prefix":prefix,"format":"parquet","write_mode":"overwrite","schema":schema}),
    )?;
    write_json(
        &work.join("destination-bq.json"),
        &json!({"type":"bigquery","project_id":project,"dataset_id":dataset,"location":location,"table_prefix":table_prefix,"write_mode":"overwrite","schema":schema}),
    )
}
fn openssl_der(args: &[&str], work: &Path) -> Result<Vec<u8>> {
    let result = Command::new("openssl")
        .args(args)
        .current_dir(work)
        .output()
        .map_err(|e| e.to_string())?;
    if !result.status.success() {
        return Err("openssl could not load loopback fixture certificate/key".into());
    }
    Ok(result.stdout)
}
/// Bounded, fixed-body fixture, bound exclusively to IPv4 loopback. Threads have
/// read/write deadlines; at most eight concurrent connections are accepted.
pub fn serve(work: &Path) -> Result<()> {
    let cert = openssl_der(&["x509", "-in", "ca.pem", "-outform", "DER"], work)?;
    let key = openssl_der(
        &[
            "pkcs8", "-topk8", "-nocrypt", "-in", "key.pem", "-outform", "DER",
        ],
        work,
    )?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| e.to_string())?
    .with_no_client_auth()
    .with_single_cert(
        vec![rustls::pki_types::CertificateDer::from(cert)],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key).into(),
    )
    .map_err(|e| e.to_string())?;
    let config = Arc::new(config);
    let listener = TcpListener::bind(("127.0.0.1", 0)).map_err(|e| e.to_string())?;
    fs::write(
        work.join("port"),
        listener
            .local_addr()
            .map_err(|e| e.to_string())?
            .port()
            .to_string(),
    )
    .map_err(|e| e.to_string())?;
    let mut threads: Vec<std::thread::JoinHandle<()>> = Vec::new();
    for stream in listener.incoming() {
        threads.retain(|t| !t.is_finished());
        if threads.len() >= 8
            && let Some(thread) = threads.pop()
        {
            let _ = thread.join();
        }
        let stream = stream.map_err(|e| e.to_string())?;
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .map_err(|e| e.to_string())?;
        stream
            .set_write_timeout(Some(Duration::from_secs(15)))
            .map_err(|e| e.to_string())?;
        let work = work.to_path_buf();
        let config = config.clone();
        threads.push(std::thread::spawn(move || {
            let handle = || -> Result<()> {
                let connection = rustls::ServerConnection::new(config).map_err(|e| e.to_string())?;
                let mut tls = rustls::StreamOwned::new(connection, stream);
                let mut request = Vec::new();
                let mut byte = [0];
                while request.len() < 8192 && !request.ends_with(b"\r\n\r\n") {
                    if tls.read(&mut byte).map_err(|e| e.to_string())? == 0 { return Err("incomplete fixture request".into()); }
                    request.push(byte[0]);
                }
                if !request.ends_with(b"\r\n\r\n") { return Err("fixture request headers exceed 8192 bytes".into()); }
                let request = String::from_utf8_lossy(&request);
                let path = request.lines().next().and_then(|line| line.strip_prefix("GET ")).and_then(|line| line.split_whitespace().next()).ok_or("fixture expects GET")?;
                let mut log = OpenOptions::new().create(true).append(true).open(work.join("requests.log")).map_err(|e| e.to_string())?;
                writeln!(log, "{path}").map_err(|e| e.to_string())?;
                if work.join("slow").exists() { std::thread::sleep(Duration::from_secs(8)); }
                let body = r#"{"items":[{"id":1,"name":"a"},{"id":2,"name":"b"}]}"#;
                write!(tls, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).map_err(|e| e.to_string())?;
                tls.flush().map_err(|e| e.to_string())
            };
            if handle().is_err() { eprintln!("smoke fixture: request failed"); }
        }));
    }
    Ok(())
}
