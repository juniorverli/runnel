//! One state, four executables. `runnel` writes an origin, `runnel-enrich` reads it through the
//! view source and writes its own table, `runnel-transform` reads that table the same way, and
//! `runnel-ops history` audits every pipeline of the chain. Each tool opens the committed state
//! through the ports and never through another tool's code; the test drives the built executables
//! and links none of them.
//!
//! The executables are the ones beside this test's `runnel-enrich`, built there on first use by
//! `fixture::sibling_binary`, as the chain and batch tests do for `runnel-transform`. The
//! hosted group that runs this package builds none of them first.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use fixture::{Memo, Settings, World, origin_schema, parsed, sibling_binary, view_rows};
use responder::Script;
use serde_json::{Value, json};

/// A loopback source: every request, on any path, is answered with `body` as JSON.
fn serve_json(body: String) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                match stream.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => request.extend_from_slice(&chunk[..read]),
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    port
}

/// The documents of the origin the `runnel` executable runs: an API manifest on the loopback
/// source, and a pipeline whose destination is the world's origin directory.
fn write_origin_documents(world: &World, port: u16) -> PathBuf {
    world.write_manifest(
        "origin-source",
        &json!({
            "api_version": "runnel/v1",
            "kind": "manifest",
            "id": "origin-source",
            "version": "0.1.0",
            "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
            "base_url": format!("http://127.0.0.1:{port}/"),
            "auth": {"type": "none"},
            "check": {"stream_names": ["survey_memos"]},
            "streams": [{
                "name": "survey_memos",
                "path": "survey_memos",
                "method": "GET",
                "records_path": ["records"],
                "schema": origin_schema(),
            }],
        })
        .to_string(),
    );
    let pipeline = world.dir.join("origin.json");
    std::fs::write(
        &pipeline,
        json!({
            "api_version": "runnel/v1",
            "kind": "pipeline",
            "id": "origin-survey_memos",
            "source": {
                "manifest": "origin-source",
                "network": {"insecure_http_hosts": [format!("127.0.0.1:{port}")]},
            },
            "destination": {
                "manifest": "local",
                "config": {"path": world.origin().display().to_string(), "format": "parquet"},
            },
            "streams": [{"name": "survey_memos", "sync_mode": "full_refresh"}],
            "output": {"write_mode": "append", "schema": origin_schema()},
        })
        .to_string(),
    )
    .expect("write the origin pipeline");
    pipeline
}

/// The rows the loopback source serves: the landed memos, with the audio columns the enrichment reads.
fn memo_rows(world: &World, memos: &[Memo]) -> Vec<Value> {
    memos
        .iter()
        .map(|memo| {
            let file = world.audio_file(&memo.id);
            let bytes = std::fs::read(&file).expect("read the audio");
            json!({
                "survey_id": format!("conv-{}", memo.id),
                "memo_id": memo.id,
                fixture::PATH: format!("file://{}", file.display()),
                fixture::SHA256: runnel_core::digest::sha256_hex(&bytes),
                fixture::CONTENT_TYPE: "audio/wav",
                fixture::SIZE: bytes.len(),
                fixture::STATUS: memo.status,
            })
        })
        .collect()
}

/// Run `binary` in the world with its own environment only.
fn run_in(world: &World, binary: &Path, args: &[&str]) -> Output {
    Command::new(binary)
        .args(args)
        .env_clear()
        .env("HOME", world.dir.join("audio"))
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        // DuckDB links dynamically: a child with a cleared environment finds `libduckdb` only
        // through the library path the gate sets.
        .envs(
            [
                "LD_LIBRARY_PATH",
                "DYLD_LIBRARY_PATH",
                "DYLD_FALLBACK_LIBRARY_PATH",
            ]
            .into_iter()
            .filter_map(|name| std::env::var_os(name).map(|value| (name, value))),
        )
        .current_dir(&world.dir)
        .stdin(Stdio::null())
        .output()
        .unwrap_or_else(|error| panic!("run {}: {error}", binary.display()))
}

/// The transform stage over the enriched view, as `chain.rs` writes it.
fn write_transform_pipeline(world: &World, enriched_pipeline: &str) -> PathBuf {
    world.write_manifest(
        "enriched-view",
        &format!(
            "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: {enriched_pipeline}--memo_enrichment\n  path: {}\n  format: parquet\nstreams:\n  - name: memo_enrichment\n",
            world.destination().display()
        ),
    );
    std::fs::write(
        world.dir.join("survey_facts.sql"),
        "SELECT survey_id, memo_id, sentiment FROM memo_enrichment WHERE _runnel_enrich_status <> 'failed'\n",
    )
    .expect("write the SQL");
    let pipeline = world.dir.join("survey-facts.yaml");
    std::fs::write(
        &pipeline,
        format!(
            "api_version: runnel/v1
kind: pipeline
id: survey-facts
source:
  manifest: enriched-view
destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: memo_enrichment
    sync_mode: incremental
transform:
  survey-facts:
    inputs: [{{stream: memo_enrichment}}]
    outputs:
      survey_facts:
        sql: survey_facts.sql
        primary_key: [survey_id, memo_id]
        schema:
          type: object
          required: [survey_id, memo_id]
          properties:
            survey_id: {{type: string}}
            memo_id: {{type: string}}
            sentiment: {{type: string}}
",
            world.dir.join("facts").display()
        ),
    )
    .expect("write the transform pipeline");
    pipeline
}

/// A Pipeline document that names the state a stage wrote: the stage's output pipeline id and the
/// store it writes to, on the origin's API source. `runnel-ops` registers destinations only and
/// loads no `view` source (`runnel/ops/src/register.rs`), so it cannot read the stage's own
/// Pipeline file; it needs only an id and a destination to audit the history under them.
fn write_audit_pipeline(world: &World, origin: &Path, id: &str, store: &Path) -> PathBuf {
    let mut document: Value =
        serde_json::from_slice(&std::fs::read(origin).expect("read the origin pipeline"))
            .expect("the origin pipeline is JSON");
    document["id"] = json!(id);
    document["destination"]["config"]["path"] = json!(store.display().to_string());
    let file = world.dir.join(format!("audit-{id}.json"));
    std::fs::write(&file, document.to_string()).expect("write the audit pipeline");
    file
}

#[test]
fn one_committed_state_is_read_by_every_executable_and_audited_by_ops() {
    let runnel = sibling_binary("runnel", "runnel");
    let transform = sibling_binary("runnel-transform-cli", "runnel-transform");
    let ops = sibling_binary("runnel-ops", "runnel-ops");
    let world = World::new("cross-binary");
    let memos = [Memo::stored("r1"), Memo::stored("r2"), Memo::failed("r3")];
    let port = serve_json(json!({"records": memo_rows(&world, &memos)}).to_string());

    // 1. `runnel` writes the origin; the same key again returns the first outcome.
    let origin = write_origin_documents(&world, port);
    let origin_file = origin.to_str().unwrap();
    for (key, reused) in [("origin-1", false), ("origin-1", true)] {
        let output = run_in(
            &world,
            &runnel,
            &[
                "run",
                "--json",
                "--idempotency-key",
                key,
                "--pipeline",
                origin_file,
            ],
        );
        let (code, result, stderr) = parsed(output);
        assert_eq!(code, Some(0), "runnel run: {result} {stderr}");
        assert_eq!(result["status"], "succeeded", "{result}");
        assert_eq!(
            result["reused"].as_bool().unwrap_or(false),
            reused,
            "{result}"
        );
    }
    let origin_rows = view_rows(&world.origin(), "origin-survey_memos", "survey_memos");
    assert_eq!(origin_rows.len(), 3, "{origin_rows:?}");

    // 2. `runnel-enrich` reads the origin through its view source and writes its own table.
    let (fake, _) = responder::start(Script::default());
    let enrich_pipeline = world.write_pipeline(&Settings::new("surveys-cross", &fake.endpoint));
    let (code, result, stderr) = world.run(&enrich_pipeline, "enrich-1");
    assert_eq!(code, Some(0), "runnel-enrich run: {result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");
    assert_eq!(result["skipped"], 1, "{result}");
    let enriched = view_rows(
        &world.destination(),
        "surveys-cross--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(enriched.len(), 2, "{enriched:?}");

    // 3. `runnel-transform` reads the enriched table the same way.
    let facts = write_transform_pipeline(&world, "surveys-cross");
    let output = run_in(
        &world,
        &transform,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "facts-1",
            "--pipeline",
            facts.to_str().unwrap(),
        ],
    );
    let (code, result, stderr) = parsed(output);
    assert_eq!(code, Some(0), "runnel-transform run: {result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    let rows = view_rows(
        &world.dir.join("facts"),
        "survey-facts--survey_facts",
        "survey_facts",
    );
    assert_eq!(rows.len(), 2, "{rows:?}");

    // 4. `runnel-ops` sees the history of the origin and of the state each stage wrote (the
    // stage's output pipeline id on its store), and exports the origin's committed rows.
    let enriched_audit = write_audit_pipeline(
        &world,
        &origin,
        "surveys-cross--memo_enrichment",
        &world.destination(),
    );
    let facts_audit = write_audit_pipeline(
        &world,
        &origin,
        "survey-facts--survey_facts",
        &world.dir.join("facts"),
    );
    for pipeline in [
        origin.as_path(),
        enriched_audit.as_path(),
        facts_audit.as_path(),
    ] {
        let output = run_in(
            &world,
            &ops,
            &[
                "history",
                "audit",
                "--json",
                "--pipeline",
                pipeline.to_str().unwrap(),
            ],
        );
        let (code, result, stderr) = parsed(output);
        assert_eq!(
            code,
            Some(0),
            "runnel-ops history audit {pipeline:?}: {result} {stderr}"
        );
    }
    let output = run_in(
        &world,
        &ops,
        &[
            "export",
            "--jsonl",
            "--max-records",
            "10",
            "--pipeline",
            origin_file,
        ],
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let exported = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|line| serde_json::from_str::<Value>(line).is_ok())
        .count();
    assert_eq!(
        exported, 3,
        "the export holds the three rows `runnel` committed"
    );

    // 5. A second `runnel run` with a new key finds the same rows and adds a commit to the history
    // the other tools read; the enrich plan still sees the origin through its port.
    let output = run_in(
        &world,
        &runnel,
        &[
            "run",
            "--json",
            "--idempotency-key",
            "origin-2",
            "--pipeline",
            origin_file,
        ],
    );
    let (code, result, stderr) = parsed(output);
    assert_eq!(code, Some(0), "second runnel run: {result} {stderr}");
    let output = world
        .enrich(&["plan", "--json"], &enrich_pipeline)
        .output()
        .expect("run runnel-enrich plan");
    let (code, plan, stderr) = parsed(output);
    assert_eq!(code, Some(0), "runnel-enrich plan: {plan} {stderr}");
}
