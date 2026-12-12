//! The gate workload that runs the shipped `runnel run` (extraction, Avro staging, publication
//! and commit) against a fake provider and a fake Cloud Storage, both inside the container's
//! cgroup. The measured process is the production binary's child; `memory-gate-workloads.tsv`
//! lists it as `production-binary`.
//!
//! The fake keeps every staged object in memory, in this test process and so in the same
//! cgroup: `memory.peak` overstates `runnel` by `fake_gcs_retained_bytes`. The child's own peak
//! is `process_peak_rss_kib`.

use super::*;
use fake_gcs::FakeGcs;
use serde_json::json;

/// Run `binary run --json` on `source` with a GCS destination served by `fake`, trusting only
/// the provider's certificate, and return its parsed JSON result and peak resident set. The run
/// needs no secret and no control bucket; `HOME` is the scenario directory and the Google
/// credential variable is removed, so no ambient credential can matter. A debug binary reads the
/// certificate from `RUNNEL_TEST_CA_CERT` (it also works where `SSL_CERT_FILE` does not, as on
/// macOS); a release binary refuses that variable and reads `SSL_CERT_FILE`.
fn run_binary(
    binary: &Path,
    debug: bool,
    name: &str,
    source: &Value,
    provider: &TlsProvider,
    fake: &FakeGcs,
) -> (Value, u64) {
    let [manifest, connection, destination] = write_shape_for_binary(name, source, &["items"]);
    // The command takes the one connection document, which names its source and destination.
    let documents =
        fixture_connection::ConnectionFixture::new(&manifest, &connection, &destination)
            .unwrap_or_else(|_| panic!("{name}: synthetic configuration must validate"));
    let dir = scenario_dir(name);
    let certificate = dir.join("provider.pem");
    std::fs::write(&certificate, &provider.certificate_pem).unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut command = std::process::Command::new(binary);
    command
        .args(["run", "--json", "--connection"])
        .arg(&documents.connection)
        .arg("--idempotency-key")
        .arg(format!("{name}-{}-{nanos}", std::process::id()))
        .current_dir(&dir)
        .env("HOME", &dir)
        .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
        .env("SSL_CERT_FILE", &certificate)
        .env("RUNNEL_GCS_LOOPBACK_ENDPOINT", fake.endpoint())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    if debug {
        command.env("RUNNEL_TEST_CA_CERT", &certificate);
    }
    let mut child = command.spawn().expect("the binary starts");
    let peak = ChildPeak::watch(child.id());
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let (out, err) = (
        thread::spawn(move || std::io::read_to_string(stdout).unwrap()),
        thread::spawn(move || std::io::read_to_string(stderr).unwrap()),
    );
    let status = child.wait().unwrap();
    let rss_kib = peak.finish();
    let (out, err) = (out.join().unwrap(), err.join().unwrap());
    assert!(status.success(), "{name}: run exited {status}: {err}");
    let result: Value =
        serde_json::from_str(out.trim()).unwrap_or_else(|_| panic!("{name}: JSON result: {out}"));
    assert_eq!(result["status"], "succeeded", "{name}: {result}");
    (result, rss_kib)
}

/// `run_binary` on the production binary the gate names by `GATE_RUNNEL`.
fn run_production_run(
    name: &str,
    source: &Value,
    provider: &TlsProvider,
    fake: &FakeGcs,
) -> (Value, u64) {
    let binary =
        std::env::var("GATE_RUNNEL").expect("GATE_RUNNEL names the production runnel binary");
    run_binary(Path::new(&binary), false, name, source, provider, fake)
}

/// The records the run published, summed over its outputs.
fn published_records(result: &Value) -> u64 {
    result["outputs"]
        .as_array()
        .expect("a succeeded run lists its outputs")
        .iter()
        .map(|output| output["records"].as_u64().expect("an output record count"))
        .sum()
}

/// The source of `gate_cli_gzip_jsonl`: `pages` pages of gzip JSON lines, one response each.
fn gzip_run_case(pages: usize) -> (Rows, TlsProvider, Value) {
    let rows = Rows::unique(pages * PAGE_SIZE);
    let provider = TlsProvider::start_routed(move |target, _| gzip_page(rows, page_of(target)));
    let source = source_of(vec![items_stream(
        "items",
        &provider.url(),
        json!({"type":"GzipDecoder","decoder":{"type":"JsonlDecoder"}}),
    )]);
    (rows, provider, source)
}

/// The shipped `runnel run` on `GATE_PAGES` pages of gzip JSON lines (the rows of
/// `gate_cli_gzip_jsonl`, so the numbers compare with the dry-run row), staged and published to
/// a fake GCS in this cgroup.
#[test]
#[ignore = "cgroup gate workload: dev/scripts/memory-cgroup-gate.sh"]
fn gate_cli_run_gcs() {
    let _serial = serial();
    let (rows, provider, source) = gzip_run_case(gate_pages());
    let fake = FakeGcs::start();
    let (result, rss_kib) = run_production_run("cli-run-gcs", &source, &provider, &fake);
    assert_eq!(published_records(&result), rows.count as u64, "{result}");
    println!(
        "\ngate-result case=cli-run-gcs outcome=extracted records={} heap_peak_bytes=0 \
         process_peak_rss_kib={rss_kib} fake_gcs_retained_bytes={} fake_gcs_objects={}",
        published_records(&result),
        fake.retained_bytes(),
        fake.object_count(),
    );
}

/// The same scenario on three pages against a debug `runnel`, when one is already built beside
/// the test binaries (`target/debug/runnel`, built with the default features: a build without
/// `gcs` refuses the run). It proves the workload's wiring (flags, egress,
/// certificate, loopback endpoint, record count) without the gate; without such a binary it
/// does nothing.
#[test]
#[ignore = "needs a debug runnel built with the default features: cargo build -p runnel, then --ignored"]
fn debug_run_publishes_to_the_fake_gcs() {
    let binary = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .parent()
        .expect("the target directory")
        .join("debug")
        .join("runnel");
    if !binary.is_file() {
        println!("skipped: no debug runnel at {}", binary.display());
        return;
    }
    let _serial = serial();
    let (rows, provider, source) = gzip_run_case(3);
    let fake = FakeGcs::start();
    let (result, _) = run_binary(
        &binary,
        true,
        "cli-run-gcs-debug",
        &source,
        &provider,
        &fake,
    );
    assert_eq!(published_records(&result), rows.count as u64, "{result}");
    assert!(fake.object_count() > 0, "the run staged objects");
    assert!(fake.retained_bytes() > 0);
}
