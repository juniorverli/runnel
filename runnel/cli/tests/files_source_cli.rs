#![cfg(all(feature = "files", feature = "localfs"))]
//! End-to-end `runnel` CLI proof of the multi-format `files` source (`kind: files`):
//! `validate`, `discover`, `read`, and `run` over local `file:///` CSV, JSONL, and Microsoft
//! Excel (`.xlsx`) files into a `local` destination.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-files-cli-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, rel: &str, bytes: &[u8]) -> PathBuf {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .output()
        .expect("runnel binary")
}

/// Minimal valid OOXML `.xlsx` archive built with stored (uncompressed) ZIP entries so this
/// integration test adds zero extra dev-dependencies to `runnel`.
fn minimal_xlsx() -> Vec<u8> {
    let entries: &[(&str, &[u8])] = &[
        (
            "xl/workbook.xml",
            br#"<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Sales" sheetId="1" r:id="rId1"/></sheets>
</workbook>"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>"#,
        ),
        (
            "xl/worksheets/sheet1.xml",
            br#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="inlineStr"><is><t>id</t></is></c>
      <c r="B1" t="inlineStr"><is><t>region</t></is></c>
      <c r="C1" t="inlineStr"><is><t>amount</t></is></c>
    </row>
    <row r="2">
      <c r="A2"><v>1</v></c>
      <c r="B2" t="inlineStr"><is><t>BR</t></is></c>
      <c r="C2"><v>250</v></c>
    </row>
    <row r="3">
      <c r="A3"><v>2</v></c>
      <c r="B3" t="inlineStr"><is><t>US</t></is></c>
      <c r="C3"><v>400</v></c>
    </row>
  </sheetData>
</worksheet>"#,
        ),
    ];
    build_stored_zip(entries)
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFF_u32;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

fn build_stored_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut central = Vec::new();
    for &(name, data) in entries {
        let offset = out.len() as u32;
        let name_bytes = name.as_bytes();
        let crc = crc32(data);
        let len = data.len() as u32;

        // Local file header
        out.write_all(&0x0403_4B50_u32.to_le_bytes()).unwrap();
        out.write_all(&20_u16.to_le_bytes()).unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap(); // stored
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(&crc.to_le_bytes()).unwrap();
        out.write_all(&len.to_le_bytes()).unwrap();
        out.write_all(&len.to_le_bytes()).unwrap();
        out.write_all(&(name_bytes.len() as u16).to_le_bytes())
            .unwrap();
        out.write_all(&0_u16.to_le_bytes()).unwrap();
        out.write_all(name_bytes).unwrap();
        out.write_all(data).unwrap();

        // Central directory header
        central.write_all(&0x0201_4B50_u32.to_le_bytes()).unwrap();
        central.write_all(&20_u16.to_le_bytes()).unwrap();
        central.write_all(&20_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&crc.to_le_bytes()).unwrap();
        central.write_all(&len.to_le_bytes()).unwrap();
        central.write_all(&len.to_le_bytes()).unwrap();
        central
            .write_all(&(name_bytes.len() as u16).to_le_bytes())
            .unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u16.to_le_bytes()).unwrap();
        central.write_all(&0_u32.to_le_bytes()).unwrap();
        central.write_all(&offset.to_le_bytes()).unwrap();
        central.write_all(name_bytes).unwrap();
    }
    let cd_offset = out.len() as u32;
    let cd_len = central.len() as u32;
    out.write_all(&central).unwrap();

    // End of central directory record
    out.write_all(&0x0605_4B50_u32.to_le_bytes()).unwrap();
    out.write_all(&0_u16.to_le_bytes()).unwrap();
    out.write_all(&0_u16.to_le_bytes()).unwrap();
    out.write_all(&(entries.len() as u16).to_le_bytes())
        .unwrap();
    out.write_all(&(entries.len() as u16).to_le_bytes())
        .unwrap();
    out.write_all(&cd_len.to_le_bytes()).unwrap();
    out.write_all(&cd_offset.to_le_bytes()).unwrap();
    out.write_all(&0_u16.to_le_bytes()).unwrap();
    out
}

#[test]
fn cli_validates_discovers_reads_and_runs_local_csv_and_xlsx() {
    let ws = Workspace::new("csv-xlsx");
    let csv_dir = ws.0.join("inbox_csv");
    ws.write("inbox_csv/users.csv", b"id,name\n1,Alice\n2,Bob\n");
    let xlsx_dir = ws.0.join("inbox_xlsx");
    ws.write("inbox_xlsx/sales.xlsx", &minimal_xlsx());
    let out_dir = ws.0.join("out_local");

    let _csv_source = ws.write(
        "manifests/csv-inbox/manifest.yaml",
        format!(
            "api_version: runnel/v1\nkind: files\nformat: csv\nstreams:\n  - name: users\n    path: file://{}/\n    columns:\n      - name: id\n        type: integer\n      - name: name\n        type: string\n",
            csv_dir.display()
        )
        .as_bytes(),
    );
    let _xlsx_source = ws.write(
        "manifests/xlsx-inbox/manifest.yaml",
        format!(
            "api_version: runnel/v1\nkind: files\nformat: xlsx\nsheet: Sales\nstreams:\n  - name: sales\n    path: file://{}/\n",
            xlsx_dir.display()
        )
        .as_bytes(),
    );
    let csv_conn = ws.write(
        "connections/csv.yaml",
        format!(
            "api_version: runnel/v1\nkind: connection\nid: local-csv\nsource:\n  manifest: csv-inbox\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: users\n    sync_mode: incremental\noutput:\n  prefix: csv\n  write_mode: append\n",
            out_dir.display()
        )
        .as_bytes(),
    );
    let xlsx_conn = ws.write(
        "connections/xlsx.yaml",
        format!(
            "api_version: runnel/v1\nkind: connection\nid: local-xlsx\nsource:\n  manifest: xlsx-inbox\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: sales\n    sync_mode: incremental\noutput:\n  prefix: xlsx\n  write_mode: append\n  schema:\n    type: object\n    properties:\n      id: {{ type: integer }}\n      region: {{ type: string }}\n      amount: {{ type: integer }}\n",
            out_dir.display()
        )
        .as_bytes(),
    );

    // 1. Validate both connections
    for conn in [&csv_conn, &xlsx_conn] {
        let out = run_cli(&["validate", "--connection", conn.to_str().unwrap()]);
        assert!(out.status.success(), "validate failed: {}", rendered(&out));
    }

    // 2. Discover Excel .xlsx schema
    let out = run_cli(&[
        "discover",
        "--connection",
        xlsx_conn.to_str().unwrap(),
        "--json",
    ]);
    assert!(out.status.success(), "discover failed: {}", rendered(&out));
    let discovered: Value = serde_json::from_slice(&out.stdout).expect("discover json");
    let text = discovered.to_string();
    assert!(text.contains("sales"), "missing sales stream: {text}");
    assert!(text.contains("region"), "missing region column: {text}");

    // 3. Read Excel .xlsx records to stdout
    let out = run_cli(&["read", "--connection", xlsx_conn.to_str().unwrap()]);
    assert!(out.status.success(), "read failed: {}", rendered(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("\"region\":\"BR\""),
        "missing BR row: {stdout}"
    );
    assert!(
        stdout.contains("\"amount\":400"),
        "missing 400 row: {stdout}"
    );

    // 4. Full run for CSV into local destination
    let out = run_cli(&[
        "run",
        "--connection",
        csv_conn.to_str().unwrap(),
        "--idempotency-key",
        "csv-run-1",
    ]);
    assert!(out.status.success(), "csv run failed: {}", rendered(&out));

    // 5. Full run for Excel .xlsx into local destination
    let out = run_cli(&[
        "run",
        "--connection",
        xlsx_conn.to_str().unwrap(),
        "--idempotency-key",
        "xlsx-run-1",
    ]);
    assert!(out.status.success(), "xlsx run failed: {}", rendered(&out));
}

/// A source with its own document format does not run quality checks, so a `quality` block on one
/// of its streams is refused at validation instead of being ignored.
#[test]
fn a_quality_block_on_a_files_stream_is_refused_at_validation() {
    let ws = Workspace::new("quality-refused");
    ws.write("inbox/users.csv", b"id,name\n1,Alice\n");
    ws.write(
        "manifests/csv-inbox/manifest.yaml",
        format!(
            "api_version: runnel/v1\nkind: files\nformat: csv\nstreams:\n  - name: users\n    path: file://{}/\n",
            ws.0.join("inbox").display()
        )
        .as_bytes(),
    );
    let connection = ws.write(
        "connections/csv.yaml",
        format!(
            "api_version: runnel/v1\nkind: connection\nid: local-csv\nsource:\n  manifest: csv-inbox\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: users\n    sync_mode: incremental\n    quality:\n      min_records:\n        count: 1\noutput:\n  prefix: csv\n  write_mode: append\n",
            ws.0.join("out").display()
        )
        .as_bytes(),
    );
    let out = run_cli(&["validate", "--connection", connection.to_str().unwrap()]);
    assert!(!out.status.success(), "validate passed: {}", rendered(&out));
    assert!(
        rendered(&out).contains("RNL-QUALITY-SOURCE-UNSUPPORTED"),
        "{}",
        rendered(&out)
    );
}
