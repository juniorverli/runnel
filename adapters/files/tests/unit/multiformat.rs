use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use apache_avro::{Schema as AvroSchema, Writer as AvroWriter};
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use orc_rust::arrow_writer::ArrowWriterBuilder as OrcWriterBuilder;
use runnel_core::commit::{CommitError, StagedListing};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, Mode, RecordSink,
    SecretPort, SecretValue, SelectedStreamDescriptor,
};
use serde_json::{Map, Value, json};
use zip::ZipWriter;
use zip::write::SimpleFileOptions;

use super::*;

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

struct UnusedHttp;
impl HttpPort for UnusedHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

struct UnusedSecrets;
impl SecretPort for UnusedSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

/// Sink that declines Arrow `typed_page` so the source exercises JSON `owned_page` fallback.
#[derive(Default)]
struct JsonOnlySink {
    records: BTreeMap<usize, Vec<Value>>,
}

impl RecordSink for JsonOnlySink {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.records
            .entry(stream)
            .or_default()
            .extend(records.iter().cloned());
        Ok(())
    }

    fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
        self.records.entry(stream).or_default().extend(records);
        Ok(())
    }
}

type MemObjects = (BTreeMap<String, (u64, Vec<u8>)>, u64);

#[derive(Clone, Default)]
struct MemStore {
    objects: Arc<Mutex<MemObjects>>,
    /// Lists every object twice, as a store that reports one object under two aliases does.
    list_twice: bool,
}

impl MemStore {
    fn put(&self, name: &str, bytes: Vec<u8>) {
        let mut guard = self.objects.lock().unwrap();
        guard.1 += 1;
        let generation = guard.1;
        guard.0.insert(name.to_owned(), (generation, bytes));
    }
}

impl SourceObjectStore for MemStore {
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        let now = DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let guard = self.objects.lock().unwrap();
        let listed: Vec<StagedListing> = guard
            .0
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, (generation, bytes))| StagedListing {
                path: k.clone(),
                generation: *generation,
                updated_at: now,
                bytes: bytes.len() as u64,
            })
            .collect();
        let listed = if self.list_twice {
            listed.iter().cloned().chain(listed.clone()).collect()
        } else {
            listed
        };
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        Ok(listed)
    }

    fn read_generation(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        let guard = self.objects.lock().unwrap();
        match guard.0.get(name) {
            Some((current, bytes)) if *current == generation => {
                if bytes.len() > max_bytes {
                    return Err(CommitError::ViewMaterializationLimitExceeded);
                }
                Ok(Some(bytes.clone()))
            }
            _ => Ok(None),
        }
    }
}

fn default_limits() -> Limits {
    Limits {
        records: 10_000,
        total_bytes: 16 << 20,
        ..Limits::default()
    }
}

fn execute_mem(
    document: &Value,
    store: &MemStore,
    mode: Mode,
) -> Result<(JsonOnlySink, ExecutionOutcome), ExecutionError> {
    let plan = compile_document(document, &["gs"]).expect("document should compile");
    let store_clone = store.clone();
    let open: StoreOpener = Arc::new(move |_scheme, _bucket| {
        Ok(Box::new(store_clone.clone()) as Box<dyn SourceObjectStore>)
    });
    let selected: Vec<SelectedStreamDescriptor> = plan
        .streams
        .iter()
        .enumerate()
        .map(|(idx, s)| SelectedStreamDescriptor {
            source_index: idx,
            stream_key: format!("[null,\"{}\"]", s.name),
            source_mode: SyncMode::FullRefresh,
            primary_key_paths: s.primary_key.clone(),
            cursor_field: None,
        })
        .collect();
    let limits = default_limits();
    let mut sink = JsonOnlySink::default();
    let outcome = execute(
        &open,
        SourceRunContext {
            config: &Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: selected,
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode,
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut UnusedHttp,
            secrets: &mut UnusedSecrets,
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        },
    )?;
    Ok((sink, outcome))
}

fn build_xlsx_bytes() -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        let opts = SimpleFileOptions::default();

        zip.start_file("xl/workbook.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>
    <sheet name="Summary" sheetId="1" r:id="rId1"/>
    <sheet name="Orders" sheetId="2" r:id="rId2"/>
  </sheets>
</workbook>"#,
        )
        .unwrap();

        zip.start_file("xl/_rels/workbook.xml.rels", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>
</Relationships>"#,
        )
        .unwrap();

        zip.start_file("xl/sharedStrings.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <si><t>order_id</t></si>
  <si><t>customer</t></si>
  <si><t>order_date</t></si>
  <si><t>paid</t></si>
  <si><t>Alice</t></si>
  <si><t>Bob &amp; Co</t></si>
  <si><t>metric</t></si>
  <si><t>total</t></si>
</sst>"#,
        )
        .unwrap();

        zip.start_file("xl/styles.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <cellXfs count="2">
    <xf numFmtId="0"/>
    <xf numFmtId="14"/>
  </cellXfs>
</styleSheet>"#,
        )
        .unwrap();

        // Sheet 1: Summary
        zip.start_file("xl/worksheets/sheet1.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1"><c r="A1" t="s"><v>6</v></c><c r="B1" t="s"><v>7</v></c></row>
    <row r="2"><c r="A2" t="inlineStr"><is><t>revenue</t></is></c><c r="B2"><v>420</v></c></row>
  </sheetData>
</worksheet>"#,
        )
        .unwrap();

        // Sheet 2: Orders (serial 46023 = 2026-01-01)
        zip.start_file("xl/worksheets/sheet2.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="s"><v>0</v></c>
      <c r="B1" t="s"><v>1</v></c>
      <c r="C1" t="s"><v>2</v></c>
      <c r="D1" t="s"><v>3</v></c>
    </row>
    <row r="2">
      <c r="A2"><v>101</v></c>
      <c r="B2" t="s"><v>4</v></c>
      <c r="C2" s="1"><v>46023</v></c>
      <c r="D2" t="b"><v>1</v></c>
    </row>
    <row r="3">
      <c r="A3"><v>102</v></c>
      <c r="B3" t="s"><v>5</v></c>
      <c r="D3" t="b"><v>0</v></c>
    </row>
  </sheetData>
</worksheet>"#,
        )
        .unwrap();

        zip.finish().unwrap();
    }
    buf.into_inner()
}

#[test]
fn csv_reads_with_bom_delimiter_and_json_fallback() {
    let store = MemStore::default();
    let csv_bytes = "\u{feff}id;name;active;score\n1;Alice;true;9.5\n2;Bob;false;\n";
    store.put("exports/users/part-01.csv", csv_bytes.as_bytes().to_vec());

    let doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "csv",
        "delimiter": ";",
        "streams": [
            {"name": "users", "path": "gs://raw/exports/users/"}
        ]
    });

    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("csv read");
    let rows = &sink.records[&0];
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], json!(1));
    assert_eq!(rows[0]["name"], json!("Alice"));
    assert_eq!(rows[0]["active"], json!(true));
    assert_eq!(rows[0]["score"], json!(9.5));
    assert_eq!(rows[1]["id"], json!(2));
    assert_eq!(rows[1]["score"], Value::Null);
}

#[test]
fn csv_declared_columns_enforce_projection_and_non_null() {
    let store = MemStore::default();
    store.put(
        "exports/users/part-01.csv",
        b"id,name,extra\n1,Alice,ignored\n2,Bob,ignored\n".to_vec(),
    );

    let doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "csv",
        "streams": [{
            "name": "users",
            "path": "gs://raw/exports/users/",
            "columns": [
                {"name": "name", "type": "string", "nullable": false},
                {"name": "id", "type": "integer", "nullable": false}
            ]
        }]
    });

    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("declared csv read");
    let rows = &sink.records[&0];
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], json!({"name": "Alice", "id": 1}));
    assert!(rows[0].get("extra").is_none());
}

#[test]
fn json_and_jsonl_read_records() {
    let store = MemStore::default();
    store.put(
        "exports/events/a.json",
        br#"[{"id": 1, "tags": ["a", "b"]}, {"id": 2, "extra": "ok"}]"#.to_vec(),
    );
    store.put(
        "exports/logs/b.ndjson",
        b"{\"seq\": 10, \"msg\": \"hi\"}\n\n{\"seq\": 11, \"msg\": \"bye\"}\n".to_vec(),
    );

    let json_doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "json",
        "streams": [{"name": "events", "path": "gs://raw/exports/events/"}]
    });
    let (sink, _) = execute_mem(&json_doc, &store, Mode::Extract).expect("json read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["id"], json!(1));
    assert_eq!(sink.records[&0][1]["extra"], json!("ok"));

    let jsonl_doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "jsonl",
        "streams": [{"name": "logs", "path": "gs://raw/exports/logs/"}]
    });
    let (sink, _) = execute_mem(&jsonl_doc, &store, Mode::Extract).expect("jsonl read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["seq"], json!(10));
    assert_eq!(sink.records[&0][1]["msg"], json!("bye"));
}

#[test]
fn avro_ocf_reads_records() {
    let raw_schema = r#"
    {
        "type": "record",
        "name": "order",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "customer", "type": "string"}
        ]
    }"#;
    let schema = AvroSchema::parse_str(raw_schema).unwrap();
    let mut writer = AvroWriter::new(&schema, Vec::new()).unwrap();
    let mut r1 = apache_avro::types::Record::new(&schema).unwrap();
    r1.put("id", 7_i64);
    r1.put("customer", "Acme");
    writer.append_value(r1).unwrap();
    let mut r2 = apache_avro::types::Record::new(&schema).unwrap();
    r2.put("id", 8_i64);
    r2.put("customer", "Globex");
    writer.append_value(r2).unwrap();
    let bytes = writer.into_inner().unwrap();

    let store = MemStore::default();
    store.put("exports/orders/part.avro", bytes);

    let doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "avro",
        "streams": [{"name": "orders", "path": "gs://raw/exports/orders/"}]
    });
    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("avro read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["id"], json!(7));
    assert_eq!(sink.records[&0][1]["customer"], json!("Globex"));
}

#[test]
fn orc_reads_records() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![100, 200])),
            Arc::new(StringArray::from(vec![Some("alpha"), None])),
        ],
    )
    .unwrap();
    let mut buf = Vec::new();
    let mut writer = OrcWriterBuilder::new(&mut buf, schema).try_build().unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let store = MemStore::default();
    store.put("exports/items/part.orc", buf);

    let doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "orc",
        "streams": [{"name": "items", "path": "gs://raw/exports/items/"}]
    });
    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("orc read");
    assert_eq!(sink.records[&0].len(), 2);
    assert_eq!(sink.records[&0][0]["id"], json!(100));
    assert_eq!(sink.records[&0][0]["label"], json!("alpha"));
    assert_eq!(sink.records[&0][1]["label"], Value::Null);
}

#[test]
fn xlsx_reads_default_and_named_sheets_with_dates_and_sparse_cells() {
    let store = MemStore::default();
    store.put("exports/reports/q1.xlsx", build_xlsx_bytes());

    // Default (first sheet: Summary)
    let summary_doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "xlsx",
        "streams": [{"name": "summary", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, _) = execute_mem(&summary_doc, &store, Mode::Extract).expect("xlsx summary");
    assert_eq!(sink.records[&0].len(), 1);
    assert_eq!(sink.records[&0][0]["metric"], json!("revenue"));
    assert_eq!(sink.records[&0][0]["total"], json!(420));

    // Named sheet: Orders (shared strings, XML entity unescaping, Excel date serial, sparse row)
    let orders_doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "xlsx",
        "sheet": "Orders",
        "streams": [{"name": "orders", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, _) = execute_mem(&orders_doc, &store, Mode::Extract).expect("xlsx orders");
    let rows = &sink.records[&0];
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["order_id"], json!(101));
    assert_eq!(rows[0]["customer"], json!("Alice"));
    assert_eq!(rows[0]["order_date"], json!("2026-01-01"));
    assert_eq!(rows[0]["paid"], json!(true));
    assert_eq!(rows[1]["order_id"], json!(102));
    assert_eq!(rows[1]["customer"], json!("Bob & Co"));
    assert_eq!(rows[1]["order_date"], Value::Null);
    assert_eq!(rows[1]["paid"], json!(false));
}

#[test]
fn discover_mode_emits_schema_without_records() {
    let store = MemStore::default();
    store.put("exports/reports/q1.xlsx", build_xlsx_bytes());

    let doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "xlsx",
        "sheet": "Orders",
        "streams": [{"name": "orders", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, outcome) = execute_mem(&doc, &store, Mode::Discover).expect("discover");
    assert!(!sink.records.contains_key(&0));
    let schema = &outcome.discovered_schemas[&0];
    assert_eq!(
        schema["properties"]["order_id"]["type"],
        json!(["integer", "null"])
    );
    assert_eq!(
        schema["properties"]["paid"]["type"],
        json!(["boolean", "null"])
    );
}

#[test]
fn local_directory_source_store_reads_file_uris_and_blocks_symlink_escape() {
    let root = std::env::temp_dir().join(format!("runnel-files-local-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("inbox");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(data_dir.join("sheet.xlsx"), build_xlsx_bytes()).unwrap();
    std::fs::write(data_dir.join("ignore.txt"), b"ignored").unwrap();

    // Outside file that should not be readable via symlink
    let outside = root.join("secret.xlsx");
    std::fs::write(&outside, build_xlsx_bytes()).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, data_dir.join("escape.xlsx")).unwrap();

    let uri = format!("file://{}/", data_dir.display());
    let doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "xlsx",
        "sheet": "Orders",
        "streams": [{"name": "orders", "path": uri}]
    });

    let plan = compile_document(&doc, &["file"]).expect("compile file uri");
    let open: StoreOpener = Arc::new(|scheme, _bucket| {
        assert_eq!(scheme, "file");
        Ok(Box::new(LocalDirectorySourceStore::new()) as Box<dyn SourceObjectStore>)
    });
    let limits = default_limits();
    let mut sink = JsonOnlySink::default();
    execute(
        &open,
        SourceRunContext {
            config: &Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: vec![SelectedStreamDescriptor {
                source_index: 0,
                stream_key: "[null,\"orders\"]".into(),
                source_mode: SyncMode::FullRefresh,
                primary_key_paths: Vec::new(),
                cursor_field: None,
            }],
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut UnusedHttp,
            secrets: &mut UnusedSecrets,
            clock: &mut FixedClock,
            sink: &mut sink,
            lease_supervisor: None,
            cancellation: None,
        },
    )
    .expect("execute local file");
    // Only sheet.xlsx was read (escape.xlsx skipped by confinement, ignore.txt wrong ext)
    assert_eq!(sink.records[&0].len(), 2);

    let _ = std::fs::remove_dir_all(&root);
}

/// A workbook with one worksheet whose `sheetData` content is `rows`.
fn xlsx_with_rows(rows: &str) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        let opts = SimpleFileOptions::default();
        zip.start_file("xl/workbook.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
          xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Data" sheetId="1" r:id="rId1"/></sheets>
</workbook>"#,
        )
        .unwrap();
        zip.start_file("xl/_rels/workbook.xml.rels", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>"#,
        )
        .unwrap();
        zip.start_file("xl/worksheets/sheet1.xml", opts).unwrap();
        zip.write_all(
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>{rows}</sheetData>
</worksheet>"#
            )
            .as_bytes(),
        )
        .unwrap();
        zip.finish().unwrap();
    }
    buf.into_inner()
}

fn xlsx_document() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "xlsx",
        "streams": [{"name": "data", "path": "gs://raw/exports/wide/"}]
    })
}

const XLSX_HEADER: &str = r#"<row r="1"><c r="A1" t="inlineStr"><is><t>id</t></is></c><c r="B1" t="inlineStr"><is><t>name</t></is></c></row>"#;

#[test]
fn xlsx_refuses_a_value_beyond_the_header_width() {
    let store = MemStore::default();
    let rows = format!(
        r#"{XLSX_HEADER}<row r="2"><c r="A2"><v>1</v></c><c r="B2" t="inlineStr"><is><t>Ann</t></is></c><c r="C2" t="inlineStr"><is><t>stray</t></is></c></row>"#
    );
    store.put("exports/wide/a.xlsx", xlsx_with_rows(&rows));
    let error = execute_mem(&xlsx_document(), &store, Mode::Extract)
        .err()
        .expect("a value without a header column must stop the run");
    assert!(matches!(error, ExecutionError::SourceOriginMismatch));
}

#[test]
fn xlsx_accepts_blank_cells_beyond_the_header_width() {
    let store = MemStore::default();
    let rows = format!(
        r#"{XLSX_HEADER}<row r="2"><c r="A2"><v>1</v></c><c r="B2" t="inlineStr"><is><t>Ann</t></is></c><c r="C2" t="inlineStr"><is><t>  </t></is></c><c r="D2"/></row>"#
    );
    store.put("exports/wide/a.xlsx", xlsx_with_rows(&rows));
    let (sink, _) = execute_mem(&xlsx_document(), &store, Mode::Extract).expect("blank cells");
    assert_eq!(sink.records[&0].len(), 1);
    assert_eq!(sink.records[&0][0]["name"], json!("Ann"));
}

#[test]
fn an_object_listed_twice_is_read_once() {
    let store = MemStore {
        list_twice: true,
        ..MemStore::default()
    };
    store.put("exports/reports/q1.xlsx", build_xlsx_bytes());
    let doc = json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "xlsx",
        "streams": [{"name": "summary", "path": "gs://raw/exports/reports/"}]
    });
    let (sink, _) = execute_mem(&doc, &store, Mode::Extract).expect("listed twice");
    assert_eq!(sink.records[&0].len(), 1);
}

#[cfg(unix)]
fn local_test_root(name: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("runnel-files-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[cfg(unix)]
#[test]
fn local_listing_reports_each_file_once_through_aliases_and_cycles() {
    use std::os::unix::fs::symlink;
    let root = local_test_root("alias");
    let real = root.join("real");
    std::fs::create_dir_all(&real).unwrap();
    std::fs::write(real.join("a.csv"), b"id\n1\n").unwrap();
    // A second name for the directory, a second name for the file, and a way back to the root.
    symlink(&real, root.join("alias")).unwrap();
    symlink(real.join("a.csv"), root.join("b.csv")).unwrap();
    symlink(&root, real.join("loop")).unwrap();

    let prefix = format!("{}/", root.display());
    let listed = LocalDirectorySourceStore::new()
        .list(&prefix, 100, Duration::from_secs(5))
        .expect("list");
    let paths: Vec<_> = listed.iter().map(|object| object.path.clone()).collect();
    assert_eq!(paths, vec![format!("{}/real/a.csv", root.display())]);

    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(unix)]
#[test]
fn local_rewrite_with_the_same_length_and_modification_time_is_a_new_generation() {
    let root = local_test_root("rewrite");
    let file = root.join("a.csv");
    let prefix = format!("{}/", root.display());
    let timeout = Duration::from_secs(5);
    let mut store = LocalDirectorySourceStore::new();
    let stamp = std::time::UNIX_EPOCH + Duration::from_secs(1_750_000_000);
    let write = |path: &std::path::Path, bytes: &[u8]| {
        std::fs::write(path, bytes).unwrap();
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(stamp)
            .unwrap();
        // Longer than the coarsest status-change clock tick of a local file system.
        std::thread::sleep(Duration::from_millis(30));
    };
    let listed_once = |store: &mut LocalDirectorySourceStore| {
        let mut listed = store.list(&prefix, 10, timeout).expect("list");
        assert_eq!(listed.len(), 1);
        listed.remove(0)
    };

    write(&file, b"id\n1\n");
    let first = listed_once(&mut store);
    assert_eq!(
        store
            .read_generation(&first.path, first.generation, 1 << 20, timeout)
            .expect("read"),
        Some(b"id\n1\n".to_vec())
    );

    // Rewritten in place: same length, same modification time, other bytes.
    write(&file, b"id\n2\n");
    let second = listed_once(&mut store);
    assert_eq!(second.bytes, first.bytes);
    assert_eq!(second.updated_at, first.updated_at);
    assert_ne!(second.generation, first.generation);
    assert_eq!(
        store
            .read_generation(&first.path, first.generation, 1 << 20, timeout)
            .expect("read of the replaced generation"),
        None
    );

    // Replaced by rename: same length and modification time again.
    let staged = root.join("a.csv.part");
    write(&staged, b"id\n3\n");
    std::fs::rename(&staged, &file).unwrap();
    let third = listed_once(&mut store);
    assert_ne!(third.generation, second.generation);
    assert_ne!(third.generation, first.generation);
    assert_eq!(
        store
            .read_generation(&third.path, third.generation, 1 << 20, timeout)
            .expect("read"),
        Some(b"id\n3\n".to_vec())
    );

    let _ = std::fs::remove_dir_all(&root);
}
