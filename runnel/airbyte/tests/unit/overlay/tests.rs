use super::*;
use runnel_core::execution;
use runnel_core::load_source_execution;
use serde_json::json;
use std::collections::BTreeMap;
use std::time::Duration;

fn fixture_overlay(bytes: &[u8], ops: Value) -> Overlay {
    let text = serde_json::to_string(&json!({
        "connector":"fixture-source", "manifest_sha256":sha256_hex(bytes),
        "label":"diverges", "note":"Fixture adaptation changes a field.", "ops":ops
    }))
    .unwrap();
    let mut overlay: Overlay = serde_json::from_str(&text).unwrap();
    overlay.overlay_sha256 = sha256_hex(text.as_bytes());
    overlay
}

#[test]
fn matching_overlay_requires_opt_in_and_reports_its_bound_identity() {
    let bytes = br#"{"value":"original"}"#;
    let registry = [fixture_overlay(
        bytes,
        json!([{"op":"replace","path":"/value","value":"adapted"}]),
    )];
    let mut document: Value = serde_json::from_slice(bytes).unwrap();
    let original = document.clone();
    assert_eq!(
        apply_from_registry(bytes, &mut document, ManifestPolicy::Strict, &registry).unwrap(),
        None
    );
    assert_eq!(document, original);
    let metadata = apply_from_registry(
        bytes,
        &mut document,
        ManifestPolicy::AllowAdaptations,
        &registry,
    )
    .unwrap()
    .unwrap();
    assert_eq!(document["value"], "adapted");
    assert_eq!(metadata.connector, "fixture-source");
    assert_eq!(metadata.label, "diverges");
    assert_eq!(metadata.note, "Fixture adaptation changes a field.");
    assert_eq!(metadata.manifest_sha256, sha256_hex(bytes));
    assert_eq!(metadata.overlay_sha256, registry[0].overlay_sha256);
    assert_eq!(metadata.overlay_sha256.len(), 64);
    let mut changed_document = original.clone();
    let mut changed_bytes = bytes.to_vec();
    changed_bytes.push(b' ');
    assert_eq!(
        apply_from_registry(
            &changed_bytes,
            &mut changed_document,
            ManifestPolicy::AllowAdaptations,
            &registry
        )
        .unwrap(),
        None
    );
    assert_eq!(changed_document, original);
}

#[test]
fn failed_overlay_rolls_back_earlier_valid_operations() {
    let bytes = br#"{"value":"original"}"#;
    let registry = [fixture_overlay(
        bytes,
        json!([
            {"op":"replace","path":"/value","value":"adapted"},
            {"op":"remove","path":"/missing"}
        ]),
    )];
    let mut document: Value = serde_json::from_slice(bytes).unwrap();
    let original = document.clone();
    let error = apply_from_registry(
        bytes,
        &mut document,
        ManifestPolicy::AllowAdaptations,
        &registry,
    )
    .unwrap_err();
    assert_eq!(error.code, "RNL-OVERLAY-FAILED");
    assert_eq!(document, original);
}

#[test]
fn substitute_replaces_each_class_and_keeps_the_copied_fields() {
    let with = json!({"type": "Basic"}).as_object().cloned().unwrap();
    let mut doc = json!({"a": [{"class_name": "x.C", "user": "u", "other": 1}]});
    let rename = json!({"user": "username"}).as_object().cloned().unwrap();
    assert!(substitute(&mut doc, "x.C", &with, &[], &rename));
    assert_eq!(doc, json!({"a": [{"type": "Basic", "username": "u"}]}));
    assert!(!substitute(&mut doc, "x.C", &with, &[], &rename));
}

/// One stream whose record selector holds `extractor`, in the shape of the corpus manifests.
fn one_stream_source(stream: &str, url: &str, extractor: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "type": "DeclarativeSource",
        "version": "7.32.0",
        "check": {"type": "CheckStream", "stream_names": [stream]},
        "spec": {"type": "Spec", "connection_specification": {"type": "object", "properties": {}}},
        "streams": [{
            "type": "DeclarativeStream",
            "name": stream,
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url": url, "http_method": "GET"},
                "record_selector": {"type": "RecordSelector", "extractor": extractor}
            },
            "schema_loader": {"type": "InlineSchemaLoader", "schema": {"type": "object", "properties": {}}}
        }]
    }))
    .unwrap()
}

fn invoice_source() -> Vec<u8> {
    one_stream_source(
        "invoices",
        "https://fixture.invalid/invoices",
        json!({
            "type": "CustomRecordExtractor",
            "class_name": "example.InvoiceExtractor",
            "field_path": ["Items"]
        }),
    )
}

fn with_invoice_overlay() {
    static REGISTERED: std::sync::LazyLock<()> = std::sync::LazyLock::new(|| {
        let overlay = fixture_overlay(
            &invoice_source(),
            json!([{
                "op": "substitute",
                "class_name": "example.InvoiceExtractor",
                "with": {"type":"CustomRecordExtractor", "class_name":"runnel.ext.dotnet_dates"},
                "copy": ["field_path"]
            }]),
        );
        assert!(runnel_core::register_manifest_adaptation(
            std::sync::Arc::new(OverlaySet {
                overlays: vec![overlay]
            })
        ));
    });
    std::sync::LazyLock::force(&REGISTERED);
}

/// Answers the one page of one URL with `body`, and counts the requests.
struct PagePort {
    url: String,
    body: Vec<u8>,
    requests: usize,
}

impl execution::HttpPort for PagePort {
    fn send(
        &mut self,
        request: &execution::HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<execution::HttpResponse, execution::ExecutionError> {
        self.requests += 1;
        assert_eq!(request.url, self.url);
        Ok(execution::HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: self.body.clone(),
        })
    }
}

struct NoSecrets;

impl execution::SecretPort for NoSecrets {
    fn access(
        &mut self,
        _: &str,
        _: Duration,
    ) -> Result<execution::SecretValue, execution::ExecutionError> {
        panic!("the fixture has no secrets")
    }
}

#[derive(Default)]
struct Sink(Vec<Value>);

impl execution::RecordSink for Sink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), execution::ExecutionError> {
        self.0.extend_from_slice(records);
        Ok(())
    }
}

/// Load `source` under `allow_adaptations`, which applies the fixture overlay,
/// then run the one page of `stream` against `body`. Returns the records it emitted.
fn one_page(connector: &str, stream: &str, source: &[u8], url: &str, body: &Value) -> Vec<Value> {
    with_invoice_overlay();
    let root = std::env::temp_dir().join(format!(
        "runnel-fixture-overlay-{connector}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("source.json");
    std::fs::write(&path, source).unwrap();
    let connection = json!({
        "id": connector,
        "streams": [{"name": stream, "sync_mode": "full_refresh"}]
    });
    // Strict policy leaves the fixture's custom class unsupported.
    assert!(load_source_execution(&path, connection.clone()).is_err());
    let loaded = ManifestPolicy::AllowAdaptations
        .scoped(|| load_source_execution(&path, connection))
        .unwrap();
    assert_eq!(
        loaded
            .applied_overlay
            .as_ref()
            .map(|metadata| metadata.connector.as_str()),
        Some(connector)
    );
    let mut http = PagePort {
        url: url.to_owned(),
        body: serde_json::to_vec(body).unwrap(),
        requests: 0,
    };
    let mut sink = Sink::default();
    loaded
        .plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut execution::SystemClock::default(),
            &mut sink,
            &execution::Limits::default(),
            execution::Mode::Read,
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(http.requests, 1);
    std::fs::remove_dir_all(root).unwrap();
    sink.0
}

#[test]
#[ignore = "FINDING: an overlay adapted a manifest in the Airbyte format as the loader read it; no loader reads that format any more, so an overlay has nothing to adapt at load time (owner decision: the importer would have to apply it)"]
fn supplied_overlay_pages_dotnet_dates_with_the_offset_added_before_utc() {
    let records = one_page(
        "fixture-source",
        "invoices",
        &invoice_source(),
        "https://fixture.invalid/invoices",
        &json!({"Items": [
            {"Id": "1", "Created": "/Date(1700000000000)/", "Changed": {"At": "/Date(1700000000000+0100)/"}, "Note": "no date"}
        ]}),
    );
    // 1700000000 seconds is 2023-11-14T22:13:20Z. The +0100 offset moves the instant one hour
    // on and is then labelled +00:00: the upstream quirk, kept on purpose.
    assert_eq!(
        records,
        vec![json!({
            "Id": "1",
            "Created": "2023-11-14T22:13:20+00:00",
            "Changed": {"At": "2023-11-14T23:13:20+00:00"},
            "Note": "no date"
        })]
    );
}

#[test]
fn directory_loader_reads_valid_overlays_and_rejects_bad_or_duplicate_digests() {
    let root = std::env::temp_dir().join(format!("runnel-overlay-dir-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let first_digest = "a".repeat(64);
    let second_digest = "b".repeat(64);
    let overlay = |connector: &str, digest: &str| {
        serde_json::to_string(&json!({
            "connector": connector,
            "manifest_sha256": digest,
            "label": "diverges",
            "note": "Directory test overlay.",
            "ops": [{"op": "replace", "path": "/value", "value": "adapted"}]
        }))
        .unwrap()
    };

    std::fs::write(root.join("a.json"), overlay("source-a", &first_digest)).unwrap();
    std::fs::write(root.join("b.json"), overlay("source-b", &second_digest)).unwrap();
    std::fs::write(root.join("ignore.txt"), "not json").unwrap();
    let loaded = OverlaySet::from_directory(&root).unwrap();
    assert_eq!(loaded.overlays.len(), 2);

    std::fs::write(root.join("dup.json"), overlay("source-dup", &first_digest)).unwrap();
    let duplicate = OverlaySet::from_directory(&root).err().unwrap();
    assert!(
        duplicate.contains("duplicate manifest SHA-256"),
        "{duplicate}"
    );
    std::fs::remove_file(root.join("dup.json")).unwrap();

    std::fs::write(root.join("bad.json"), overlay("source-bad", "not-a-sha256")).unwrap();
    let invalid = OverlaySet::from_directory(&root).err().unwrap();
    assert!(invalid.contains("invalid manifest SHA-256"), "{invalid}");

    std::fs::remove_dir_all(&root).unwrap();
}
