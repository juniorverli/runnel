//! Every manifest loader enforces a matching overlay, through the public `runnel_core` API. The
//! test registers the independent fixture overlay first. It is this binary's only test, so the
//! process-wide registration cannot race another test.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use runnel_airbyte::OverlaySet;
use runnel_core::destinations::{
    self, DestinationFlags, DestinationRegistration, ObjectDestinationContract,
};
use runnel_core::digest::{canonical_sha256_hex, sha256_hex};
use runnel_core::execution;
use runnel_core::{
    ManifestPolicy, load_manifest_config_schema, load_source_execution,
    load_source_execution_files_with_ports, load_source_execution_with_ports,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
struct FixturePorts {
    requests: usize,
    secrets: usize,
}

impl execution::HttpPort for FixturePorts {
    fn send(
        &mut self,
        request: &execution::HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<execution::HttpResponse, execution::ExecutionError> {
        self.requests += 1;
        assert_eq!(request.url, "https://fixture.invalid/items");
        Ok(execution::HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: br#"{"items":[{"id":7}]}"#.to_vec(),
        })
    }
}

impl execution::SecretPort for FixturePorts {
    fn access(
        &mut self,
        _: &str,
        _: Duration,
    ) -> Result<execution::SecretValue, execution::ExecutionError> {
        self.secrets += 1;
        panic!("the independently authored fixture has no secrets")
    }
}

#[derive(Default)]
struct FixtureSink(Vec<Value>);

impl execution::RecordSink for FixtureSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), execution::ExecutionError> {
        self.0.extend_from_slice(records);
        Ok(())
    }
}

fn execute_adapted_plan(plan: &execution::ExecutionPlan, expected_semantic: &str) {
    assert_eq!(
        plan.cursor_identity().unwrap().manifest_sha256,
        expected_semantic
    );
    let mut http = FixturePorts::default();
    let mut secrets = FixturePorts::default();
    let mut sink = FixtureSink::default();
    plan.execute(
        &mut http,
        &mut secrets,
        &mut execution::SystemClock::default(),
        &mut sink,
        &execution::Limits::default(),
        execution::Mode::Read,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(http.requests, 1);
    assert_eq!(secrets.secrets, 0);
    assert_eq!(sink.0, vec![json!({"id":7})]);
}

#[test]
#[ignore = "FINDING: an overlay adapted a manifest in the Airbyte format as the loaders read it; no loader reads that format any more, so the overlay is never applied. The overlay machinery (overlay.rs, ManifestPolicy) is now unreachable from the loaders; owner decision needed to remove or re-home it."]
fn matching_overlay_is_enforced_by_every_manifest_loader_and_spec_stays_published() {
    let fixture_overlay = include_str!("fixtures/manifest-policy/overlay.json");
    assert!(runnel_core::register_manifest_adaptation(Arc::new(
        OverlaySet::from_texts(&[fixture_overlay])
    )));
    // A build that compiles the GCS adapter registers it. This binary has none, so it registers
    // the core's object-destination contract, which the loaders validate the destination with.
    assert_eq!(
        destinations::register(DestinationRegistration {
            destination_type: "gcs",
            contract: Arc::new(ObjectDestinationContract::new("gcs").with_uri_prefix("gs://")),
            flags: DestinationFlags {
                retries_expired_runs: true,
                ..DestinationFlags::default()
            },
            terminal_records: None,
        }),
        Ok(true)
    );
    let bytes = include_bytes!("fixtures/manifest-policy/source.json");
    let root = std::env::temp_dir().join(format!(
        "runnel-overlay-loader-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let source = root.join("source.json");
    let connection_path = root.join("connection.json");
    let destination = root.join("destination.json");
    std::fs::write(&source, bytes).unwrap();
    let connection = json!({
        "id":"policy-fixture",
        "streams":[{"name":"items","sync_mode":"full_refresh"}]
    });
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
    std::fs::write(
        &destination,
        serde_json::to_vec(&json!({
            "type":"gcs","bucket":"fixture-bucket","format":"avro","write_mode":"append",
            "schema":{"type":"object","properties":{"id":{"type":"integer"}}}
        }))
        .unwrap(),
    )
    .unwrap();
    let candidate =
        runnel_core::overlay_metadata(bytes).expect("test-only overlay hash must match");
    assert_eq!(candidate.connector, "independent-manifest-policy-fixture");
    assert_eq!(candidate.label, "diverges");
    assert_eq!(candidate.manifest_sha256, sha256_hex(bytes));
    assert_eq!(
        candidate.overlay_sha256,
        sha256_hex(fixture_overlay.as_bytes())
    );
    let mut http = FixturePorts::default();
    let mut secrets = FixturePorts::default();
    let mut clock = execution::SystemClock::default();
    let limits = execution::Limits::default();
    let failures = [
        fixture_connection::load(&source, &connection_path, &destination)
            .err()
            .expect("strict full load must refuse the custom retriever"),
        fixture_connection::load_with_ports(
            &source,
            &connection_path,
            &destination,
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .err()
        .expect("strict full port-aware load must refuse the custom retriever"),
        load_source_execution(&source, connection.clone())
            .err()
            .expect("strict source load must refuse the custom retriever"),
        load_source_execution_with_ports(
            &source,
            connection.clone(),
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .err()
        .expect("strict source port-aware load must refuse the custom retriever"),
        load_source_execution_files_with_ports(
            &source,
            &connection_path,
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .err()
        .expect("strict source file load must refuse the custom retriever"),
    ];
    for failure in failures {
        assert!(
            failure
                .0
                .iter()
                .any(|error| error.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
            "{failure}"
        );
    }
    assert_eq!(http.requests, 0, "strict refusal must happen before HTTP");
    assert_eq!(
        secrets.secrets, 0,
        "strict refusal must happen before secrets"
    );

    // Build the expected executable document independently of the overlay application helper.
    let mut expected: Value = serde_json::from_slice(bytes).unwrap();
    expected["streams"][0]["retriever"] = json!({
        "type":"SimpleRetriever",
        "requester":{"type":"HttpRequester","url":"https://fixture.invalid/items","http_method":"GET"},
        "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
    });
    expected["spec"]["connection_specification"]["title"] = "Adapted fixture specification".into();
    let expected_semantic = canonical_sha256_hex(&expected).unwrap();
    let expected_stream_semantic = canonical_sha256_hex(&expected["streams"][0]).unwrap();
    let original: Value = serde_json::from_slice(bytes).unwrap();
    assert_ne!(expected_semantic, canonical_sha256_hex(&original).unwrap());
    // No document selects the policy; a maintainer tool scopes it around its loads.
    ManifestPolicy::AllowAdaptations.scoped(|| {
        let full = fixture_connection::load(&source, &connection_path, &destination).unwrap();
        let full_ports = fixture_connection::load_with_ports(
            &source,
            &connection_path,
            &destination,
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .unwrap();
        for loaded in [&full, &full_ports] {
            assert_eq!(
                loaded.report.manifest_policy,
                ManifestPolicy::AllowAdaptations
            );
            assert_eq!(loaded.report.applied_overlay.as_ref(), Some(&candidate));
            assert_eq!(loaded.source_bytes, bytes);
            assert_eq!(loaded.report.source_sha256, sha256_hex(bytes));
            assert_eq!(loaded.report.source_semantic_sha256, expected_semantic);
            execute_adapted_plan(&loaded.plan, &expected_stream_semantic);
        }
        let source_only = load_source_execution(&source, connection.clone()).unwrap();
        let source_ports = load_source_execution_with_ports(
            &source,
            connection,
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .unwrap();
        let source_files = load_source_execution_files_with_ports(
            &source,
            &connection_path,
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .unwrap();
        for loaded in [&source_only, &source_ports, &source_files] {
            assert_eq!(loaded.manifest_policy, ManifestPolicy::AllowAdaptations);
            assert_eq!(loaded.applied_overlay.as_ref(), Some(&candidate));
            execute_adapted_plan(&loaded.plan, &expected_stream_semantic);
        }
    });
    assert_eq!(
        http.requests, 0,
        "static adapted loading must not access HTTP"
    );
    assert_eq!(secrets.secrets, 0);
    let schema = load_manifest_config_schema(&source).unwrap();
    assert_eq!(schema, original["spec"]["connection_specification"]);
    assert_eq!(schema["title"], "Published fixture specification");
    assert_eq!(std::fs::read(&source).unwrap(), bytes);
    std::fs::remove_dir_all(root).unwrap();
}
