//! An overlay may bind a record extractor to a Runnel extension class, and the manifest compiles and runs once the
//! overlay applies. The test registers the independent fixture overlay first. It is this binary's only test, so the
//! process-wide registration cannot race another test.
use runnel_airbyte::OverlaySet;
use runnel_core::execution;
use runnel_core::{load_source_execution, overlay_metadata};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
struct FixturePorts {
    requests: usize,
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

#[test]
#[ignore = "FINDING: an overlay adapted a manifest in the Airbyte format as the loader read it; no loader reads that format any more, so an overlay has nothing to adapt at load time (owner decision: the importer would have to apply it)"]
fn extension_class_through_an_overlay_compiles() {
    let overlay = include_str!("fixtures/manifest-policy/extension-overlay.json");
    assert!(runnel_core::register_manifest_adaptation(Arc::new(
        OverlaySet::from_texts(&[overlay])
    )));
    let bytes: &[u8] = include_bytes!("fixtures/manifest-policy/extension-source.json");
    let candidate = overlay_metadata(bytes).expect("the extension overlay hash must match");
    assert_eq!(candidate.connector, "independent-extension-fixture");
    assert_eq!(candidate.label, "diverges");
    let root = std::env::temp_dir().join(format!(
        "runnel-extension-overlay-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let source = root.join("source.json");
    std::fs::write(&source, bytes).unwrap();
    let connection = json!({
        "id":"extension-fixture",
        "streams":[{"name":"items","sync_mode":"full_refresh"}]
    });
    // Strict policy never applies the overlay, so the custom class stays refused.
    let refused = load_source_execution(&source, connection.clone())
        .err()
        .expect("strict source load must refuse the custom extractor");
    assert!(
        refused
            .0
            .iter()
            .any(|error| error.code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
        "{refused}"
    );
    let loaded = runnel_core::ManifestPolicy::AllowAdaptations
        .scoped(|| load_source_execution(&source, connection))
        .unwrap();
    assert_eq!(loaded.applied_overlay.as_ref(), Some(&candidate));
    let mut http = FixturePorts::default();
    let mut secrets = FixturePorts::default();
    let mut sink = FixtureSink::default();
    loaded
        .plan
        .execute(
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
    assert_eq!(sink.0, vec![json!({"id":7})]);
    std::fs::remove_dir_all(root).unwrap();
}
