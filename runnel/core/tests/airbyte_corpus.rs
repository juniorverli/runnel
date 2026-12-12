#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

use chrono::{DateTime, TimeZone, Utc};
mod common;

use runnel_core::commit::{CasResult, CommitControlPort, CommitError, ObjectRef, VersionedObject};
use runnel_core::execution::{
    Clock, CompletingRecordSink, DiscardSink, ExecutionError, HttpMethod, HttpPort, HttpRequest,
    HttpResponse, Limits, Mode, RecordSink, SecretPort, SecretValue,
};
use serde_json::json;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    path::Path,
    rc::Rc,
    time::{Duration, Instant},
};

struct FixtureHttp {
    source: &'static str,
    requests: usize,
}
fn has_query(request: &HttpRequest, key: &str, expected: &str) -> bool {
    url::Url::parse(&request.url).is_ok_and(|url| {
        url.query_pairs()
            .any(|(name, value)| name == key && value == expected)
    })
}
fn omits_query(request: &HttpRequest, key: &str) -> bool {
    url::Url::parse(&request.url).is_ok_and(|url| url.query_pairs().all(|(name, _)| name != key))
}
impl HttpPort for FixtureHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert_eq!(request.method, HttpMethod::Get);
        assert!(request.body.is_none());
        self.requests += 1;
        let body =
            match self.source {
                "source-orrery" => {
                    let route = request.url.split('?').next().unwrap_or_default();
                    assert_eq!(
                        route, "https://orrery.example.invalid/api/v1/bodies/halcyon",
                        "unexpected fixture route"
                    );
                    json!({"id":1,"name":"halcyon"})
                }
                "source-lumen-daily" => {
                    assert!(
                        request
                            .url
                            .starts_with("https://lumen.example.invalid/daily")
                    );
                    assert!(
                        has_query(request, "api_key", "fixture-secret-value"),
                        "daily frames API key query missing"
                    );
                    assert!(
                        has_query(request, "start_date", "2026-09-01"),
                        "daily frames cursor start query missing"
                    );
                    json!({"date":"2026-09-01"})
                }
                "source-brindle-registry" => {
                    assert!(request.url.starts_with(
                        "https://brindle.example.invalid/registry/licences/events.json"
                    ));
                    assert!(
                        omits_query(request, "skip"),
                        "registry initial offset should be omitted"
                    );
                    assert!(
                        has_query(request, "limit", "1000"),
                        "registry page-size query missing"
                    );
                    json!({"results":[{"event_id":"fixture-1"}]})
                }
                "source-tallyman-rates" => {
                    assert!(request.url.starts_with(
                        "https://tallyman.example.invalid/api/historical/2026-09-01.json"
                    ));
                    assert!(
                        has_query(request, "app_id", "fixture-secret-value"),
                        "rates application identifier query missing"
                    );
                    assert!(
                        has_query(request, "base", "USD"),
                        "rates base query missing"
                    );
                    json!({"base":"USD","rates":{},"timestamp":1788210000})
                }
                "source-fennel-air" => {
                    assert!(
                        request
                            .url
                            .starts_with("https://fennel.example.invalid/v3/instruments")
                    );
                    assert!(
                        request
                            .headers
                            .get("x-api-key")
                            .is_some_and(|value| value == "fixture-secret-value"),
                        "air-quality API key header missing"
                    );
                    assert!(
                        has_query(request, "page", "1"),
                        "air-quality page query missing"
                    );
                    assert!(
                        has_query(request, "limit", "1000"),
                        "air-quality page-size query missing"
                    );
                    assert!(
                        has_query(request, "countries_id", "1"),
                        "air-quality country partition query missing"
                    );
                    json!({"results":[{"id":1}]})
                }
                _ => panic!("unknown corpus source fixture"),
            };
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&body).expect("fixture serializes"),
        })
    }
}
#[derive(Default)]
struct FixtureSecrets {
    accesses: Vec<String>,
}
impl SecretPort for FixtureSecrets {
    fn access(
        &mut self,
        resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        assert!(resource.starts_with("projects/runnel-corpus/secrets/"));
        self.accesses.push(resource.into());
        Ok(SecretValue {
            version: resource.into(),
            value: "fixture-secret-value".into(),
        })
    }
}
struct FixtureClock {
    now: DateTime<Utc>,
    started: Instant,
}
#[derive(Default)]
struct Records(Vec<serde_json::Value>);
impl RecordSink for Records {
    fn page(&mut self, _: usize, records: &[serde_json::Value]) -> Result<(), ExecutionError> {
        self.0.extend_from_slice(records);
        Ok(())
    }
}

fn expected_record(source: &str) -> serde_json::Value {
    match source {
        "source-orrery" => json!({"id":1,"name":"halcyon"}),
        "source-lumen-daily" => json!({"date":"2026-09-01"}),
        "source-brindle-registry" => json!({"event_id":"fixture-1"}),
        "source-tallyman-rates" => json!({"base":"USD","rates":{},"timestamp":1788210000}),
        "source-fennel-air" => json!({"id":1}),
        _ => panic!("unknown corpus source fixture"),
    }
}
/// The records with the identity of the run that wrote them taken out: the run in
/// `_runnel_metadata_json`, the load time and the raw id, which two runs of one source stamp each their own. Nothing else
/// in a record may differ.
fn without_run_identity(records: &[serde_json::Value]) -> Vec<serde_json::Value> {
    records
        .iter()
        .map(|record| {
            let mut record = record.clone();
            if let Some(object) = record.as_object_mut() {
                object.remove("_runnel_loaded_at");
                object.remove("_runnel_raw_id");
            }
            if let Some(meta) = record.get_mut("_runnel_metadata_json") {
                let mut parsed: serde_json::Value =
                    serde_json::from_str(meta.as_str().expect("the metadata is a JSON string"))
                        .expect("the metadata parses");
                if let Some(object) = parsed.as_object_mut() {
                    object.remove("run_id");
                }
                *meta = serde_json::Value::String(parsed.to_string());
            }
            record
        })
        .collect()
}
struct ReferenceSink {
    run_id: String,
    attempt_id: String,
    records: Rc<RefCell<Vec<serde_json::Value>>>,
}
impl RecordSink for ReferenceSink {
    fn page(
        &mut self,
        _stream_index: usize,
        records: &[serde_json::Value],
    ) -> Result<(), ExecutionError> {
        self.records.borrow_mut().extend_from_slice(records);
        Ok(())
    }
}
impl CompletingRecordSink for ReferenceSink {
    fn finish(self) -> Result<Vec<ObjectRef>, ExecutionError> {
        let records = self.records.borrow().len() as u64;
        Ok(vec![ObjectRef {
            path: format!(
                "staging/source-tallyman-rates/{}/{}/stream-00000/part-00000.avro",
                self.run_id, self.attempt_id
            ),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: records.saturating_mul(16),
            records,
        }])
    }
}
#[derive(Default)]
struct ReferenceControl {
    objects: BTreeMap<String, VersionedObject>,
    generation: u64,
}
impl CommitControlPort for ReferenceControl {
    fn read(
        &mut self,
        path: &str,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        if self.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        self.generation += 1;
        let generation = self.generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        let actual = self.objects.get(path).map(|object| object.generation);
        if actual != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.generation += 1;
        let generation = self.generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(
        &mut self,
        _object: &ObjectRef,
        _timeout: Duration,
    ) -> Result<(), CommitError> {
        Ok(())
    }
}
impl Clock for FixtureClock {
    fn now(&self) -> DateTime<Utc> {
        self.now
    }
    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
    fn sleep(&mut self, _duration: Duration) {}
}

#[test]
fn in_repository_airbyte_format_corpus_validates_and_runs_against_offline_fixtures() {
    common::register_objects();
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let root = workspace.join("dev/corpus/airbyte-format");
    let manifests = [
        "source-orrery",
        "source-lumen-daily",
        "source-brindle-registry",
        "source-tallyman-rates",
        "source-fennel-air",
    ];
    for source in manifests {
        let manifest = root.join("manifests").join(format!("{source}.yaml"));
        assert!(
            manifest.is_file(),
            "missing corpus manifest for {source}: {}",
            manifest.display()
        );

        let examples = root.join("examples").join(source);
        let configuration = fixture_connection::load(
            &manifest,
            &examples.join("connection.yaml"),
            &examples.join("destination.yaml"),
        )
        .unwrap_or_else(|failure| {
            panic!("whole manifest validation failed for {source}: {failure}")
        });
        let mut http = FixtureHttp {
            source,
            requests: 0,
        };
        let mut secrets = FixtureSecrets::default();
        let mut clock = FixtureClock {
            now: Utc.with_ymd_and_hms(2026, 9, 28, 12, 0, 0).unwrap(),
            started: Instant::now(),
        };
        let mut sink = DiscardSink;
        let outcome = configuration
            .plan
            .execute(
                &mut http,
                &mut secrets,
                &mut clock,
                &mut sink,
                &Limits::default(),
                Mode::Sample { pages: 1 },
                &BTreeMap::new(),
            )
            .unwrap_or_else(|error| {
                panic!("offline fixture execution failed for {source}: {error}")
            });
        assert_eq!(
            http.requests, 1,
            "expected one deterministic request for {source}"
        );
        assert_eq!(outcome.report.requests, 1);
        assert_eq!(outcome.report.pages, 1);
        assert_eq!(
            outcome.report.records, 1,
            "expected one selected record for {source}"
        );
        assert_eq!(
            outcome.report.schemas_validated, 1,
            "expected schema validation for {source}"
        );
        let expected_secret = match source {
            "source-lumen-daily" => Some("projects/runnel-corpus/secrets/lumen-api-key/versions/1"),
            "source-tallyman-rates" => {
                Some("projects/runnel-corpus/secrets/tallyman-app-id/versions/1")
            }
            "source-fennel-air" => Some("projects/runnel-corpus/secrets/fennel-api-key/versions/1"),
            _ => None,
        };
        assert_eq!(
            secrets.accesses.len(),
            usize::from(expected_secret.is_some())
        );
        if let Some(expected) = expected_secret {
            assert_eq!(secrets.accesses[0], expected);
        }

        // A source-only plan checks raw source semantics; the destination plan
        // checks mapping separately. Both use the incremental-capable entrypoint.
        let source_connection = serde_saphyr::from_str(
            &std::fs::read_to_string(examples.join("connection.yaml")).unwrap(),
        )
        .unwrap();
        // The corpus manifest is importer input: the loader reads the manifest the importer makes.
        let converted_dir =
            std::env::temp_dir().join(format!("runnel-corpus-{source}-{}", std::process::id()));
        std::fs::create_dir_all(&converted_dir).unwrap();
        let converted = converted_dir.join(format!("{source}.yaml"));
        std::fs::copy(&manifest, &converted).unwrap();
        fixture_connection::native::nativize(&converted);
        let source_configuration =
            runnel_core::load_source_execution(&converted, source_connection).unwrap();
        let _ = std::fs::remove_dir_all(&converted_dir);
        for mode in [Mode::Read, Mode::Extract] {
            let mut http = FixtureHttp {
                source,
                requests: 0,
            };
            let mut clock = FixtureClock {
                now: Utc.with_ymd_and_hms(2026, 9, 1, 12, 0, 0).unwrap(),
                started: Instant::now(),
            };
            let mut records = Records::default();
            let plan = if matches!(mode, Mode::Read) {
                &source_configuration.plan
            } else {
                &configuration.plan
            };
            let outcome = plan
                .execute_from_state(
                    &mut http,
                    &mut FixtureSecrets::default(),
                    &mut clock,
                    &mut records,
                    &Limits::default(),
                    BTreeMap::new(),
                )
                .unwrap_or_else(|error| panic!("record fixture failed for {source}: {error:?}"));
            assert_eq!(http.requests, 1, "terminal fixture page for {source}");
            assert_eq!(outcome.report.records, 1);
            assert_eq!(outcome.report.schemas_validated, 1);
            if matches!(mode, Mode::Read) {
                assert_eq!(
                    records.0,
                    vec![expected_record(source)],
                    "source records for {source}"
                );
            } else {
                assert_eq!(records.0.len(), 1);
                let payload: serde_json::Value = serde_json::from_str(
                    records.0[0]["_runnel_data_json"]
                        .as_str()
                        .expect("canonical unmapped source payload"),
                )
                .unwrap();
                assert_eq!(
                    payload,
                    expected_record(source),
                    "mapped payload for {source}"
                );
            }
            match source {
                "source-lumen-daily" => assert_eq!(
                    outcome.next_cursor_states.values().collect::<Vec<_>>(),
                    vec![&json!("2026-09-01")]
                ),
                "source-tallyman-rates" => assert_eq!(
                    outcome.next_cursor_states.values().collect::<Vec<_>>(),
                    vec![&json!(1788210000)]
                ),
                _ => assert!(outcome.next_cursor_states.is_empty()),
            }
        }

        if source == "source-tallyman-rates" {
            let variants = [
                (
                    "connection-full-refresh.yaml",
                    "destination-full-refresh.yaml",
                    false,
                ),
                (
                    "connection-incremental.yaml",
                    "destination-incremental.yaml",
                    true,
                ),
            ];
            let mut reference_records = None;
            let mut reference_identity = None;
            let mut control = ReferenceControl::default();
            for (connection_file, destination_file, incremental) in variants {
                let configuration = fixture_connection::load(
                    &manifest,
                    &examples.join(connection_file),
                    &examples.join(destination_file),
                )
                .unwrap_or_else(|failure| {
                    panic!("reference-run configuration failed for {connection_file}: {failure}")
                });
                assert_eq!(configuration.connection_id, "source-tallyman-rates");
                if let Some(identity) = &reference_identity {
                    assert_eq!(&configuration.output_identity, identity);
                } else {
                    reference_identity = Some(configuration.output_identity.clone());
                }
                let mut http = FixtureHttp {
                    source,
                    requests: 0,
                };
                let mut secrets = FixtureSecrets::default();
                let mut clock = FixtureClock {
                    now: Utc.with_ymd_and_hms(2026, 9, 28, 12, 0, 0).unwrap(),
                    started: Instant::now(),
                };
                let records = Rc::new(RefCell::new(Vec::new()));
                let run_id = if incremental {
                    "reference-incremental"
                } else {
                    "reference-full-refresh"
                };
                let attempt_id = format!("attempt-{run_id}");
                let outcome = configuration
                    .plan
                    .execute_and_commit_selected_streams(
                        &mut control,
                        "source-tallyman-rates",
                        run_id.into(),
                        attempt_id.clone(),
                        "fixture-worker",
                        runnel_core::commit::LeasePolicy::new(
                            Duration::from_secs(60),
                            Duration::from_secs(5),
                            Duration::from_secs(1),
                            Duration::from_secs(30),
                            Duration::from_secs(5),
                        )
                        .unwrap(),
                        &runnel_core::execution::NeverCancelled,
                        &mut http,
                        &mut secrets,
                        &mut clock,
                        ReferenceSink {
                            run_id: run_id.into(),
                            attempt_id,
                            records: Rc::clone(&records),
                        },
                        &Limits::default(),
                        &BTreeMap::new(),
                    )
                    .unwrap_or_else(|error| {
                        panic!("offline {connection_file} execution failed: {error:?}")
                    });
                assert_eq!(http.requests, 1);
                assert_eq!(outcome.outcome.report.records, 1);
                assert_eq!(records.borrow().len(), 1);
                assert_eq!(records.borrow()[0]["timestamp"], json!(1788210000));
                assert_eq!(
                    secrets.accesses,
                    vec!["projects/runnel-corpus/secrets/tallyman-app-id/versions/1"]
                );
                if incremental {
                    assert_eq!(
                        outcome.outcome.next_cursor_states.get(&0),
                        Some(&json!(1788210000))
                    );
                } else {
                    assert!(outcome.outcome.next_cursor_states.is_empty());
                }
                let current_records = without_run_identity(&records.borrow());
                if let Some(reference) = &reference_records {
                    assert_eq!(&current_records, reference);
                } else {
                    reference_records = Some(current_records);
                }
            }
            let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
                &control.objects["connections/source-tallyman-rates/commit-pointer.json"].bytes,
            )
            .expect("both reference runs must leave a valid commit pointer");
            assert_eq!(pointer.history.len(), 2);
            assert_eq!(
                pointer.history[0].source_mode,
                runnel_core::commit::SourceSyncMode::FullRefresh
            );
            assert_eq!(
                pointer.history[1].source_mode,
                runnel_core::commit::SourceSyncMode::Incremental
            );
            assert_eq!(pointer.history[0].run_id, "reference-full-refresh");
            assert_eq!(pointer.history[1].run_id, "reference-incremental");
            assert_eq!(pointer.streams.len(), 1);
            assert_eq!(pointer.streams.values().next().unwrap().objects.len(), 2);
            assert_eq!(pointer.cursor_states.len(), 1);
            assert_eq!(
                pointer.cursor_states.values().next().unwrap().value,
                json!(1788210000)
            );
        }
    }
}
