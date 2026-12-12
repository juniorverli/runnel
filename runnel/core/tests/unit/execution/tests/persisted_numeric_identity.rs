use super::*;
use sha2::Digest;

const ROUNDED_ID: u64 = 9_007_199_254_740_995;

#[test]
fn safe_partition_hashes_retain_their_historical_bytes_and_decimal_equivalence() {
    for text in [
        r#"{"id":1}"#,
        r#"{"id":1.0}"#,
        r#"{"id":1e0}"#,
        r#"{"id":9007199254740996}"#,
        r#"{"id":"9007199254740995"}"#,
    ] {
        let partition = serde_json::from_str::<Value>(text).unwrap();
        let legacy = serde_json_canonicalizer::to_vec(&partition).unwrap();
        let expected = hex::encode(sha2::Sha256::digest(legacy));
        assert_eq!(
            super::super::cursor::partition_state_key(partition.as_object().unwrap()).unwrap(),
            expected
        );
    }
}

fn partitioned_child_plan() -> ExecutionPlan {
    partitioned_child_plan_for(false, "incremental")
}

fn partitioned_child_plan_for(dependency: bool, mode: &str) -> ExecutionPlan {
    let (mut source, mut connection) = documents();
    let mut parent = stream("parents");
    if dependency {
        parent["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor","cursor_field":"updated","datetime_format":"%Y-%m-%d",
            "start_datetime":"2026-09-01"
        });
    }
    let mut child = stream("children");
    child["retriever"]["requester"]["path"] = json!("children/{{ stream_partition.parent_id }}");
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter","parent_stream_configs":[{
            "type":"ParentStreamConfig","stream":parent.clone(),"parent_key":"id","partition_field":"parent_id"
        }]
    });
    if dependency {
        child["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
            json!(true);
    }
    child["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since"}
    });
    source["streams"] = json!([parent, child]);
    source["check"]["stream_names"] = json!(["children"]);
    connection["streams"] = json!([{"name":"children","sync_mode":mode}]);
    compile(&source, &connection).unwrap()
}

#[test]
fn a_rounded_incremental_partition_is_refused_before_child_access_or_candidate_publication() {
    for dependency in [false, true] {
        for existing_state in [false, true] {
            let plan = partitioned_child_plan_for(dependency, "incremental");
            let legacy_key = hex::encode(sha2::Sha256::digest(
                serde_json_canonicalizer::to_vec(&json!({"parent_id":ROUNDED_ID})).unwrap(),
            ));
            let previous = if existing_state {
                BTreeMap::from([(plan.selected[0], json!({legacy_key:"2026-09-27"}))])
            } else {
                BTreeMap::new()
            };
            let mut http = Http::new(vec![
                (
                    200,
                    json!({"items":[{"id":ROUNDED_ID,"updated":"2026-09-26"}]}),
                ),
                (200, json!({"items":[{"id":1,"date":"2026-09-26"}]})),
            ]);
            let mut sink = Sink::default();
            let result = plan.execute_from_state(
                &mut http,
                &mut Secrets::default(),
                &mut Time::default(),
                &mut sink,
                &Limits::default(),
                previous.clone(),
            );
            assert_eq!(result.err(), Some(ExecutionError::Configuration));
            assert_eq!(
                http.requests.len(),
                1,
                "only the parent that supplies the ID is accessed"
            );
            assert!(http.requests[0].url.ends_with("/parents"));
            assert_eq!(http.replies.len(), 1, "the child response remains unused");
            assert!(sink.pages.is_empty());
            if existing_state {
                assert_eq!(
                    previous[&plan.selected[0]]
                        .as_object()
                        .unwrap()
                        .values()
                        .next()
                        .unwrap(),
                    "2026-09-27"
                );
            }
        }
    }
}

#[test]
fn an_identifier_supplied_as_a_string_remains_usable_for_incremental_partitions() {
    let plan = partitioned_child_plan();
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":ROUNDED_ID.to_string()}]})),
        (200, json!({"items":[{"id":1,"date":"2026-09-26"}]})),
    ]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(http.requests.len(), 2);
    assert!(
        http.requests[1]
            .url
            .contains(&format!("/children/{ROUNDED_ID}"))
    );
    assert_eq!(
        outcome.next_cursor_states[&plan.selected[0]]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap(),
        "2026-09-26"
    );
    assert_eq!(sink.pages[0].1, [json!({"id":1,"date":"2026-09-26"})]);
}

#[test]
fn a_full_refresh_with_a_cursor_keeps_ordinary_numeric_partition_extraction() {
    let plan = partitioned_child_plan_for(false, "full_refresh");
    let mut http = Http::new(vec![
        (200, json!({"items":[{"id":ROUNDED_ID}]})),
        (200, json!({"items":[{"id":1,"date":"2026-09-26"}]})),
    ]);
    let mut sink = Sink::default();
    let outcome = plan
        .execute_from_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(http.requests.len(), 2);
    assert_eq!(sink.pages[0].1, [json!({"id":1,"date":"2026-09-26"})]);
    assert!(outcome.next_cursor_states.is_empty());
}

#[derive(Default)]
struct IdentityControl {
    lookups: usize,
    claims: usize,
}
impl LeaseSupervisor for IdentityControl {
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
        Ok(())
    }
    fn bound_timeout(&self, _: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        Ok(timeout)
    }
    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<()> {
        Ok(())
    }
    fn source_job_run_id(&self) -> Option<&str> {
        Some("numeric-identity")
    }
    fn read_source_job_record(
        &mut self,
        _: &str,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        self.lookups += 1;
        Ok(None)
    }
    fn compare_and_swap_source_job_record(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<u64> {
        self.claims += 1;
        Err(ExecutionError::SourceJobControl)
    }
}

#[test]
fn rounded_async_partition_and_request_id_fail_before_job_lookup_claim_or_creation() {
    for unsafe_request in [false, true] {
        let (mut source, connection) = async_documents();
        if unsafe_request {
            source["streams"][0]["retriever"]["creation_requester"]["request_body_json"] = json!({
                "jsonrpc":"2.0","method":"startExport","id":ROUNDED_ID
            });
        } else {
            source["streams"][0]["retriever"]["partition_router"] = json!({
                "type":"ListPartitionRouter","values":[ROUNDED_ID],"cursor_field":"account_id"
            });
        }
        let plan = compile(&source, &connection).unwrap();
        let mut control = IdentityControl::default();
        let mut http = Http::new(vec![(200, json!({"id":"would-create-job"}))]);
        let mut sink = Sink::default();
        let result = plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            Some(&mut control),
            None,
        );
        assert_eq!(
            result.err(),
            Some(ExecutionError::Configuration),
            "unsafe_request={unsafe_request}"
        );
        assert_eq!((control.lookups, control.claims), (0, 0));
        assert!(http.requests.is_empty());
        assert_eq!(http.replies.len(), 1);
        assert!(sink.pages.is_empty());
    }
}
