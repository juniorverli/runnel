use super::*;

fn authenticated_async_documents(session: bool) -> (Value, Value) {
    let (mut source, mut connection) = async_documents();
    source["streams"][0]["retriever"]["creation_requester"]["authenticator"] = if session {
        json!({
            "type":"SessionTokenAuthenticator",
            "login_requester":{"type":"HttpRequester","url":"https://auth.example.invalid/login"},
            "session_token_path":["token"],"expiration_duration":"PT2M",
            "request_authentication":{"type":"Bearer"}
        })
    } else {
        connection["secrets"] = json!({
            "client_id":"projects/test/secrets/key/versions/7",
            "client_secret":"projects/test/secrets/key/versions/7",
            "refresh_token":"projects/test/secrets/key/versions/7"
        });
        json!({
            "type":"OAuthAuthenticator","client_id":"{{ config['client_id'] }}",
            "client_secret":"{{ config['client_secret'] }}","refresh_token":"{{ config['refresh_token'] }}",
            "grant_type":"refresh_token","token_refresh_endpoint":"https://auth.example.invalid/token"
        })
    };
    (source, connection)
}

#[test]
fn async_durable_outcomes_precede_oauth_and_session_network_effects() {
    for session in [false, true] {
        for phase in [
            "creation_requester",
            "polling_requester",
            "download_target_requester",
            "download_requester",
            "ambiguous",
        ] {
            let (mut source, connection) = authenticated_async_documents(session);
            if phase == "download_target_requester" {
                source["streams"][0]["retriever"][phase] = json!({
                    "type":"HttpRequester","url":"https://api.example.invalid/exports/target"
                });
            }
            if phase != "ambiguous" {
                source["streams"][0]["retriever"][phase]["error_handler"] = json!({
                    "type":"DefaultErrorHandler","response_filters":[{
                        "type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"
                    }]
                });
            }
            let plan = compile(&source, &connection).unwrap();
            let mut replies = vec![(
                200,
                br#"{"access_token":"TOKEN","expires_in":3600,"token":"TOKEN"}"#.to_vec(),
            )];
            if phase != "ambiguous" && phase != "creation_requester" {
                replies.push((200, br#"{"id":"job-1"}"#.to_vec()));
                if matches!(phase, "download_target_requester" | "download_requester") {
                    replies.push((200, br#"{"status":"DONE","download_url":"https://files.example.invalid/report"}"#.to_vec()));
                }
            }
            if phase != "ambiguous" {
                replies.push((404, br#"{"message":"no report"}"#.to_vec()));
            }
            let mut first_http = AsyncHttp::new(replies);
            let mut control = AsyncControl {
                run_id: format!("{session}-{phase}"),
                ..Default::default()
            };
            let first = execute_async_fixture(
                &plan,
                &mut first_http,
                &mut Time::default(),
                &mut Sink::default(),
                &mut control,
                &Limits::default(),
            );
            assert_eq!(first.is_ok(), phase != "ambiguous");
            let expected = if phase == "ambiguous" {
                SourceJobStatus::Creating
            } else {
                SourceJobStatus::Skipped
            };
            let record =
                SourceJobRecord::decode(&control.records.values().next().unwrap().1).unwrap();
            assert_eq!(record.status, expected);
            let records_before = control.records.clone();
            let mut retry_http = AsyncHttp::new(Vec::new());
            let mut retry_sink = Sink::default();
            let retry = execute_async_fixture(
                &plan,
                &mut retry_http,
                &mut Time::default(),
                &mut retry_sink,
                &mut control,
                &Limits::default(),
            );
            if phase == "ambiguous" {
                assert_eq!(retry.err(), Some(ExecutionError::SourceJobControl));
            } else {
                retry.unwrap();
            }
            assert!(
                retry_http.requests.is_empty(),
                "session={session}, phase={phase}"
            );
            assert!(retry_sink.pages.iter().all(|(_, rows)| rows.is_empty()));
            assert_eq!(control.records, records_before);
        }
    }
}

#[test]
fn unsafe_async_numeric_identity_precedes_oauth_or_session_token_effects() {
    for session in [false, true] {
        let (mut source, connection) = authenticated_async_documents(session);
        source["streams"][0]["retriever"]["creation_requester"]["request_body_json"] = json!({
            "jsonrpc":"2.0","method":"startExport","id":9_007_199_254_740_995_u64
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = AsyncHttp::new(Vec::new());
        let mut control = AsyncControl {
            run_id: "unsafe-id".into(),
            ..Default::default()
        };
        let error = execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut Sink::default(),
            &mut control,
            &Limits::default(),
        )
        .err();
        assert_eq!(error, Some(ExecutionError::Configuration));
        assert!(http.requests.is_empty());
        assert!(control.records.is_empty());
    }
}

const ROTATING_SECRET: &str = "projects/test/secrets/refresh";

struct RotatingSecrets {
    values: BTreeMap<String, String>,
    latest: usize,
    begins: usize,
    writes: usize,
    claimed: bool,
}

impl RotatingSecrets {
    fn new() -> Self {
        Self {
            values: BTreeMap::from([
                (format!("{ROTATING_SECRET}/versions/1"), "OLD".into()),
                (format!("{ROTATING_SECRET}/versions/2"), "FRESH-TWO".into()),
            ]),
            latest: 2,
            begins: 0,
            writes: 0,
            claimed: false,
        }
    }
}

impl SecretPort for RotatingSecrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue> {
        let version = if resource.ends_with("/latest") {
            format!("{ROTATING_SECRET}/versions/{}", self.latest)
        } else {
            resource.to_owned()
        };
        Ok(SecretValue {
            value: self
                .values
                .get(&version)
                .cloned()
                .unwrap_or("CLIENT".into()),
            version,
        })
    }
    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        Some(self)
    }
}

impl SecretWritePort for RotatingSecrets {
    fn begin_rotation(&mut self, secret: &str, timeout: Duration) -> Result<SecretValue> {
        assert_eq!(secret, ROTATING_SECRET);
        assert!(!self.claimed);
        self.claimed = true;
        self.begins += 1;
        self.access(&format!("{secret}/versions/latest"), timeout)
    }
    fn finish_rotation(&mut self, _: &str, _: &str, _: Duration) -> Result<()> {
        assert!(self.claimed);
        self.claimed = false;
        Ok(())
    }
    fn add_version(&mut self, secret: &str, value: &str, _: Duration) -> Result<String> {
        self.latest += 1;
        self.writes += 1;
        let version = format!("{secret}/versions/{}", self.latest);
        self.values.insert(version.clone(), value.to_owned());
        Ok(version)
    }
}

#[derive(Default)]
struct PinnedAsyncControl {
    jobs: AsyncControl,
    pins: BTreeMap<String, String>,
    refuse_locator: bool,
    ambiguous_locator: bool,
    refuse_job_claim: bool,
}

impl LeaseSupervisor for PinnedAsyncControl {
    fn before_effect(&mut self, now: DateTime<Utc>) -> Result<()> {
        self.jobs.before_effect(now)
    }
    fn bound_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        self.jobs.bound_timeout(now, timeout)
    }
    fn record_secret_versions(
        &mut self,
        pins: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<()> {
        self.pins = pins.clone();
        Ok(())
    }
    fn source_job_run_id(&self) -> Option<&str> {
        self.jobs.source_job_run_id()
    }
    fn read_source_job_record(
        &mut self,
        key: &str,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        self.jobs.read_source_job_record(key, now, timeout)
    }
    fn compare_and_swap_source_job_record(
        &mut self,
        key: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<u64> {
        let is_locator = serde_json::from_slice::<Value>(&bytes)
            .unwrap()
            .get("kind")
            .is_some();
        if self.refuse_locator && is_locator
            || self.refuse_job_claim && !is_locator && expected.is_none()
        {
            return Err(ExecutionError::SourceJobControl);
        }
        let generation = self
            .jobs
            .compare_and_swap_source_job_record(key, expected, bytes, now, timeout)?;
        if self.ambiguous_locator && is_locator {
            return Err(ExecutionError::SourceJobControl);
        }
        Ok(generation)
    }
}

fn rotating_creation_documents() -> (Value, Value) {
    let (mut source, mut connection) = async_documents();
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["creation_requester"]["authenticator"] = json!({
        "type":"BearerAuthenticator","api_token":"{{ config['refresh_token'] }}"
    });
    retriever["polling_requester"]["authenticator"] = json!({
        "type":"OAuthAuthenticator","client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}","refresh_token":"{{ config['refresh_token'] }}",
        "grant_type":"refresh_token","token_refresh_endpoint":"https://auth.example.invalid/token",
        "refresh_token_updater":{"refresh_token_config_path":["refresh_token"]}
    });
    retriever["creation_requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler","response_filters":[{
            "type":"HttpResponseFilter","http_codes":[404],"action":"IGNORE"
        }]
    });
    connection["secrets"] = json!({
        "client_id":"projects/test/secrets/client/versions/1",
        "client_secret":"projects/test/secrets/client-secret/versions/1",
        "refresh_token":format!("{ROTATING_SECRET}/versions/1")
    });
    (source, connection)
}

fn execute_rotating_async(
    plan: &ExecutionPlan,
    http: &mut AsyncHttp,
    vault: &mut RotatingSecrets,
    control: &mut PinnedAsyncControl,
    limits: &Limits,
) -> Result<ExecutionOutcome> {
    let pins = control.pins.clone();
    plan.execute_with_cursor_state(
        http,
        vault,
        &mut Time::default(),
        &mut Sink::default(),
        limits,
        Mode::Extract,
        &pins,
        BTreeMap::new(),
        true,
        Some(control),
        None,
    )
}

fn rotated_grant(value: &str) -> (u16, Vec<u8>) {
    (
        200,
        serde_json::to_vec(
            &json!({"access_token":"ACCESS","expires_in":3600,"refresh_token":value}),
        )
        .unwrap(),
    )
}

#[test]
fn rotating_auxiliary_auth_hashes_fresh_creation_and_keeps_existing_pinned_job_identity() {
    use sha2::Digest;
    for adopt_legacy in [false, true] {
        for status in [
            SourceJobStatus::Skipped,
            SourceJobStatus::Creating,
            SourceJobStatus::Running,
        ] {
            let (source, connection) = rotating_creation_documents();
            let plan = compile(&source, &connection).unwrap();
            let mut vault = RotatingSecrets::new();
            let mut control = PinnedAsyncControl {
                jobs: AsyncControl {
                    run_id: format!("rotate-{status:?}"),
                    ..Default::default()
                },
                ..Default::default()
            };
            let mut replies = vec![rotated_grant("ROTATED-THREE")];
            match status {
                SourceJobStatus::Skipped => replies.push((404, br#"{}"#.to_vec())),
                SourceJobStatus::Running => {
                    replies.push((200, br#"{"id":"job-1"}"#.to_vec()));
                    replies.push((200, br#"{"status":"RUNNING"}"#.to_vec()));
                }
                SourceJobStatus::Creating => {}
                _ => unreachable!(),
            }
            let mut first_http = AsyncHttp::new(replies);
            let limits = Limits {
                pages: 1,
                ..Limits::default()
            };
            let first =
                execute_rotating_async(&plan, &mut first_http, &mut vault, &mut control, &limits);
            assert_eq!(first.is_ok(), status == SourceJobStatus::Skipped);
            assert_eq!((vault.begins, vault.writes), (1, 1));
            assert_eq!(
                control.pins["refresh_token"],
                format!("{ROTATING_SECRET}/versions/3")
            );
            let record = control
                .jobs
                .records
                .values()
                .find_map(|(_, bytes)| SourceJobRecord::decode(bytes).ok())
                .unwrap();
            assert_eq!(record.status, status);
            let create = &first_http.requests[1];
            assert_eq!(
                create
                    .2
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
                    .map(|(_, value)| value.as_str()),
                Some("Bearer ROTATED-THREE")
            );
            let shape = json!({"url":create.0,"method":create.1.as_str(),"headers":create.2,"body":create.3,"json_rpc_id":null});
            let expected = hex::encode(sha2::Sha256::digest(
                serde_json_canonicalizer::to_vec(&shape).unwrap(),
            ));
            assert_eq!(
                record.identity.request_digest, expected,
                "fresh job must hash the actual static credential"
            );
            let original_key = record.identity.control_key().unwrap();
            assert_eq!(control.jobs.records.len(), 2);
            for (_, bytes) in control
                .jobs
                .records
                .values()
                .filter(|(_, bytes)| SourceJobRecord::decode(bytes).is_err())
            {
                let text = String::from_utf8(bytes.clone()).unwrap();
                for secret in ["OLD", "FRESH-TWO", "ROTATED-THREE", "Bearer", "ACCESS"] {
                    assert!(!text.contains(secret));
                }
            }
            if adopt_legacy {
                // An old deployment left only its original job record. Supplied
                // recorded pins identify it before the new locator is adopted.
                control.jobs.records.retain(|key, _| key == &original_key);
            }
            // A newer shared credential must not replace supplied retry pins before
            // durable lookup. Active polling will refresh only after finding its job.
            vault.latest = 4;
            vault
                .values
                .insert(format!("{ROTATING_SECRET}/versions/4"), "FRESH-FOUR".into());
            for attempt in 0..if status == SourceJobStatus::Running {
                3
            } else {
                1
            } {
                let retry_replies = if status == SourceJobStatus::Running {
                    let mut replies = vec![rotated_grant(&format!("ROTATED-RETRY-{attempt}"))];
                    replies.push(if attempt < 2 { (200, br#"{"status":"RUNNING"}"#.to_vec()) } else { (200, br#"{"status":"DONE","download_url":"https://files.example.invalid/report"}"#.to_vec()) });
                    if attempt == 2 {
                        replies.push((200, br#"{"records":[{"id":1}]}"#.to_vec()));
                    }
                    replies
                } else {
                    Vec::new()
                };
                let mut retry_http = AsyncHttp::new(retry_replies);
                let retry = execute_rotating_async(
                    &plan,
                    &mut retry_http,
                    &mut vault,
                    &mut control,
                    &limits,
                );
                if status == SourceJobStatus::Creating {
                    assert_eq!(retry.err(), Some(ExecutionError::SourceJobControl));
                } else if status == SourceJobStatus::Running && attempt < 2 {
                    assert_eq!(retry.err(), Some(ExecutionError::Budget));
                } else {
                    retry.unwrap();
                }
                assert_eq!(control.jobs.records.len(), 2);
                assert!(control.jobs.records.contains_key(&original_key));
                assert_eq!(
                    vault.begins,
                    if status == SourceJobStatus::Running {
                        2 + attempt
                    } else {
                        1
                    }
                );
                assert_eq!(vault.writes, vault.begins);
                assert!(
                    !retry_http
                        .requests
                        .iter()
                        .any(|request| request.0 == create.0)
                );
                assert_eq!(
                    retry_http.requests.len(),
                    if status == SourceJobStatus::Running {
                        if attempt < 2 { 2 } else { 3 }
                    } else {
                        0
                    }
                );
            }
        }
    }
}

#[test]
fn rotating_locator_write_refusal_or_crash_never_creates_a_source_job() {
    let (source, connection) = rotating_creation_documents();
    let plan = compile(&source, &connection).unwrap();
    for mode in ["refused", "ambiguous", "after-locator"] {
        let mut vault = RotatingSecrets::new();
        let mut control = PinnedAsyncControl {
            jobs: AsyncControl {
                run_id: mode.into(),
                ..Default::default()
            },
            refuse_locator: mode == "refused",
            ambiguous_locator: mode == "ambiguous",
            refuse_job_claim: mode == "after-locator",
            ..Default::default()
        };
        let mut http = AsyncHttp::new(vec![rotated_grant("ROTATED-THREE")]);
        let error = execute_rotating_async(
            &plan,
            &mut http,
            &mut vault,
            &mut control,
            &Limits::default(),
        )
        .err();
        assert_eq!(error, Some(ExecutionError::SourceJobControl), "{mode}");
        assert_eq!(http.requests.len(), 1);
        assert!(http.requests[0].0.contains("auth.example.invalid"));
        assert_eq!(control.jobs.records.len(), usize::from(mode != "refused"));
        if mode != "refused" {
            control.ambiguous_locator = false;
            control.refuse_job_claim = false;
            let before = control.jobs.records.clone();
            let mut retry = AsyncHttp::new(Vec::new());
            assert_eq!(
                execute_rotating_async(
                    &plan,
                    &mut retry,
                    &mut vault,
                    &mut control,
                    &Limits::default()
                )
                .err(),
                Some(ExecutionError::SourceJobControl)
            );
            assert!(
                retry.requests.is_empty(),
                "absent base is guarded before grants"
            );
            assert_eq!((vault.begins, vault.writes), (1, 1));
            assert_eq!(control.jobs.records, before);
        }
    }
}

#[test]
fn a_failed_rotating_job_keeps_its_original_retry_chain_through_further_rotation() {
    use sha2::Digest;
    let (source, connection) = rotating_creation_documents();
    let plan = compile(&source, &connection).unwrap();
    let mut vault = RotatingSecrets::new();
    let mut control = PinnedAsyncControl {
        jobs: AsyncControl {
            run_id: "failed-chain".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    let limits = Limits {
        pages: 1,
        ..Limits::default()
    };
    let mut first = AsyncHttp::new(vec![
        rotated_grant("ROTATED-THREE"),
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (200, br#"{"status":"RUNNING"}"#.to_vec()),
    ]);
    assert_eq!(
        execute_rotating_async(&plan, &mut first, &mut vault, &mut control, &limits).err(),
        Some(ExecutionError::Budget)
    );
    let mut base = control
        .jobs
        .records
        .values()
        .find_map(|(_, bytes)| SourceJobRecord::decode(bytes).ok())
        .unwrap();
    base.mark_terminal(SourceJobStatus::Failed, Time::default().now())
        .unwrap();
    let base_key = base.identity.control_key().unwrap();
    control.jobs.records.get_mut(&base_key).unwrap().1 = base.encode().unwrap();
    let mut second = AsyncHttp::new(vec![
        rotated_grant("ROTATED-FOUR"),
        (200, br#"{"id":"job-retry"}"#.to_vec()),
        (200, br#"{"status":"RUNNING"}"#.to_vec()),
    ]);
    assert_eq!(
        execute_rotating_async(&plan, &mut second, &mut vault, &mut control, &limits).err(),
        Some(ExecutionError::Budget)
    );
    let expected_digest = hex::encode(sha2::Sha256::digest(
        serde_json_canonicalizer::to_vec(&(base.identity.request_digest.as_str(), 1_u8)).unwrap(),
    ));
    let running = control
        .jobs
        .records
        .values()
        .filter_map(|(_, bytes)| SourceJobRecord::decode(bytes).ok())
        .find(|record| record.status == SourceJobStatus::Running)
        .unwrap();
    assert_eq!(running.identity.request_digest, expected_digest);
    assert_eq!(control.jobs.records.len(), 3);
    let mut third = AsyncHttp::new(vec![
        rotated_grant("ROTATED-FIVE"),
        (
            200,
            br#"{"status":"DONE","download_url":"https://files.example.invalid/report"}"#.to_vec(),
        ),
        (200, br#"{"records":[{"id":1}]}"#.to_vec()),
    ]);
    execute_rotating_async(&plan, &mut third, &mut vault, &mut control, &limits).unwrap();
    assert_eq!(third.requests.len(), 3);
    assert!(
        third
            .requests
            .iter()
            .all(|request| request.0 != first.requests[1].0)
    );
    assert_eq!((vault.begins, vault.writes), (3, 3));
    assert_eq!(control.jobs.records.len(), 3);
}

#[test]
fn corrupted_or_cross_namespace_rotating_locators_fail_before_grants() {
    let (source, connection) = rotating_creation_documents();
    let plan = compile(&source, &connection).unwrap();
    let mut vault = RotatingSecrets::new();
    let mut control = PinnedAsyncControl {
        jobs: AsyncControl {
            run_id: "corrupt-locator".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        rotated_grant("ROTATED-THREE"),
        (404, br#"{}"#.to_vec()),
    ]);
    execute_rotating_async(
        &plan,
        &mut http,
        &mut vault,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    let before = control.jobs.records.clone();
    let locator_key = before
        .iter()
        .find(|(_, (_, bytes))| SourceJobRecord::decode(bytes).is_err())
        .unwrap()
        .0
        .clone();
    for mutation in [
        "run_id",
        "stream_key",
        "partition_key",
        "request_digest",
        "version",
        "kind",
        "malformed",
        "oversized",
    ] {
        control.jobs.records = before.clone();
        let bytes = &mut control.jobs.records.get_mut(&locator_key).unwrap().1;
        let mut locator: Value = serde_json::from_slice(bytes).unwrap();
        match mutation {
            "version" => locator["version"] = json!(2),
            "kind" => locator["kind"] = json!("other"),
            "malformed" => {
                *bytes = b"{".to_vec();
            }
            "oversized" => {
                *bytes = vec![b' '; MAX_SOURCE_JOB_RECORD_BYTES + 1];
            }
            field => locator["identity"][field] = json!("altered"),
        }
        if !matches!(mutation, "malformed" | "oversized") {
            *bytes = serde_json::to_vec(&locator).unwrap();
        }
        let mut retry = AsyncHttp::new(Vec::new());
        assert_eq!(
            execute_rotating_async(
                &plan,
                &mut retry,
                &mut vault,
                &mut control,
                &Limits::default()
            )
            .err(),
            Some(ExecutionError::SourceJobControl),
            "{mutation}"
        );
        assert!(retry.requests.is_empty());
        assert_eq!((vault.begins, vault.writes), (1, 1));
    }
}

#[test]
fn an_ordinary_numbered_static_auth_alias_does_not_need_a_rotation_locator() {
    let (mut source, mut connection) = rotating_creation_documents();
    source["streams"][0]["retriever"]["creation_requester"]["authenticator"]["api_token"] =
        json!("{{ config['ordinary_alias'] }}");
    connection["secrets"]["ordinary_alias"] = json!(format!("{ROTATING_SECRET}/versions/1"));
    let plan = compile(&source, &connection).unwrap();
    let mut vault = RotatingSecrets::new();
    let mut control = PinnedAsyncControl {
        jobs: AsyncControl {
            run_id: "ordinary-alias".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut http = AsyncHttp::new(vec![
        rotated_grant("ROTATED-THREE"),
        (404, br#"{}"#.to_vec()),
    ]);
    execute_rotating_async(
        &plan,
        &mut http,
        &mut vault,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert_eq!(control.jobs.records.len(), 1);
    assert!(SourceJobRecord::decode(&control.jobs.records.values().next().unwrap().1).is_ok());
    assert_eq!(
        control.pins["ordinary_alias"],
        format!("{ROTATING_SECRET}/versions/1")
    );
    let mut retry = AsyncHttp::new(Vec::new());
    execute_rotating_async(
        &plan,
        &mut retry,
        &mut vault,
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    assert!(retry.requests.is_empty());
    assert_eq!((vault.begins, vault.writes), (1, 1));
}
