use super::*;
use crate::tests::*;
use serde_json::Value;
use std::collections::VecDeque;

#[test]
fn bigquery_metadata_preflight_is_a_dry_run_and_maps_permission_denial() {
    let http = FakeBigQueryHttp {
        metadata_preflight_response: Some(ok(br#"{}"#.to_vec())),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    client
        .dry_run_query(
            "my-project",
            "US",
            "SELECT table_name FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS LIMIT 1",
            Duration::from_secs(2),
        )
        .unwrap();
    let (_, url, _, body) = &client.http.metadata_preflight_requests[0];
    assert_eq!(
        url,
        "https://bigquery.googleapis.com/bigquery/v2/projects/my-project/queries"
    );
    let body: Value = serde_json::from_slice(body.as_ref().unwrap()).unwrap();
    assert_eq!(body["dryRun"], true);
    assert_eq!(body["useLegacySql"], false);
    assert_eq!(body["location"], "US");

    let http = FakeBigQueryHttp {
        metadata_preflight_response: Some(status(403)),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    assert_eq!(
        client.dry_run_query("my-project", "US", "SELECT 1", Duration::from_secs(2)),
        Err(BigQueryApiError::TableMetadataPermissionDenied)
    );
    assert_eq!(
        BigQueryApiError::TableMetadataPermissionDenied.diagnostic_code(),
        Some("RNL-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED")
    );
}

#[test]
fn bigquery_rest_jobs_tables_and_staged_rows_use_adc_and_safe_payloads() {
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"tableReference":{"tableId":"stage_123"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"jobReference":{"jobId":"job_123"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"status":{"state":"DONE"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let timeout = Duration::from_secs(2);
    client
        .create_table(
            "my-project",
            "analytics",
            "stage_123",
            serde_json::json!({"schema":{"fields":[{"name":"id","type":"INT64"}]}}),
            timeout,
        )
        .unwrap();
    client
        .insert_staged_rows(
            "my-project",
            "analytics",
            "stage_123",
            vec![serde_json::json!({"insertId":"attempt-0","json":{"id":"42"}})],
            timeout,
        )
        .unwrap();
    client
        .submit_query(
            "my-project",
            "job_123",
            "US",
            "INSERT INTO `my-project.analytics.out` (`id`) SELECT `id` FROM `my-project.analytics.stage_123`",
            timeout,
        )
        .unwrap();
    assert!(
        client
            .poll_query("my-project", "job_123", "US", timeout)
            .unwrap()
    );
    client
        .delete_table("my-project", "analytics", "stage_123", timeout)
        .unwrap();
    let http = client.http;
    assert_eq!(http.requests.len(), 5);
    assert!(
        http.requests
            .iter()
            .all(|request| request.2 == "test-token")
    );
    assert_eq!(
        http.requests[1].1,
        "https://bigquery.googleapis.com/bigquery/v2/projects/my-project/datasets/analytics/tables/stage_123/insertAll"
    );
    let staged_payload: serde_json::Value =
        serde_json::from_slice(http.requests[1].3.as_ref().unwrap()).unwrap();
    assert_eq!(staged_payload["ignoreUnknownValues"], false);
    assert_eq!(staged_payload["rows"][0]["json"]["id"], "42");
    assert_eq!(http.requests[2].0, BigQueryHttpMethod::Post);
    let job_payload: serde_json::Value =
        serde_json::from_slice(http.requests[2].3.as_ref().unwrap()).unwrap();
    assert_eq!(job_payload["configuration"]["query"]["useLegacySql"], false);
    assert_eq!(http.requests[4].0, BigQueryHttpMethod::Delete);
}

#[test]
fn staged_record_ordinals_and_insert_ids_are_deterministic_across_retries() {
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let row = serde_json::json!({"id":"42"});
    assert_eq!(
        client
            .insert_staged_records(
                "project",
                "dataset",
                "stage_attempt_1",
                "attempt-1",
                7,
                std::slice::from_ref(&row),
                Duration::from_secs(2),
            )
            .unwrap(),
        1
    );
    client
        .insert_staged_records(
            "project",
            "dataset",
            "stage_attempt_1",
            "attempt-1",
            7,
            std::slice::from_ref(&row),
            Duration::from_secs(2),
        )
        .unwrap();
    let first: Value = serde_json::from_slice(client.http.requests[0].3.as_ref().unwrap()).unwrap();
    let second: Value =
        serde_json::from_slice(client.http.requests[1].3.as_ref().unwrap()).unwrap();
    assert_eq!(first["rows"][0]["insertId"], second["rows"][0]["insertId"]);
    assert_eq!(first["rows"][0]["json"]["_runnel_stage_ordinal"], 7);
    assert_eq!(first["ignoreUnknownValues"], false);
}

#[test]
fn staged_records_split_requests_at_the_body_size_limit() {
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let records = vec![
        serde_json::json!({"payload":"x".repeat(5_300_000)}),
        serde_json::json!({"payload":"y".repeat(5_300_000)}),
    ];
    assert_eq!(
        client
            .insert_staged_records(
                "project",
                "dataset",
                "stage_attempt_2",
                "attempt-2",
                0,
                &records,
                Duration::from_secs(5),
            )
            .unwrap(),
        2
    );
    assert_eq!(client.http.requests.len(), 2);
    assert!(
        client
            .http
            .requests
            .iter()
            .all(|request| request.3.as_ref().unwrap().len() <= MAX_BIGQUERY_BODY_BYTES)
    );
}

#[test]
fn ensure_staging_table_reconciles_create_and_rejects_schema_reuse() {
    let schema = serde_json::json!({
        "fields":[
            {"name":"id","type":"INT64","mode":"REQUIRED"},
            {"name":"_runnel_stage_ordinal","type":"INT64","mode":"REQUIRED"}
        ]
    });
    let table = serde_json::json!({"schema":schema});
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: serde_json::json!({"schema":schema})
                    .to_string()
                    .into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: serde_json::json!({"schema":schema})
                    .to_string()
                    .into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: serde_json::json!({"schema":{"fields":[]}})
                    .to_string()
                    .into_bytes(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 409,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: serde_json::json!({"schema":schema})
                    .to_string()
                    .into_bytes(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    assert_eq!(
        client
            .ensure_table(
                "project",
                "dataset",
                "stage_attempt_1",
                table.clone(),
                None,
                false,
                Duration::from_secs(2),
            )
            .unwrap()["schema"],
        schema
    );
    client
        .ensure_table(
            "project",
            "dataset",
            "stage_attempt_1",
            table.clone(),
            None,
            false,
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(
        client.ensure_table(
            "project",
            "dataset",
            "stage_attempt_1",
            serde_json::json!({"schema":{"fields":[{"name":"other","type":"STRING"}]}}),
            None,
            false,
            Duration::from_secs(2),
        ),
        Err(BigQueryApiError::TableSchemaMismatch)
    );
    client
        .ensure_table(
            "project",
            "dataset",
            "stage_attempt_1",
            table,
            None,
            false,
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(client.http.requests.len(), 7);
    assert_eq!(client.http.requests[1].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[5].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[6].0, BigQueryHttpMethod::Get);
}

#[test]
fn wait_query_requires_terminal_success_and_uses_injected_waiter() {
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"status":{"state":"RUNNING"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"status":{"state":"DONE"}}"#.to_vec(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let mut waits = Vec::new();
    client
        .wait_query(
            "project",
            "job_123",
            "US",
            Duration::from_secs(1),
            Duration::from_millis(50),
            |duration| waits.push(duration),
        )
        .unwrap();
    assert_eq!(waits, vec![Duration::from_millis(50)]);
    assert_eq!(client.http.requests.len(), 2);
    assert!(matches!(
        client.wait_query(
            "project",
            "job_123",
            "US",
            Duration::from_secs(1),
            Duration::ZERO,
            |_| {},
        ),
        Err(BigQueryApiError::InvalidRequest)
    ));
}

#[test]
fn cancellation_during_provider_poll_stops_waiting_and_preserves_unknown_job_state() {
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([BigQueryHttpResponse {
            status: 200,
            body: br#"{"status":{"state":"RUNNING"}}"#.to_vec(),
        }]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let checks = std::cell::Cell::new(0);
    assert_eq!(
        client.wait_query_with_cancellation(
            "project",
            "job_123",
            "US",
            Duration::from_secs(1),
            Duration::from_millis(50),
            || {
                let check = checks.get() + 1;
                checks.set(check);
                check >= 2
            },
            |_| panic!("cancelled polling must not sleep again"),
        ),
        Err(BigQueryApiError::Cancelled)
    );
    assert_eq!(client.http.requests.len(), 1);
}

#[test]
fn ensure_table_labels_new_tables_and_refuses_unowned_existing_tables() {
    let label = crate::bigquery_planner::pipeline_label_value("conn").unwrap();
    let definition = serde_json::json!({
        "schema":{"fields":[{"name":"id","type":"INT64","mode":"REQUIRED"}]}
    });
    let owned = owned_by(definition.clone(), "conn");
    let foreign = owned_by(definition.clone(), "other-pipeline");
    let ensure = |responses: Vec<BigQueryHttpResponse>, owner: Option<&str>| {
        let mut client = BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses: responses.into(),
                ..FakeBigQueryHttp::default()
            },
            FakeBigQueryAuth,
        );
        let result = client.ensure_table(
            "project",
            "dataset",
            "runnel_target",
            definition.clone(),
            owner,
            false,
            Duration::from_secs(2),
        );
        (result, client.http.requests)
    };

    // A new table is created with the pipeline label.
    let (result, requests) = ensure(
        vec![status(404), ok(owned.to_string().into_bytes())],
        Some(&label),
    );
    result.unwrap();
    let created: Value = serde_json::from_slice(requests[1].3.as_ref().unwrap()).unwrap();
    assert_eq!(requests[1].0, BigQueryHttpMethod::Post);
    assert_eq!(
        created["labels"],
        serde_json::json!({"runnel-pipeline": label})
    );

    // An existing table owned by this pipeline is reused.
    let (result, requests) = ensure(vec![ok(owned.to_string().into_bytes())], Some(&label));
    result.unwrap();
    assert_eq!(requests.len(), 1);

    // Unlabeled or foreign-owned tables are refused without any write.
    for existing in [definition.clone(), foreign.clone()] {
        let (result, requests) = ensure(vec![ok(existing.to_string().into_bytes())], Some(&label));
        assert_eq!(result, Err(BigQueryApiError::TableNotOwned));
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].0, BigQueryHttpMethod::Get);
    }
    // Ownership is refused before a schema comparison.
    let (result, _) = ensure(
        vec![ok(serde_json::json!({"schema":{"fields":[]}})
            .to_string()
            .into_bytes())],
        Some(&label),
    );
    assert_eq!(result, Err(BigQueryApiError::TableNotOwned));
    // An ambiguous create that reveals another pipeline's table fails.
    let (result, requests) = ensure(
        vec![
            status(404),
            status(409),
            ok(foreign.to_string().into_bytes()),
        ],
        Some(&label),
    );
    assert_eq!(result, Err(BigQueryApiError::TableNotOwned));
    assert_eq!(requests.len(), 3);
    // Labels come only from the validated owner parameter.
    let (result, requests) = ensure(Vec::new(), Some("NOT-HEX"));
    assert_eq!(result, Err(BigQueryApiError::InvalidRequest));
    assert!(requests.is_empty());
    assert_eq!(
        BigQueryApiError::TableNotOwned.diagnostic_code(),
        Some("RNL-BIGQUERY-TABLE-NOT-OWNED")
    );
}

#[test]
fn bigquery_job_id_claim_burns_the_id_and_reports_existing_jobs() {
    let cases = [
        (
            ok(br#"{"jobReference":{"jobId":"runnel_job_claim"}}"#.to_vec()),
            Ok(BigQueryJobClaim::Claimed),
        ),
        (status(409), Ok(BigQueryJobClaim::AlreadyExists)),
        (status(500), Err(BigQueryApiError::HttpStatus)),
        (
            ok(br#"{"jobReference":{"jobId":"other"}}"#.to_vec()),
            Err(BigQueryApiError::InvalidResponse),
        ),
    ];
    for (response, expected) in cases {
        let mut client = BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses: VecDeque::from([response]),
                ..FakeBigQueryHttp::default()
            },
            FakeBigQueryAuth,
        );
        assert_eq!(
            client.claim_job_id("project", "runnel_job_claim", "US", Duration::from_secs(2)),
            expected
        );
        assert_eq!(client.http.requests.len(), 1);
        let (method, url, _, body) = &client.http.requests[0];
        assert_eq!(*method, BigQueryHttpMethod::Post);
        assert!(url.ends_with("/projects/project/jobs"));
        let body: Value = serde_json::from_slice(body.as_ref().unwrap()).unwrap();
        assert_eq!(
            body["jobReference"],
            serde_json::json!({"projectId":"project","jobId":"runnel_job_claim","location":"US"})
        );
        assert_eq!(
            body["configuration"]["query"]["query"],
            "SELECT 1 AS runnel_job_id_claim"
        );
    }
    // An unanswered claim is ambiguous and stays an error for the caller.
    let mut client = BigQueryRestClient::new(FakeBigQueryHttp::default(), FakeBigQueryAuth);
    assert_eq!(
        client.claim_job_id("project", "runnel_job_claim", "US", Duration::from_secs(2)),
        Err(BigQueryApiError::Transport)
    );
    assert_eq!(
        client.claim_job_id("project", "bad/id", "US", Duration::from_secs(2)),
        Err(BigQueryApiError::InvalidRequest)
    );
}

#[test]
fn claimed_job_id_rejects_late_submission_and_reconciles_as_claimed() {
    let query = "INSERT INTO `p`.`d`.`target` (`id`) SELECT `id` FROM `p`.`d`.`stage`";
    let placeholder = |state: &str| {
        serde_json::json!({
            "jobReference":{"projectId":"p","jobId":"runnel_job_late","location":"US"},
            "configuration":{"query":{"query":crate::bigquery_planner::JOB_ID_CLAIM_SQL}},
            "status":{"state":state}
        })
        .to_string()
        .into_bytes()
    };
    // A fenced worker's delayed insert hits the claimed ID as a duplicate
    // and must not treat the placeholder as its own accepted job.
    let mut client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses: VecDeque::from([status(409), ok(placeholder("DONE"))]),
            ..FakeBigQueryHttp::default()
        },
        FakeBigQueryAuth,
    );
    assert_eq!(
        client.submit_query("p", "runnel_job_late", "US", query, Duration::from_secs(2)),
        Err(BigQueryApiError::InvalidResponse)
    );
    assert_eq!(client.http.requests.len(), 2);
    assert_eq!(client.http.requests[1].0, BigQueryHttpMethod::Get);

    let intent = crate::bigquery_control::BigQueryQueryIntent {
        schema_version: crate::bigquery_control::BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
        pipeline_id: "pipeline".into(),
        run_id: "run".into(),
        attempt_id: "attempt".into(),
        job_id: "runnel_job_late".into(),
        query_sha256: hex::encode(Sha256::digest(query.as_bytes())),
        proposed_cursor_states: Default::default(),
        proposed_streams: Default::default(),
        project_id: None,
        location: None,
        created_at: Utc::now(),
    };
    for state in ["RUNNING", "DONE"] {
        let mut client = BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses: VecDeque::from([ok(placeholder(state))]),
                ..FakeBigQueryHttp::default()
            },
            FakeBigQueryAuth,
        );
        assert_eq!(
            client.reconcile_query_intent("p", "US", &intent, Duration::from_secs(2)),
            Ok(BigQueryJobRecoveryState::Claimed)
        );
    }
}

#[test]
fn bigquery_query_submission_reconciles_an_ambiguous_insert_response() {
    let query = "INSERT INTO `p.d.target` (`id`) SELECT `id` FROM `p.d.stage`";
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 409,
                body: br#"{"error":{"reason":"duplicate"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: format!(
                    r#"{{"jobReference":{{"jobId":"job_123"}},"configuration":{{"query":{{"query":"{query}"}}}},"status":{{"state":"RUNNING"}}}}"#
                )
                .into_bytes(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    client
        .submit_query("p", "job_123", "US", query, Duration::from_secs(2))
        .unwrap();
    assert_eq!(client.http.requests.len(), 2);
    assert_eq!(client.http.requests[0].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[1].0, BigQueryHttpMethod::Get);
    assert!(
        client.http.requests[1]
            .1
            .ends_with("/jobs/job_123?location=US")
    );
}

#[test]
fn bigquery_query_recovery_checks_stable_job_and_intent_digest() {
    let query = "SELECT 1";
    let intent = crate::bigquery_control::BigQueryQueryIntent {
        schema_version: crate::bigquery_control::BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
        pipeline_id: "pipeline".into(),
        run_id: "run".into(),
        attempt_id: "attempt".into(),
        job_id: "runnel_job_recovery".into(),
        query_sha256: hex::encode(Sha256::digest(query.as_bytes())),
        proposed_cursor_states: Default::default(),
        proposed_streams: Default::default(),
        project_id: None,
        location: None,
        created_at: Utc::now(),
    };
    let job_response = |state: &str| {
        serde_json::json!({
            "jobReference": {"projectId":"project", "jobId":"runnel_job_recovery", "location":"US"},
            "configuration": {"query":{"query": query}},
            "status": {"state":state}
        })
        .to_string()
        .into_bytes()
    };
    let cases = [
        ("DONE", BigQueryJobRecoveryState::Succeeded),
        ("RUNNING", BigQueryJobRecoveryState::Running),
    ];
    for (state, expected) in cases {
        let http = FakeBigQueryHttp {
            responses: VecDeque::from([BigQueryHttpResponse {
                status: 200,
                body: job_response(state),
            }]),
            ..FakeBigQueryHttp::default()
        };
        let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
        assert_eq!(
            client
                .reconcile_query_intent("project", "US", &intent, Duration::from_secs(2))
                .unwrap(),
            expected
        );
    }

    let http = FakeBigQueryHttp {
        responses: VecDeque::from([BigQueryHttpResponse {
            status: 200,
            body: serde_json::json!({
                "jobReference": {"projectId":"project", "jobId":"runnel_job_recovery", "location":"US"},
                "configuration": {"query":{"query":"SELECT 2"}},
                "status": {"state":"DONE"}
            })
            .to_string()
            .into_bytes(),
        }]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    assert_eq!(
        client.reconcile_query_intent("project", "US", &intent, Duration::from_secs(2)),
        Err(BigQueryApiError::InvalidResponse)
    );

    let http = FakeBigQueryHttp {
        responses: VecDeque::from([BigQueryHttpResponse {
            status: 404,
            body: Vec::new(),
        }]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    assert_eq!(
        client
            .reconcile_query_intent("project", "US", &intent, Duration::from_secs(2))
            .unwrap(),
        BigQueryJobRecoveryState::NotFound
    );
}

#[test]
fn bigquery_rest_rejects_partial_rows_failed_jobs_and_unsafe_resource_names() {
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[{"index":0,"errors":[{"reason":"invalid"}]}]}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"status":{"state":"DONE","errorResult":{"reason":"backendError"}}}"#
                    .to_vec(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    assert_eq!(
        client.insert_staged_rows(
            "project",
            "dataset",
            "stage",
            vec![serde_json::json!({"json":{"id":"bad"}})],
            Duration::from_secs(1)
        ),
        Err(BigQueryApiError::RowRejected)
    );
    assert_eq!(
        client.poll_query("project", "job", "US", Duration::from_secs(1)),
        Err(BigQueryApiError::JobFailed)
    );
    assert_eq!(
        client.get_table("project", "bad.dataset", "table", Duration::from_secs(1)),
        Err(BigQueryApiError::InvalidRequest)
    );
    assert_eq!(
        client.insert_staged_rows(
            "project",
            "dataset",
            "stage",
            vec![serde_json::json!({}); MAX_BIGQUERY_ROWS_PER_REQUEST + 1],
            Duration::from_secs(1)
        ),
        Err(BigQueryApiError::InvalidRequest)
    );
    assert_eq!(client.http.requests.len(), 2);
    assert_eq!(
        bounded_json(&serde_json::json!({
            "payload": "x".repeat(MAX_BIGQUERY_BODY_BYTES)
        })),
        Err(BigQueryApiError::InvalidRequest)
    );
}

#[test]
fn a_table_schema_as_the_api_returns_it_matches_the_one_runnel_creates() {
    let desired = serde_json::json!({"schema":{"fields":[
        {"name":"id","type":"INT64","mode":"REQUIRED"},
        {"name":"amount","type":"NUMERIC","mode":"NULLABLE"},
        {"name":"active","type":"BOOL","mode":"NULLABLE"},
        {"name":"payload","type":"JSON","mode":"NULLABLE"}
    ]}});
    // Alternate type names, a defaulted mode and properties Runnel never sets.
    let returned = serde_json::json!({"schema":{"fields":[
        {"name":"id","type":"INTEGER","mode":"REQUIRED","description":""},
        {"name":"amount","type":"NUMERIC","policyTags":{"names":[]}},
        {"name":"active","type":"BOOLEAN","mode":"NULLABLE"},
        {"name":"payload","type":"JSON"}
    ]}});
    assert!(ensure_table_definition(&returned, &desired, None).is_ok());
    // A different type, mode, name or order is still a mismatch.
    for (index, field) in [
        serde_json::json!({"name":"id","type":"STRING","mode":"REQUIRED"}),
        serde_json::json!({"name":"id","type":"INTEGER","mode":"NULLABLE"}),
        serde_json::json!({"name":"other","type":"INTEGER","mode":"REQUIRED"}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut changed = returned.clone();
        changed["schema"]["fields"][0] = field;
        assert_eq!(
            ensure_table_definition(&changed, &desired, None),
            Err(BigQueryApiError::TableSchemaMismatch),
            "case {index}"
        );
    }
    let mut reordered = returned.clone();
    reordered["schema"]["fields"]
        .as_array_mut()
        .unwrap()
        .swap(1, 2);
    assert_eq!(
        ensure_table_definition(&reordered, &desired, None),
        Err(BigQueryApiError::TableSchemaMismatch)
    );
}

#[test]
fn a_read_is_retried_on_a_server_error_and_a_job_submission_is_not() {
    let table = serde_json::json!({"schema":{"fields":[]}});
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([status(503), ok(serde_json::to_vec(&table).unwrap())]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let found = client
        .get_table("my-project", "analytics", "items", Duration::from_secs(5))
        .unwrap();
    assert_eq!(found, Some(table));
    assert_eq!(client.http.requests.len(), 2);

    // A POST other than insertAll (a job, a table) is not repeated: its own protocol decides.
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([status(503), status(200)]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    assert!(
        client
            .create_table(
                "my-project",
                "analytics",
                "items",
                serde_json::json!({"schema":{"fields":[]}}),
                Duration::from_secs(5)
            )
            .is_err()
    );
    assert_eq!(client.http.requests.len(), 1);
}

#[test]
fn a_repeated_read_is_said_by_step_and_class_and_never_by_its_text() {
    use runnel_core::destinations::signals::capture;
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([status(429), status(503), status(503)]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let (result, events) = capture(|| {
        client.get_table(
            "canary-project",
            "canary_dataset",
            "canary_table",
            Duration::from_secs(5),
        )
    });
    // Three attempts, the last answer is the failure, and the two repeats were said.
    assert_eq!(result, Err(BigQueryApiError::HttpStatus));
    assert_eq!(client.http.requests.len(), 3);
    assert_eq!(
        events,
        vec![
            serde_json::json!({
                "severity": "WARNING",
                "message": "runnel_destination_retry",
                "component": "bigquery",
                "step": "read",
                "reason": "rate_limited",
                "attempt": 1,
                "max_attempts": 3,
            }),
            serde_json::json!({
                "severity": "WARNING",
                "message": "runnel_destination_retry",
                "component": "bigquery",
                "step": "read",
                "reason": "server",
                "attempt": 2,
                "max_attempts": 3,
            }),
        ]
    );
    let said = serde_json::to_string(&events).unwrap();
    for text in ["canary", "googleapis", "https", "tables"] {
        assert!(!said.contains(text), "{text} leaked: {said}");
    }
}

#[test]
fn a_request_that_is_not_repeated_says_nothing_and_a_failed_clean_up_is_said_by_class() {
    use runnel_core::destinations::signals::capture;
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([status(503)]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let (result, events) = capture(|| {
        client.create_table(
            "my-project",
            "analytics",
            "items",
            serde_json::json!({"schema":{"fields":[]}}),
            Duration::from_secs(5),
        )
    });
    assert!(result.is_err());
    assert!(
        events.is_empty(),
        "a job or a table is not repeated: {events:?}"
    );

    let http = FakeBigQueryHttp {
        responses: VecDeque::from([status(403)]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let (pending, events) = capture(|| {
        client.cleanup_staging_tables(
            "canary-project",
            "canary_dataset",
            &["canary_stage".to_owned()],
            Duration::from_secs(5),
        )
    });
    assert!(pending, "the table is still there");
    assert_eq!(
        events,
        vec![serde_json::json!({
            "severity": "WARNING",
            "message": "runnel_destination_cleanup_failed",
            "component": "bigquery",
            "step": "cleanup_staging",
            "reason": "other",
        })]
    );
    assert!(!serde_json::to_string(&events).unwrap().contains("canary"));
}

#[test]
fn every_error_has_a_closed_class() {
    use runnel_core::sources::failure::is_safe_token;
    for error in [
        BigQueryApiError::Deadline,
        BigQueryApiError::LeaseExpired,
        BigQueryApiError::Credentials,
        BigQueryApiError::Transport,
        BigQueryApiError::HttpStatus,
        BigQueryApiError::InvalidRequest,
        BigQueryApiError::InvalidResponse,
        BigQueryApiError::JobFailed,
        BigQueryApiError::RowRejected,
        BigQueryApiError::ControlStore,
        BigQueryApiError::TableSchemaMismatch,
        BigQueryApiError::TableNotOwned,
        BigQueryApiError::TableMetadataPermissionDenied,
        BigQueryApiError::TableAdoptionRequired,
        BigQueryApiError::Cancelled,
        BigQueryApiError::EmptyOverwriteRejected,
    ] {
        assert!(is_safe_token(error.reason().as_str()), "{error:?}");
    }
    assert_eq!(
        BigQueryApiError::Credentials.reason().as_str(),
        "unauthenticated"
    );
    assert_eq!(BigQueryApiError::Deadline.reason().as_str(), "timeout");
    assert_eq!(BigQueryApiError::Transport.reason().as_str(), "transport");
}

fn column(name: &str, kind: &str, mode: &str) -> Value {
    serde_json::json!({"name": name, "type": kind, "mode": mode})
}

fn columns(fields: Vec<Value>) -> Value {
    serde_json::json!({"fields": fields})
}

#[test]
fn bigquery_schema_relation_classifies_additive_tails() {
    let id = column("id", "INT64", "REQUIRED");
    let note = column("note", "STRING", "NULLABLE");
    let tags = column("tags", "STRING", "REPEATED");
    let base = columns(vec![id.clone()]);

    // The API's alternate type spellings describe the same columns.
    assert_eq!(
        relate(&columns(vec![column("id", "INTEGER", "REQUIRED")]), &base),
        SchemaRelation::Same
    );
    // Optional columns appended after the table's own columns are the additive tail.
    assert_eq!(
        relate(&base, &columns(vec![id.clone(), note.clone()])),
        SchemaRelation::AdditiveTail(vec![note.clone()])
    );
    assert_eq!(
        relate(
            &base,
            &columns(vec![id.clone(), note.clone(), tags.clone()])
        ),
        SchemaRelation::AdditiveTail(vec![note.clone(), tags.clone()])
    );
    // A required column cannot be added to a table that may hold rows.
    assert_eq!(
        relate(
            &base,
            &columns(vec![id.clone(), column("note", "STRING", "REQUIRED")])
        ),
        SchemaRelation::Different
    );
    // A changed type, a removed column and a changed nested record are refused.
    assert_eq!(
        relate(&base, &columns(vec![column("id", "STRING", "REQUIRED")])),
        SchemaRelation::Different
    );
    assert_eq!(
        relate(&columns(vec![id.clone(), note.clone()]), &base),
        SchemaRelation::Different
    );
    let record = |extra: Option<&str>| {
        let mut fields = vec![column("street", "STRING", "NULLABLE")];
        fields.extend(extra.map(|name| column(name, "STRING", "NULLABLE")));
        serde_json::json!({"name": "address", "type": "RECORD", "mode": "NULLABLE", "fields": fields})
    };
    assert_eq!(
        relate(
            &columns(vec![id.clone(), record(None)]),
            &columns(vec![id.clone(), record(Some("zip"))])
        ),
        SchemaRelation::Different
    );
    // A swapped order is refused: a column that sorts before an existing column cannot be
    // appended, so the table would not keep the desired order.
    let amount = column("amount", "NUMERIC", "NULLABLE");
    let active = column("active", "BOOL", "NULLABLE");
    assert_eq!(
        relate(
            &columns(vec![id.clone(), active.clone(), amount.clone()]),
            &columns(vec![id.clone(), amount.clone(), active.clone()])
        ),
        SchemaRelation::Different
    );
    let payload = column("payload", "JSON", "NULLABLE");
    assert_eq!(
        relate(
            &columns(vec![id.clone(), payload.clone()]),
            &columns(vec![id.clone(), note.clone(), payload.clone()])
        ),
        SchemaRelation::Different
    );
}

#[test]
fn ensure_table_patches_only_when_allowed() {
    const OWNER: &str = "0123456789abcdef";
    const FOREIGN: &str = "fedcba9876543210";
    let label =
        |owner: &str| serde_json::json!({crate::bigquery_planner::PIPELINE_LABEL_KEY: owner});
    let id = column("id", "INT64", "REQUIRED");
    let note = column("note", "STRING", "NULLABLE");
    let before = serde_json::json!({"schema": columns(vec![id.clone()]), "labels": label(OWNER)});
    let after = serde_json::json!({"schema": columns(vec![id.clone(), note.clone()]), "labels": label(OWNER)});
    let desired = serde_json::json!({"schema": columns(vec![id.clone(), note.clone()])});
    let table_url = "https://bigquery.googleapis.com/bigquery/v2/projects/project/datasets/dataset/tables/items";
    let body = |table: &Value| serde_json::to_vec(table).unwrap();
    let client_with = |responses: Vec<BigQueryHttpResponse>| {
        BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses: VecDeque::from(responses),
                ..FakeBigQueryHttp::default()
            },
            FakeBigQueryAuth,
        )
    };
    let ensure = |client: &mut BigQueryRestClient<FakeBigQueryHttp, FakeBigQueryAuth>,
                  allow: bool| {
        client.ensure_table(
            "project",
            "dataset",
            "items",
            desired.clone(),
            Some(OWNER),
            allow,
            Duration::from_secs(2),
        )
    };
    let patches = |client: &BigQueryRestClient<FakeBigQueryHttp, FakeBigQueryAuth>| {
        client
            .http
            .requests
            .iter()
            .filter(|request| request.0 == BigQueryHttpMethod::Patch)
            .count()
    };

    // Without allow_additive the additive difference is refused, and nothing is patched.
    let mut client = client_with(vec![ok(body(&before))]);
    assert_eq!(
        ensure(&mut client, false),
        Err(BigQueryApiError::TableSchemaMismatch)
    );
    assert_eq!(client.http.requests.len(), 1);

    // With it, exactly one PATCH carries the desired schema, then the table is read back.
    let mut client = client_with(vec![
        ok(body(&before)),
        ok(b"{}".to_vec()),
        ok(body(&after)),
    ]);
    assert_eq!(ensure(&mut client, true), Ok(after.clone()));
    let methods = client
        .http
        .requests
        .iter()
        .map(|request| request.0)
        .collect::<Vec<_>>();
    assert_eq!(
        methods,
        [
            BigQueryHttpMethod::Get,
            BigQueryHttpMethod::Patch,
            BigQueryHttpMethod::Get
        ]
    );
    let (_, url, _, patch_body) = &client.http.requests[1];
    assert_eq!(url, table_url);
    assert_eq!(
        serde_json::from_slice::<Value>(patch_body.as_ref().unwrap()).unwrap(),
        serde_json::json!({"schema": desired["schema"]})
    );

    // A PATCH the API refuses is a mismatch, and no second request is made for it.
    let mut client = client_with(vec![ok(body(&before)), status(400)]);
    assert_eq!(
        ensure(&mut client, true),
        Err(BigQueryApiError::TableSchemaMismatch)
    );
    assert_eq!(patches(&client), 1);

    // A read-back that still differs after an accepted PATCH is a mismatch.
    let mut client = client_with(vec![
        ok(body(&before)),
        ok(b"{}".to_vec()),
        ok(body(&before)),
    ]);
    assert_eq!(
        ensure(&mut client, true),
        Err(BigQueryApiError::TableSchemaMismatch)
    );
    assert_eq!(patches(&client), 1);

    // A table another pipeline owns is refused before any PATCH.
    let foreign =
        serde_json::json!({"schema": columns(vec![id.clone()]), "labels": label(FOREIGN)});
    let mut client = client_with(vec![ok(body(&foreign))]);
    assert_eq!(
        ensure(&mut client, true),
        Err(BigQueryApiError::TableNotOwned)
    );
    assert_eq!(client.http.requests.len(), 1);

    // The transport does not repeat a PATCH: one 503 is one request.
    let mut client = client_with(vec![ok(body(&before)), status(503), ok(body(&after))]);
    assert_eq!(
        ensure(&mut client, true),
        Err(BigQueryApiError::TableSchemaMismatch)
    );
    assert_eq!(patches(&client), 1);

    // A table that already holds the desired columns is reused without a PATCH, which is the
    // state every later run finds after an additive change.
    let mut client = client_with(vec![ok(body(&after))]);
    assert_eq!(ensure(&mut client, false), Ok(after.clone()));
    assert_eq!(client.http.requests.len(), 1);
}

#[test]
fn bigquery_schema_relation_accepts_a_payload_column_renamed_in_place() {
    use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
    let id = column("id", "INT64", "REQUIRED");
    let extracted = column("extracted", "TIMESTAMP", "NULLABLE");
    let loaded = column("loaded", "TIMESTAMP", "NULLABLE");
    let payload = column(PAYLOAD_COLUMN, "STRING", "NULLABLE");
    // The payload column sorts last in the desired schema. A table the migration renamed keeps
    // it where the old name sorted, which BigQuery cannot change.
    let desired = columns(vec![
        id.clone(),
        extracted.clone(),
        loaded.clone(),
        payload.clone(),
    ]);
    let renamed = columns(vec![
        id.clone(),
        payload.clone(),
        extracted.clone(),
        loaded.clone(),
    ]);
    assert_eq!(relate(&renamed, &desired), SchemaRelation::Same);

    // A column that sorts after the table's own columns is still an additive tail.
    let note = column("note", "STRING", "NULLABLE");
    assert_eq!(
        relate(
            &renamed,
            &columns(vec![
                id.clone(),
                extracted.clone(),
                loaded.clone(),
                note.clone(),
                payload.clone()
            ])
        ),
        SchemaRelation::AdditiveTail(vec![note.clone()])
    );

    // The payload column keeps its type and mode.
    assert_eq!(
        relate(
            &columns(vec![
                id.clone(),
                column(PAYLOAD_COLUMN, "JSON", "NULLABLE"),
                extracted.clone(),
                loaded.clone()
            ]),
            &desired
        ),
        SchemaRelation::Different
    );
    // A table that still has the old name has no payload column, whatever its position.
    assert_eq!(
        relate(
            &columns(vec![
                id.clone(),
                column(RETIRED_PAYLOAD_COLUMN, "STRING", "NULLABLE"),
                extracted.clone(),
                loaded.clone()
            ]),
            &desired
        ),
        SchemaRelation::Different
    );
    // Any other column out of its place is still refused.
    assert_eq!(
        relate(
            &columns(vec![
                id.clone(),
                payload.clone(),
                loaded.clone(),
                extracted.clone()
            ]),
            &desired
        ),
        SchemaRelation::Different
    );
}
