use super::*;
use crate::tests::{FakeBigQueryAuth, FakeBigQueryHttp, FakeStorage, ok, status};
use crate::{BigQueryHttpMethod, BigQueryHttpResponse};
use runnel_gcs::GcsObjectStore;
use std::collections::VecDeque;

fn config() -> crate::bigquery_planner::DestinationConfig {
    crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "staging_method":"load_job",
        "schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}
    }))
    .unwrap()
}

fn ids() -> StageIds {
    StageIds {
        control_scope: "example-bucket".into(),
        connection_id: "conn".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
    }
}

fn job_id(batch: u64) -> String {
    crate::bigquery_planner::query_job_id(
        "run-1",
        "attempt-1",
        &format!("load:stage_table:{batch}"),
    )
    .unwrap()
}

fn loaded(batch: u64, rows: usize) -> BigQueryHttpResponseParts {
    let object = load_object_path(&ids(), "stage_table", batch);
    BigQueryHttpResponseParts {
        job: serde_json::json!({
            "jobReference": {"projectId": "demo-project", "jobId": job_id(batch), "location": "US"},
            "configuration": {"load": {
                "sourceUris": [format!("gs://example-bucket/{object}")],
                "destinationTable": {
                    "projectId": "demo-project", "datasetId": "analytics", "tableId": "stage_table"
                },
            }},
            "status": {"state": "DONE"},
            "statistics": {"load": {"outputRows": rows.to_string()}},
        }),
    }
}

struct BigQueryHttpResponseParts {
    job: serde_json::Value,
}

fn stage_batch(
    client: &mut BigQueryRestClient<FakeBigQueryHttp, FakeBigQueryAuth>,
    store: &mut GcsObjectStore<FakeStorage>,
    batch: StageBatch,
    rows: &[serde_json::Value],
) -> Result<usize, BigQueryApiError> {
    stage_batch_with(&config(), client, store, batch, rows)
}

fn stage_batch_with(
    config: &crate::bigquery_planner::DestinationConfig,
    client: &mut BigQueryRestClient<FakeBigQueryHttp, FakeBigQueryAuth>,
    store: &mut GcsObjectStore<FakeStorage>,
    batch: StageBatch,
    rows: &[serde_json::Value],
) -> Result<usize, BigQueryApiError> {
    client.stage_stream_rows(
        store,
        &ids(),
        chrono::Utc::now(),
        Instant::now(),
        config,
        ["demo-project", "analytics", "stage_table"],
        batch,
        rows,
        Duration::from_secs(10),
        (Duration::from_millis(1), &|| false, &mut |_| {}),
    )
}

#[test]
fn each_batch_loads_through_its_own_object_and_job_with_continuing_row_ordinals() {
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let accepted = |batch: u64| {
        ok(
            serde_json::json!({"jobReference": {"jobId": job_id(batch)}})
                .to_string()
                .into_bytes(),
        )
    };
    let mut client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses: VecDeque::from([
                accepted(0),
                ok(loaded(0, 2).job.to_string().into_bytes()),
                accepted(1),
                ok(loaded(1, 1).job.to_string().into_bytes()),
            ]),
            ..FakeBigQueryHttp::default()
        },
        FakeBigQueryAuth,
    );
    let first = [
        serde_json::json!({"id": "1"}),
        serde_json::json!({"id": "2"}),
    ];
    let second = [serde_json::json!({"id": "3"})];
    let first_batch = StageBatch {
        index: 0,
        first_ordinal: 0,
    };
    let second_batch = StageBatch {
        index: 1,
        first_ordinal: 2,
    };
    assert_eq!(
        stage_batch(&mut client, &mut store, first_batch, &first),
        Ok(2)
    );
    assert_eq!(
        stage_batch(&mut client, &mut store, second_batch, &second),
        Ok(1)
    );

    let object = |batch| {
        format!(
            "example-bucket/{}",
            load_object_path(&ids(), "stage_table", batch)
        )
    };
    assert!(
        object(0).ends_with("/bigquery/stage_table.000000.ndjson")
            && object(1).ends_with("/bigquery/stage_table.000001.ndjson")
    );
    let ordinals = |batch| {
        String::from_utf8(store.client().control[&object(batch)].bytes.clone())
            .unwrap()
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["_runnel_stage_ordinal"]
                    .as_i64()
                    .unwrap()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(ordinals(0), vec![0, 1]);
    assert_eq!(ordinals(1), vec![2], "numbering continues across batches");
    let methods = client
        .http
        .requests
        .iter()
        .map(|request| request.0)
        .collect::<Vec<_>>();
    assert_eq!(
        methods,
        [
            BigQueryHttpMethod::Post,
            BigQueryHttpMethod::Get,
            BigQueryHttpMethod::Post,
            BigQueryHttpMethod::Get
        ]
    );
    assert_ne!(job_id(0), job_id(1));

    // The same batch of a retried attempt finds its object and job instead of loading twice.
    let mut retry = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses: VecDeque::from([
                status(409),
                ok(loaded(0, 2).job.to_string().into_bytes()),
                ok(loaded(0, 2).job.to_string().into_bytes()),
            ]),
            ..FakeBigQueryHttp::default()
        },
        FakeBigQueryAuth,
    );
    assert_eq!(
        stage_batch(&mut retry, &mut store, first_batch, &first),
        Ok(2)
    );
    // A batch whose rows differ from the object already written under its identity is refused.
    let different = [
        serde_json::json!({"id": "9"}),
        serde_json::json!({"id": "2"}),
    ];
    assert_eq!(
        stage_batch(&mut retry, &mut store, first_batch, &different),
        Err(BigQueryApiError::ControlStore)
    );
}

#[test]
fn insert_all_batches_continue_the_row_ordinals_and_never_repeat_an_insert_id() {
    let insert_all = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "staging_method":"insert_all",
        "schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}
    }))
    .unwrap();
    let inserted = || BigQueryHttpResponse {
        status: 200,
        body: br#"{"insertErrors":[]}"#.to_vec(),
    };
    let mut client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses: VecDeque::from([inserted(), inserted()]),
            ..FakeBigQueryHttp::default()
        },
        FakeBigQueryAuth,
    );
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let first = [
        serde_json::json!({"id": "1"}),
        serde_json::json!({"id": "2"}),
    ];
    let second = [serde_json::json!({"id": "3"})];
    for (batch, rows) in [
        (
            StageBatch {
                index: 0,
                first_ordinal: 0,
            },
            &first[..],
        ),
        (
            StageBatch {
                index: 1,
                first_ordinal: 2,
            },
            &second[..],
        ),
    ] {
        assert_eq!(
            stage_batch_with(&insert_all, &mut client, &mut store, batch, rows),
            Ok(rows.len())
        );
    }
    let sent = |request: usize| -> serde_json::Value {
        serde_json::from_slice(client.http.requests[request].3.as_ref().unwrap()).unwrap()
    };
    let rows_of = |request: usize| sent(request)["rows"].as_array().unwrap().clone();
    let ordinals: Vec<_> = (0..2)
        .flat_map(rows_of)
        .map(|row| row["json"]["_runnel_stage_ordinal"].as_i64().unwrap())
        .collect();
    assert_eq!(ordinals, [0, 1, 2], "numbering continues across batches");
    let insert_ids: std::collections::BTreeSet<_> = (0..2)
        .flat_map(rows_of)
        .map(|row| row["insertId"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        insert_ids.len(),
        3,
        "an insert id is never reused across batches"
    );
}
