use super::*;
use crate::bigquery_rest::BIGQUERY_API_ROOT;
use crate::tests::FakeBigQueryAuth;
use crate::{BigQueryApiError, BigQueryHttpMethod, BigQueryHttpResponse};
use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
use runnel_gcp_auth::BigQueryAccessToken;
use serde_json::json;
use std::collections::BTreeMap;

const PROJECT: &str = "my-project";
const DATASET: &str = "analytics";
const LOCATION: &str = "US";
const OLD: &str = RETIRED_PAYLOAD_COLUMN;
const NEW: &str = PAYLOAD_COLUMN;
const RENAMES: &[(&str, &str)] = &[(OLD, NEW)];

/// One query job the fake accepted.
#[derive(Debug, PartialEq, Eq)]
struct Job {
    url: String,
    job_id: String,
    location: String,
    query: String,
}

/// A BigQuery that holds tables, accepts query jobs, and applies the `RENAME COLUMN` of a job it
/// accepted to the table, as the real one does.
#[derive(Default)]
struct FakeWarehouse {
    /// The table resources by `dataset.table`.
    tables: BTreeMap<String, Value>,
    /// The tables whose read is refused.
    unreadable: Vec<String>,
    /// A job whose query holds this text is refused.
    refuse: Option<String>,
    /// Every request, in order.
    requests: Vec<(BigQueryHttpMethod, String)>,
    /// The jobs it accepted, in order.
    jobs: Vec<Job>,
}

fn response(status: u16, body: &Value) -> BigQueryHttpResponse {
    BigQueryHttpResponse {
        status,
        body: serde_json::to_vec(body).unwrap(),
    }
}

impl BigQueryHttpPort for FakeWarehouse {
    fn send(
        &mut self,
        method: BigQueryHttpMethod,
        url: &str,
        _token: &BigQueryAccessToken,
        body: Option<Vec<u8>>,
        _timeout: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError> {
        self.requests.push((method, url.to_owned()));
        let tables_root = format!("{BIGQUERY_API_ROOT}/projects/{PROJECT}/datasets/");
        if let (BigQueryHttpMethod::Get, Some(rest)) = (method, url.strip_prefix(&tables_root)) {
            let key = rest.replace("/tables/", ".");
            if self.unreadable.contains(&key) {
                return Ok(response(403, &json!({})));
            }
            return Ok(match self.tables.get(&key) {
                Some(table) => response(200, table),
                None => response(404, &json!({})),
            });
        }
        let jobs_root = format!("{BIGQUERY_API_ROOT}/projects/{PROJECT}/jobs");
        if method == BigQueryHttpMethod::Post && url == jobs_root {
            let body: Value = serde_json::from_slice(&body.ok_or(BigQueryApiError::Transport)?)
                .map_err(|_| BigQueryApiError::InvalidRequest)?;
            let text = |pointer: &str| body.pointer(pointer).and_then(Value::as_str).unwrap();
            let job = Job {
                url: url.to_owned(),
                job_id: text("/jobReference/jobId").to_owned(),
                location: text("/jobReference/location").to_owned(),
                query: text("/configuration/query/query").to_owned(),
            };
            if self
                .refuse
                .as_deref()
                .is_some_and(|refused| job.query.contains(refused))
            {
                return Ok(response(400, &json!({})));
            }
            // `ALTER TABLE `p.d.t` RENAME COLUMN `from` TO `to``, split at the backticks.
            let parts = job.query.split('`').collect::<Vec<_>>();
            let key = parts[1].strip_prefix(&format!("{PROJECT}.")).unwrap();
            let fields = self
                .tables
                .get_mut(key)
                .and_then(|table| table.pointer_mut("/schema/fields"))
                .and_then(Value::as_array_mut)
                .unwrap();
            for field in fields {
                if field["name"]
                    .as_str()
                    .unwrap()
                    .eq_ignore_ascii_case(parts[3])
                {
                    field["name"] = json!(parts[5]);
                }
            }
            let reply = json!({"jobReference": {"projectId": PROJECT, "jobId": job.job_id}});
            self.jobs.push(job);
            return Ok(response(200, &reply));
        }
        let job_root = format!("{jobs_root}/");
        if let (BigQueryHttpMethod::Get, Some(rest)) = (method, url.strip_prefix(&job_root)) {
            let id = rest.split('?').next().unwrap();
            return Ok(if self.jobs.iter().any(|job| job.job_id == id) {
                response(200, &json!({"status": {"state": "DONE"}}))
            } else {
                response(404, &json!({}))
            });
        }
        Err(BigQueryApiError::Transport)
    }
}

type Client = BigQueryRestClient<FakeWarehouse, FakeBigQueryAuth>;

/// A table as `tables.get` returns it, with `columns` as nullable strings.
fn table(columns: &[&str]) -> Value {
    json!({
        "location": LOCATION,
        "schema": {"fields": columns
            .iter()
            .map(|name| json!({"name": name, "type": "STRING", "mode": "NULLABLE"}))
            .collect::<Vec<_>>()},
    })
}

fn client(tables: &[(&str, Value)]) -> Client {
    BigQueryRestClient::new(
        FakeWarehouse {
            tables: tables
                .iter()
                .map(|(name, table)| (format!("{DATASET}.{name}"), table.clone()))
                .collect(),
            ..FakeWarehouse::default()
        },
        FakeBigQueryAuth,
    )
}

/// The streams `names`, each over the table `api_<name>`.
fn streams(names: &[&str]) -> Vec<(String, ExternalTableRef)> {
    names
        .iter()
        .map(|name| {
            (
                (*name).to_owned(),
                ExternalTableRef {
                    project: PROJECT.to_owned(),
                    dataset: DATASET.to_owned(),
                    table: format!("api_{name}"),
                },
            )
        })
        .collect()
}

fn statement(name: &str) -> String {
    format!("ALTER TABLE `{PROJECT}.{DATASET}.api_{name}` RENAME COLUMN `{OLD}` TO `{NEW}`")
}

fn report_of(name: &str, renamed: bool, missing: bool) -> TableRename {
    TableRename {
        stream: name.to_owned(),
        table: format!("{PROJECT}.{DATASET}.api_{name}"),
        renamed: if renamed {
            vec![(OLD.to_owned(), NEW.to_owned())]
        } else {
            Vec::new()
        },
        missing,
    }
}

fn queries(client: &Client) -> Vec<&str> {
    client
        .http
        .jobs
        .iter()
        .map(|job| job.query.as_str())
        .collect()
}

fn writes(client: &Client) -> usize {
    client
        .http
        .requests
        .iter()
        .filter(|(method, _)| *method != BigQueryHttpMethod::Get)
        .count()
}

#[test]
fn renaming_a_column_submits_one_alter_table_statement_in_the_location_of_the_table() {
    let mut client = client(&[("api_items", table(&["id", OLD, "name"]))]);
    let report = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(report, vec![report_of("items", true, false)]);
    assert_eq!(queries(&client), [statement("items")]);
    let job = &client.http.jobs[0];
    assert_eq!(job.location, LOCATION);
    assert_eq!(
        job.url,
        format!("{BIGQUERY_API_ROOT}/projects/{PROJECT}/jobs")
    );
    assert!(!job.job_id.is_empty());
}

#[test]
fn renaming_columns_of_several_tables_submits_the_statements_in_the_order_of_the_streams() {
    let mut client = client(&[
        ("api_items", table(&[OLD])),
        ("api_children", table(&[OLD])),
        ("api_files", table(&[OLD])),
    ]);
    let report = rename_columns(
        &mut client,
        &streams(&["items", "children", "files"]),
        RENAMES,
        false,
    )
    .unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", true, false),
            report_of("children", true, false),
            report_of("files", true, false),
        ]
    );
    assert_eq!(
        queries(&client),
        [
            statement("items"),
            statement("children"),
            statement("files")
        ]
    );
    let mut ids = client
        .http
        .jobs
        .iter()
        .map(|job| job.job_id.clone())
        .collect::<Vec<_>>();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3, "every statement is its own job");
}

#[test]
fn a_dry_run_reads_the_tables_and_submits_no_job() {
    let mut client = client(&[
        ("api_items", table(&["id", OLD])),
        ("api_children", table(&["id", NEW])),
    ]);
    let report = rename_columns(
        &mut client,
        &streams(&["items", "children", "files"]),
        RENAMES,
        true,
    )
    .unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", true, false),
            report_of("children", false, false),
            report_of("files", false, true),
        ]
    );
    assert_eq!(writes(&client), 0);
    assert!(client.http.jobs.is_empty());
    // Nothing changed in the table.
    assert_eq!(
        client.http.tables[&format!("{DATASET}.api_items")],
        table(&["id", OLD])
    );
}

#[test]
fn a_second_run_leaves_a_renamed_table_alone_and_reports_nothing_renamed() {
    let mut client = client(&[("api_items", table(&["id", OLD]))]);
    let first = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(first, vec![report_of("items", true, false)]);
    assert_eq!(
        client.http.tables[&format!("{DATASET}.api_items")],
        table(&["id", NEW])
    );
    let second = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(second, vec![report_of("items", false, false)]);
    assert_eq!(
        client.http.jobs.len(),
        1,
        "the second run submitted nothing"
    );
}

#[test]
fn a_table_that_has_the_new_column_only_is_left_alone() {
    let mut client = client(&[("api_items", table(&["id", NEW]))]);
    let report = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(report, vec![report_of("items", false, false)]);
    assert_eq!(writes(&client), 0);
}

#[test]
fn a_table_that_has_neither_column_is_reported_as_current_and_left_alone() {
    let mut client = client(&[("api_items", table(&["id", "name"]))]);
    let report = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(report, vec![report_of("items", false, false)]);
    assert_eq!(writes(&client), 0);
}

#[test]
fn a_table_that_does_not_exist_is_reported_missing_and_the_others_are_still_renamed() {
    let mut client = client(&[("api_children", table(&[OLD]))]);
    let report = rename_columns(
        &mut client,
        &streams(&["items", "children"]),
        RENAMES,
        false,
    )
    .unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", false, true),
            report_of("children", true, false)
        ]
    );
    assert_eq!(queries(&client), [statement("children")]);
}

#[test]
fn a_table_that_does_not_exist_submits_nothing() {
    let mut client = client(&[]);
    let report = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(report, vec![report_of("items", false, true)]);
    assert_eq!(writes(&client), 0);
}

#[test]
fn a_table_with_both_columns_is_refused_before_any_job_of_any_table_is_submitted() {
    let mut client = client(&[
        ("api_items", table(&["id", OLD])),
        ("api_children", table(&["id", OLD, NEW])),
    ]);
    let refused = rename_columns(
        &mut client,
        &streams(&["items", "children"]),
        RENAMES,
        false,
    );
    assert_eq!(refused, Err("migrate_columns_conflict"));
    assert_eq!(writes(&client), 0);
    assert!(client.http.jobs.is_empty());
}

#[test]
fn column_names_are_compared_without_regard_to_case_as_bigquery_compares_them() {
    // The new name in another case is the same column: renaming onto it would fail in BigQuery,
    // so the table is refused before anything is submitted.
    let upper_new = NEW.to_ascii_uppercase();
    let mut client = client(&[
        ("api_items", table(&["id", OLD])),
        ("api_children", table(&["id", OLD, upper_new.as_str()])),
    ]);
    let refused = rename_columns(
        &mut client,
        &streams(&["items", "children"]),
        RENAMES,
        false,
    );
    assert_eq!(refused, Err("migrate_columns_conflict"));
    assert_eq!(writes(&client), 0);

    // The new name in another case alone is a table that is already current.
    let mut client = client_with_one(table(&["id", upper_new.as_str()]));
    let report = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(report, vec![report_of("items", false, false)]);
    assert_eq!(writes(&client), 0);

    // The old name in another case is still renamed.
    let upper_old = OLD.to_ascii_uppercase();
    let mut client = client_with_one(table(&["id", upper_old.as_str()]));
    let report = rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();
    assert_eq!(report, vec![report_of("items", true, false)]);
    assert_eq!(queries(&client), [statement("items")]);
}

fn client_with_one(table: Value) -> Client {
    client(&[("api_items", table)])
}

#[test]
fn a_refused_statement_fails_with_storage_failed_and_the_later_statements_are_not_submitted() {
    let mut client = client(&[
        ("api_items", table(&[OLD])),
        ("api_children", table(&[OLD])),
        ("api_files", table(&[OLD])),
    ]);
    client.http.refuse = Some("api_children".to_owned());
    let failed = rename_columns(
        &mut client,
        &streams(&["items", "children", "files"]),
        RENAMES,
        false,
    );
    assert_eq!(failed, Err("storage_failed"));
    // The first statement is done and stays done, the refused one changed nothing, and the third
    // was never submitted.
    assert_eq!(queries(&client), [statement("items")]);
    assert_eq!(
        client.http.tables[&format!("{DATASET}.api_files")],
        table(&[OLD])
    );
    assert_eq!(
        client.http.tables[&format!("{DATASET}.api_children")],
        table(&[OLD])
    );
}

#[test]
fn a_migration_stopped_by_a_refused_statement_is_finished_by_running_it_again() {
    let mut client = client(&[
        ("api_items", table(&[OLD])),
        ("api_children", table(&[OLD])),
        ("api_files", table(&[OLD])),
    ]);
    client.http.refuse = Some("api_children".to_owned());
    let names = ["items", "children", "files"];
    assert_eq!(
        rename_columns(&mut client, &streams(&names), RENAMES, false),
        Err("storage_failed")
    );
    client.http.refuse = None;
    let report = rename_columns(&mut client, &streams(&names), RENAMES, false).unwrap();
    assert_eq!(
        report,
        vec![
            report_of("items", false, false),
            report_of("children", true, false),
            report_of("files", true, false),
        ]
    );
    for name in names {
        assert_eq!(
            client.http.tables[&format!("{DATASET}.api_{name}")],
            table(&[NEW])
        );
    }
}

#[test]
fn a_table_that_cannot_be_read_fails_with_storage_failed_before_any_job_is_submitted() {
    let mut client = client(&[
        ("api_items", table(&[OLD])),
        ("api_children", table(&[OLD])),
    ]);
    client.http.unreadable = vec![format!("{DATASET}.api_children")];
    let failed = rename_columns(
        &mut client,
        &streams(&["items", "children"]),
        RENAMES,
        false,
    );
    assert_eq!(failed, Err("storage_failed"));
    assert_eq!(writes(&client), 0);
}

#[test]
fn a_table_without_a_location_fails_with_storage_failed_before_any_job_is_submitted() {
    let mut no_location = table(&[OLD]);
    no_location.as_object_mut().unwrap().remove("location");
    let mut client = client(&[("api_items", table(&[OLD])), ("api_children", no_location)]);
    let failed = rename_columns(
        &mut client,
        &streams(&["items", "children"]),
        RENAMES,
        false,
    );
    assert_eq!(failed, Err("storage_failed"));
    assert_eq!(writes(&client), 0);
}

#[test]
fn a_table_migrated_in_place_is_admitted_by_the_next_run_without_a_patch() {
    // The table a build of the previous contract version created: the payload column under its
    // old name, in the place that name sorts to.
    let config = crate::bigquery_planner::DestinationConfig::parse(&json!({
        "type": "bigquery",
        "project_id": PROJECT,
        "dataset_id": DATASET,
        "location": LOCATION,
        "table_prefix": "api",
        "write_mode": "append",
        "schema": {"type": "object", "required": ["id"], "properties": {
            "id": {"type": "integer"}, "name": {"type": "string"}
        }}
    }))
    .unwrap();
    let desired = config.table_definition(&[]).unwrap();
    let mut previous_fields = desired["schema"]["fields"].as_array().unwrap().clone();
    for field in &mut previous_fields {
        if field["name"] == NEW {
            field["name"] = json!(OLD);
        }
    }
    previous_fields.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let mut previous = desired.clone();
    previous["schema"]["fields"] = Value::Array(previous_fields);
    previous["location"] = json!(LOCATION);
    let mut client = client(&[("api_items", previous)]);

    rename_columns(&mut client, &streams(&["items"]), RENAMES, false).unwrap();

    let names = |table: &Value| {
        table["schema"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| field["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let migrated = client.http.tables[&format!("{DATASET}.api_items")].clone();
    assert_ne!(
        names(&migrated),
        names(&desired),
        "the rename keeps the column where the old name sorted"
    );
    let requests_before = client.http.requests.len();
    let admitted = client
        .ensure_table(
            PROJECT,
            DATASET,
            "api_items",
            desired,
            None,
            false,
            Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(admitted, migrated);
    // One read, nothing written.
    assert_eq!(client.http.requests.len(), requests_before + 1);
    assert_eq!(writes(&client), 1, "the one write is the rename job");
}

/// The identity of a BigQuery stream is the hash of the output schema, which holds the payload
/// column, so it changes with the rename. The identity the previous contract version stored is
/// adopted when its recorded document, with the rename applied, is the current one: the next run
/// then continues the stream instead of refusing it.
#[test]
fn the_identity_a_previous_version_stored_is_adopted_by_the_migration_and_the_next_run_accepts_it()
{
    use runnel_core::commit::store_contract::MemoryObjectStore;
    use runnel_core::commit::{
        CommitControlPort, CommitPointer, ExternalStreamView, ExternalTableRef,
        POINTER_SCHEMA_VERSION, adopt_external_identities, pointer_path, record_output_schema,
    };
    use runnel_core::mapping::OutputIdentity;
    let config = crate::bigquery_planner::DestinationConfig::parse(&json!({
        "type": "bigquery",
        "project_id": PROJECT,
        "dataset_id": DATASET,
        "location": LOCATION,
        "table_prefix": "api",
        "write_mode": "append",
        "schema": {"type": "object", "required": ["id"], "properties": {
            "id": {"type": "integer"}, "name": {"type": "string"}
        }}
    }))
    .unwrap();
    let (schema, format) = config.output_identity().unwrap();
    let current = OutputIdentity { schema, format };
    // What the previous version recorded: the same document with the payload column under its old
    // name, and the hash of that document as the stream's identity.
    let new_document = config.output_schema().unwrap();
    let mut old_document = new_document.clone();
    let properties = old_document["properties"].as_object_mut().unwrap();
    let payload = properties.remove(PAYLOAD_COLUMN).unwrap();
    properties.insert(RETIRED_PAYLOAD_COLUMN.to_owned(), payload);
    let previous = OutputIdentity {
        schema: runnel_core::mapping::schema_document_identity(&old_document).unwrap(),
        format: current.format.clone(),
    };
    assert_ne!(previous.schema, current.schema);

    let timeout = std::time::Duration::from_secs(5);
    let mut store = MemoryObjectStore::default();
    record_output_schema(&mut store, "p", &previous, &old_document, timeout).unwrap();
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    };
    pointer.external_streams.insert(
        "items".into(),
        ExternalStreamView {
            identity: previous.clone(),
            target: ExternalTableRef {
                project: PROJECT.into(),
                dataset: DATASET.into(),
                table: "api_items".into(),
            },
        },
    );
    store
        .compare_and_swap(
            &pointer_path("p"),
            None,
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )
        .unwrap();

    let report =
        adopt_external_identities(&mut store, "p", &current, RENAMES, false, timeout).unwrap();
    assert_eq!(report.streams, ["items"]);
    let stored = store.read(&pointer_path("p"), timeout).unwrap().unwrap();
    let after: CommitPointer = serde_json::from_slice(&stored.bytes).unwrap();
    assert_eq!(after.external_streams["items"].identity, current);
}
