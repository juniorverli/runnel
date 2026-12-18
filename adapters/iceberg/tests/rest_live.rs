//! Live proof of the Iceberg publication against a generic REST catalog and an S3-compatible store.
//!
//! Ignored by default and never run by CI: it creates a namespace, a table, a Parquet data file and
//! two snapshots in the catalog and bucket the operator names. It has no default catalog, namespace or
//! bucket, because a default would be a shared resource. The test is skipped (it prints a line and
//! passes) unless every variable below is set:
//!
//! - `RUNNEL_LIVE_REST_ICEBERG=1`: the opt-in.
//! - `RUNNEL_LIVE_REST_ICEBERG_URI`: the catalog endpoint before `/v1`, such as
//!   `http://127.0.0.1:8181/api/catalog`. Plain http is accepted for a loopback address only.
//! - `RUNNEL_LIVE_REST_ICEBERG_CLIENT_ID` and `RUNNEL_LIVE_REST_ICEBERG_CLIENT_SECRET`: the OAuth2
//!   client credentials of the catalog.
//! - `RUNNEL_LIVE_REST_ICEBERG_NAMESPACE`: the namespace, starting with `runnel_e2e_`.
//! - `RUNNEL_LIVE_REST_ICEBERG_S3_ENDPOINT`, `..._S3_BUCKET`, `..._S3_ACCESS_KEY` and
//!   `..._S3_SECRET_KEY`: the object store the table lives in. The endpoint is loopback http or https.
//!
//! Optional: `..._WAREHOUSE`, `..._SCOPE` (the OAuth2 scope), `..._CLIENT_AUTH=basic` (send the client
//! credentials as HTTP Basic authentication), `..._S3_REGION` (default `us-east-1`) and
//! `..._TABLE_LOCATION`, an `s3://<bucket>/<prefix>` location the table is created at. Without it the
//! catalog chooses the location. The table is named `runnel_e2e_live_<unix time>`.
//!
//! What it proves: the REST client authenticates, creates the table, publishes two snapshots, a retry of
//! the second writes nothing, and the catalog reports both snapshots. Reading the rows back with a
//! query engine, with and without vended credentials, is the job of
//! `dev/scripts/live-proofs/prove-rest-iceberg.sh`, which runs this test first.
//!
//! `cargo test -p runnel-iceberg --features rest,publish,sigv4 --test rest_live -- --ignored --nocapture`
//!
//! Nothing here was run against a real catalog when it was written.
use runnel_core::execution::ObjectPort;
use runnel_formats::iceberg::{IcebergDataFile, encode_iceberg_parquet, iceberg_schema};
use runnel_http::EgressPolicy;
use runnel_iceberg::publish::{Publication, PublishOutcome, publish_snapshot};
use runnel_iceberg::rest::{OAuth2ClientCredentials, ReqwestCatalogHttp, RestCatalog};
use runnel_iceberg::{ClientAuth, LocationScheme};
use runnel_object_store::ObjectStore;
use runnel_s3_client::{S3Config, S3StorageClient, StaticCredentials};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TIMEOUT: Duration = Duration::from_secs(120);
const OPT_IN: &str = "RUNNEL_LIVE_REST_ICEBERG";
const URI_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_URI";
const CLIENT_ID_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_CLIENT_ID";
const CLIENT_SECRET_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_CLIENT_SECRET";
const NAMESPACE_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_NAMESPACE";
const S3_ENDPOINT_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_S3_ENDPOINT";
const S3_BUCKET_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_S3_BUCKET";
const S3_ACCESS_KEY_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_S3_ACCESS_KEY";
const S3_SECRET_KEY_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_S3_SECRET_KEY";
const S3_REGION_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_S3_REGION";
const WAREHOUSE_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_WAREHOUSE";
const SCOPE_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_SCOPE";
const CLIENT_AUTH_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_CLIENT_AUTH";
const TABLE_LOCATION_VAR: &str = "RUNNEL_LIVE_REST_ICEBERG_TABLE_LOCATION";
/// Every namespace and table the proof creates starts with this. Underscores, not hyphens, so the
/// same name is valid on a catalog that restricts identifiers.
const NAME_PREFIX: &str = "runnel_e2e_";

/// Where one live run writes, as the operator named it.
#[derive(Debug, PartialEq, Eq)]
struct LiveTarget {
    uri: String,
    warehouse: Option<String>,
    client_id: String,
    client_secret: String,
    scope: Option<String>,
    client_auth: ClientAuth,
    namespace: String,
    endpoint: String,
    bucket: String,
    access_key: String,
    secret_key: String,
    region: String,
    table_location: Option<String>,
}

/// Why the live test does not write.
#[derive(Debug, PartialEq, Eq)]
enum NoRun {
    /// The operator did not ask for it, or left a variable out: skipped, not failed.
    Skipped(Vec<&'static str>),
    /// The operator asked for it with a value that breaks the rules.
    Refused(String),
}

/// The run's target from the environment, or why there is none. It reads only what `env` returns, so a
/// test can pass any environment. Nothing here has a default that touches a shared resource.
fn live_target(env: impl Fn(&str) -> Option<String>) -> Result<LiveTarget, NoRun> {
    let value = |name: &str| {
        env(name)
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    };
    let opted_in = value(OPT_IN).as_deref() == Some("1");
    let required = [
        URI_VAR,
        CLIENT_ID_VAR,
        CLIENT_SECRET_VAR,
        NAMESPACE_VAR,
        S3_ENDPOINT_VAR,
        S3_BUCKET_VAR,
        S3_ACCESS_KEY_VAR,
        S3_SECRET_KEY_VAR,
    ];
    let mut missing: Vec<&'static str> = Vec::new();
    if !opted_in {
        missing.push(OPT_IN);
    }
    missing.extend(required.into_iter().filter(|name| value(name).is_none()));
    if !missing.is_empty() {
        return Err(NoRun::Skipped(missing));
    }
    let get = |name: &str| value(name).expect("checked above");
    let namespace = get(NAMESPACE_VAR);
    if !namespace.starts_with(NAME_PREFIX) {
        return Err(NoRun::Refused(format!(
            "{NAMESPACE_VAR} must start with `{NAME_PREFIX}`, not `{namespace}`: a shared resource is off limits"
        )));
    }
    let bucket = get(S3_BUCKET_VAR);
    let table_location = value(TABLE_LOCATION_VAR);
    if let Some(location) = &table_location {
        let inside = location
            .strip_prefix(&format!("s3://{bucket}/"))
            .is_some_and(|rest| {
                !rest.is_empty()
                    && rest
                        .trim_end_matches('/')
                        .split('/')
                        .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
            });
        if !inside {
            return Err(NoRun::Refused(format!(
                "{TABLE_LOCATION_VAR} must be s3://{bucket}/<prefix> without empty or dot segments, not `{location}`"
            )));
        }
    }
    let client_auth = match value(CLIENT_AUTH_VAR).as_deref() {
        None | Some("body") => ClientAuth::Body,
        Some("basic") => ClientAuth::Basic,
        Some(other) => {
            return Err(NoRun::Refused(format!(
                "{CLIENT_AUTH_VAR} must be body or basic, not `{other}`"
            )));
        }
    };
    Ok(LiveTarget {
        uri: get(URI_VAR),
        warehouse: value(WAREHOUSE_VAR),
        client_id: get(CLIENT_ID_VAR),
        client_secret: get(CLIENT_SECRET_VAR),
        scope: value(SCOPE_VAR),
        client_auth,
        namespace,
        endpoint: get(S3_ENDPOINT_VAR),
        bucket,
        access_key: get(S3_ACCESS_KEY_VAR),
        secret_key: get(S3_SECRET_KEY_VAR),
        region: value(S3_REGION_VAR).unwrap_or_else(|| "us-east-1".to_owned()),
        table_location,
    })
}

fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// An environment with every required variable set, for the tests of `live_target`.
fn full_env<'a>(extra: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |name: &str| {
        let required = [
            (OPT_IN, "1"),
            (URI_VAR, "http://127.0.0.1:8181/api/catalog"),
            (CLIENT_ID_VAR, "id"),
            (CLIENT_SECRET_VAR, "secret"),
            (NAMESPACE_VAR, "runnel_e2e_ns"),
            (S3_ENDPOINT_VAR, "http://127.0.0.1:9000"),
            (S3_BUCKET_VAR, "lake"),
            (S3_ACCESS_KEY_VAR, "key"),
            (S3_SECRET_KEY_VAR, "secret-key"),
        ];
        extra
            .iter()
            .chain(required.iter())
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    }
}

#[test]
fn the_live_test_is_skipped_until_the_operator_names_every_target() {
    let Err(NoRun::Skipped(missing)) = live_target(|_| None) else {
        panic!("an empty environment must skip");
    };
    assert_eq!(missing.len(), 9);
    assert_eq!(missing[0], OPT_IN);
    // The opt-in alone is not enough, and a missing secret skips.
    let only_opt_in = |name: &str| (name == OPT_IN).then(|| "1".to_owned());
    assert!(matches!(live_target(only_opt_in), Err(NoRun::Skipped(m)) if m.len() == 8));
    let complete = full_env(&[]);
    let without_secret = |name: &str| {
        if name == CLIENT_SECRET_VAR {
            None
        } else {
            complete(name)
        }
    };
    assert_eq!(
        live_target(without_secret),
        Err(NoRun::Skipped(vec![CLIENT_SECRET_VAR]))
    );
    // `1` is the only opt-in.
    let yes = full_env(&[(OPT_IN, "yes")]);
    assert_eq!(live_target(yes), Err(NoRun::Skipped(vec![OPT_IN])));
}

#[test]
fn the_live_test_takes_what_the_operator_set() {
    let target = live_target(full_env(&[
        (CLIENT_AUTH_VAR, "basic"),
        (SCOPE_VAR, "PRINCIPAL_ROLE:ALL"),
        (TABLE_LOCATION_VAR, "s3://lake/e2e/live"),
    ]))
    .unwrap();
    assert_eq!(target.client_auth, ClientAuth::Basic);
    assert_eq!(target.scope.as_deref(), Some("PRINCIPAL_ROLE:ALL"));
    assert_eq!(target.table_location.as_deref(), Some("s3://lake/e2e/live"));
    assert_eq!(target.region, "us-east-1");
    assert_eq!(
        live_target(full_env(&[])).unwrap().client_auth,
        ClientAuth::Body
    );
}

#[test]
fn the_live_test_refuses_a_shared_namespace_and_an_unsafe_location() {
    for extra in [
        &[(NAMESPACE_VAR, "raw")][..],
        &[(CLIENT_AUTH_VAR, "header")],
        &[(TABLE_LOCATION_VAR, "s3://other/e2e")],
        &[(TABLE_LOCATION_VAR, "s3://lake/")],
        &[(TABLE_LOCATION_VAR, "s3://lake/e2e/../x")],
        &[(TABLE_LOCATION_VAR, "gs://lake/e2e")],
    ] {
        assert!(
            matches!(live_target(full_env(extra)), Err(NoRun::Refused(_))),
            "{extra:?} must be refused"
        );
    }
}

#[test]
#[ignore = "writes to the catalog and bucket the operator names; set RUNNEL_LIVE_REST_ICEBERG=1 and the RUNNEL_LIVE_REST_ICEBERG_* variables"]
fn publishes_snapshots_to_a_rest_catalog_on_s3() {
    let target = match live_target(process_env) {
        Ok(target) => target,
        Err(NoRun::Skipped(missing)) => {
            eprintln!(
                "SKIPPED: the live REST Iceberg test needs {} to be set; it writes nothing without them",
                missing.join(", ")
            );
            return;
        }
        Err(NoRun::Refused(reason)) => panic!("refusing to run: {reason}"),
    };
    let run = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let table = format!("{NAME_PREFIX}live_{run}");
    let namespace = target.namespace.as_str();
    let bucket = target.bucket.as_str();

    // The catalog: loopback http is accepted for a catalog on this machine, and https for any other.
    let auth = OAuth2ClientCredentials::new_allowing_loopback(
        target.client_id.clone(),
        target.client_secret.clone(),
        target.scope.clone(),
        None,
    )
    .expect("oauth2 client")
    .with_client_auth(target.client_auth);
    let mut catalog = RestCatalog::new_allowing_loopback(
        &target.uri,
        target.warehouse.as_deref(),
        ReqwestCatalogHttp::default().with_loopback(),
        auth,
    )
    .expect("catalog client");

    // The object store: the same client the s3 destination builds, pointed at the operator's endpoint.
    let client = S3StorageClient::new(
        S3Config {
            region: target.region.clone(),
            endpoint: Some(target.endpoint.trim_end_matches('/').to_owned()),
            path_style: true,
            allow_insecure_loopback: target.endpoint.starts_with("http://"),
            ..S3Config::default()
        },
        Arc::new(StaticCredentials::new(
            target.access_key.clone(),
            target.secret_key.clone(),
            None,
        )),
        EgressPolicy::permissive(),
    )
    .expect("object store client");
    let mut store = ObjectStore::new(bucket.to_owned(), client);

    let schema = json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "name": {"type": "string"}},
        "required": ["id"],
    });
    let records = vec![
        json!({"id": 1, "name": "a", "_runnel_record_json": "{\"id\":1}"}),
        json!({"id": 2, "name": null, "_runnel_record_json": "{\"id\":2}"}),
    ];
    let bytes = encode_iceberg_parquet(&schema, &records).expect("parquet");

    catalog
        .ensure_namespace(namespace, TIMEOUT)
        .expect("namespace");
    let created = catalog
        .create_table(
            namespace,
            &table,
            target.table_location.as_deref(),
            &iceberg_schema(&schema).expect("schema"),
            &json!({"spec-id": 0, "fields": []}),
            TIMEOUT,
        )
        .expect("table");
    let table_location = created.metadata["location"]
        .as_str()
        .expect("table location")
        .trim_end_matches('/')
        .to_owned();
    eprintln!("LIVE_TABLE={namespace}.{table}");
    eprintln!("LIVE_TABLE_LOCATION={table_location}");
    // The data file goes under the table's location, in the operator's bucket, so the table lists no
    // file outside itself. The test stops before it writes when the catalog put the table elsewhere.
    let table_prefix = table_location
        .strip_prefix(&format!("s3://{bucket}/"))
        .unwrap_or_else(|| {
            panic!(
                "the catalog put the table outside s3://{bucket}/: {table_location}; \
                 drop the table {namespace}.{table} and set {TABLE_LOCATION_VAR}"
            )
        })
        .to_owned();
    let data_relative = format!("{table_prefix}/data/part-00000.parquet");
    store
        .put(&data_relative, bytes.clone(), TIMEOUT)
        .expect("data file");
    let files = [IcebergDataFile {
        path: format!("s3://{bucket}/{data_relative}"),
        record_count: 2,
        file_size_in_bytes: bytes.len() as i64,
        partition_day: None,
    }];

    let publication = |snapshot_id: u64, attempt: &'static str| Publication {
        namespace,
        table: &table,
        json_schema: &schema,
        snapshot_id,
        run_id: "live-run",
        pipeline_id: "runnel-e2e-live",
        timestamp_ms: run as i64 * 1000 + snapshot_id as i64,
        operation: "append",
        diff: false,
        files: &files,
        partition_column: None,
        bucket,
        scheme: LocationScheme::S3,
        attempt,
    };
    for (snapshot_id, attempt) in [(1, "live-1"), (2, "live-2")] {
        let outcome = publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(snapshot_id, attempt),
            TIMEOUT,
        )
        .unwrap_or_else(|error| panic!("publication {snapshot_id} failed: {error:?}"));
        let PublishOutcome::Published {
            metadata_location, ..
        } = outcome
        else {
            panic!("publication {snapshot_id} should commit, got {outcome:?}");
        };
        eprintln!("LIVE_METADATA_{snapshot_id}={metadata_location}");
    }
    // A retry of the second snapshot commits nothing and writes nothing new to the catalog.
    let retry = publish_snapshot(&mut catalog, &mut store, &publication(2, "live-3"), TIMEOUT)
        .expect("retry");
    assert_eq!(retry, PublishOutcome::AlreadyPublished);

    // The catalog reports both snapshots, and the second is current.
    let loaded = catalog
        .load_table(namespace, &table, TIMEOUT)
        .expect("load")
        .expect("the table exists");
    let snapshots = loaded.metadata["snapshots"]
        .as_array()
        .expect("snapshots in the table metadata");
    assert_eq!(snapshots.len(), 2, "two snapshots: {snapshots:?}");
    assert_eq!(loaded.metadata["current-snapshot-id"].as_i64(), Some(2));
    eprintln!("LIVE_SNAPSHOTS=2");
}
