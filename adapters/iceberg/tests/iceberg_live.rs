//! Live proof of the Iceberg publication against a BigLake catalog in a development project.
//!
//! Ignored by default: it creates a namespace, a table, Parquet data files and snapshots in the
//! dev project below. It has no default catalog, namespace or bucket prefix, because a default would
//! be a shared resource. The operator names all three, and the test is skipped (it prints a line and
//! passes) unless every variable is set:
//!
//! - `RUNNEL_LIVE_ICEBERG=1`: the opt-in.
//! - `RUNNEL_LIVE_ICEBERG_CATALOG`: the BigLake catalog, starting with `runnel-e2e-`.
//! - `RUNNEL_LIVE_ICEBERG_NAMESPACE`: the namespace, starting with `runnel-e2e-`.
//! - `RUNNEL_LIVE_ICEBERG_BUCKET_PREFIX`: the object prefix in the test bucket, such as
//!   `e2e-iceberg`. The table the catalog creates must sit under it, or the test stops before it
//!   writes a data file.
//!
//! The table is named `runnel-e2e-live-<unix time>`. Run it with ADC credentials that can write to the
//! catalog and the bucket, after creating the catalog and namespace under the bucket prefix:
//!
//! `RUNNEL_LIVE_ICEBERG=1 RUNNEL_LIVE_ICEBERG_CATALOG=runnel-e2e-... RUNNEL_LIVE_ICEBERG_NAMESPACE=runnel-e2e-... RUNNEL_LIVE_ICEBERG_BUCKET_PREFIX=e2e-... cargo test -p runnel-iceberg --features biglake,publish --test iceberg_live -- --ignored --nocapture`
use runnel_core::execution::ObjectPort;
use runnel_formats::iceberg::{IcebergDataFile, encode_iceberg_parquet, iceberg_schema};
use runnel_gcp_auth::GoogleAdcTokenProvider;
use runnel_gcs::GcsObjectStore;
use runnel_gcs_client::GoogleStorageClient;
use runnel_iceberg::LocationScheme;
use runnel_iceberg::biglake::{biglake_catalog, biglake_http};
use runnel_iceberg::publish::{Publication, PublishOutcome, publish_snapshot};
use serde_json::json;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const DEFAULT_PROJECT: &str = "example-project";
const DEFAULT_BUCKET: &str = "example-bucket";
const PROJECT_VAR: &str = "RUNNEL_LIVE_ICEBERG_PROJECT";
const BUCKET_VAR: &str = "RUNNEL_LIVE_ICEBERG_BUCKET";

fn live_project_and_bucket(env: impl Fn(&str) -> Option<String>) -> (String, String) {
    let project = env(PROJECT_VAR)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_PROJECT.to_owned());
    let bucket = env(BUCKET_VAR)
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_BUCKET.to_owned());
    (project, bucket)
}
const BASE: &str = "https://biglake.googleapis.com/iceberg/v1/restcatalog";
const TIMEOUT: Duration = Duration::from_secs(120);

/// The operator's opt-in: `1` allows the test to write to the dev project.
const OPT_IN: &str = "RUNNEL_LIVE_ICEBERG";
/// The catalog the test writes to. It has no default: a default would be a shared resource.
const CATALOG_VAR: &str = "RUNNEL_LIVE_ICEBERG_CATALOG";
/// The namespace the test creates its table in. It has no default either.
const NAMESPACE_VAR: &str = "RUNNEL_LIVE_ICEBERG_NAMESPACE";
/// The object prefix inside the bucket that every table and data file must live under.
const PREFIX_VAR: &str = "RUNNEL_LIVE_ICEBERG_BUCKET_PREFIX";
/// Rule of the cloud proofs: every catalog, namespace and table the cloud tests create starts with this.
const NAME_PREFIX: &str = "runnel-e2e-";

/// Where one live run writes, as the operator named it.
#[derive(Debug, PartialEq, Eq)]
struct LiveTarget {
    catalog: String,
    namespace: String,
    /// The bucket prefix without a leading or trailing slash.
    bucket_prefix: String,
}

impl LiveTarget {
    /// Whether `location` is an object path under the configured test bucket and prefix.
    fn holds(&self, location: &str, bucket: &str) -> bool {
        location
            .strip_prefix(&format!("gs://{bucket}/{}/", self.bucket_prefix))
            .is_some_and(|rest| !rest.is_empty())
    }
}

/// Why the live test does not write.
#[derive(Debug, PartialEq, Eq)]
enum NoRun {
    /// The operator did not ask for it: the test is skipped, not failed.
    Skipped(Vec<&'static str>),
    /// The operator asked for it with a name that breaks the cloud rules.
    Refused(String),
}

/// The run's target from the environment, or why there is none. It reads only what `env` returns, so a
/// test can pass any environment. Nothing here has a default that touches a shared resource.
fn live_target(env: impl Fn(&str) -> Option<String>) -> Result<LiveTarget, NoRun> {
    let value = |name: &str| env(name).map(|value| value.trim().to_owned());
    let opted_in = value(OPT_IN).as_deref() == Some("1");
    let [catalog, namespace, prefix] =
        [CATALOG_VAR, NAMESPACE_VAR, PREFIX_VAR].map(|name| value(name).filter(|v| !v.is_empty()));
    let missing: Vec<&'static str> = [
        (OPT_IN, opted_in),
        (CATALOG_VAR, catalog.is_some()),
        (NAMESPACE_VAR, namespace.is_some()),
        (PREFIX_VAR, prefix.is_some()),
    ]
    .into_iter()
    .filter_map(|(name, set)| (!set).then_some(name))
    .collect();
    let (Some(catalog), Some(namespace), Some(prefix), true) =
        (catalog, namespace, prefix, opted_in)
    else {
        return Err(NoRun::Skipped(missing));
    };
    for (name, value) in [(CATALOG_VAR, &catalog), (NAMESPACE_VAR, &namespace)] {
        if !value.starts_with(NAME_PREFIX) {
            return Err(NoRun::Refused(format!(
                "{name} must start with `{NAME_PREFIX}`, not `{value}`: a shared resource is off limits"
            )));
        }
    }
    let bucket_prefix = prefix.strip_suffix('/').unwrap_or(&prefix);
    if bucket_prefix.is_empty()
        || bucket_prefix
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(NoRun::Refused(format!(
            "{PREFIX_VAR} must be a relative object prefix without empty or dot segments, not `{prefix}`"
        )));
    }
    Ok(LiveTarget {
        catalog,
        namespace,
        bucket_prefix: bucket_prefix.to_owned(),
    })
}

fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

#[test]
fn the_live_test_is_skipped_until_the_operator_names_every_target() {
    let none = |_: &str| None;
    assert_eq!(
        live_target(none),
        Err(NoRun::Skipped(vec![
            OPT_IN,
            CATALOG_VAR,
            NAMESPACE_VAR,
            PREFIX_VAR
        ]))
    );
    // The opt-in alone is not enough: the names have no defaults.
    let only_opt_in = |name: &str| (name == OPT_IN).then(|| "1".to_owned());
    assert_eq!(
        live_target(only_opt_in),
        Err(NoRun::Skipped(vec![CATALOG_VAR, NAMESPACE_VAR, PREFIX_VAR]))
    );
    // The names without the opt-in are not enough either.
    let names_only = |name: &str| match name {
        CATALOG_VAR => Some("runnel-e2e-iceberg".to_owned()),
        NAMESPACE_VAR => Some("runnel-e2e-ns".to_owned()),
        PREFIX_VAR => Some("e2e-live".to_owned()),
        _ => None,
    };
    assert_eq!(live_target(names_only), Err(NoRun::Skipped(vec![OPT_IN])));
    // An empty value is unset.
    let empty = |_: &str| Some("  ".to_owned());
    assert!(matches!(live_target(empty), Err(NoRun::Skipped(_))));
    // `1` is the only opt-in.
    let yes = |name: &str| (name == OPT_IN).then(|| "yes".to_owned());
    assert!(matches!(live_target(yes), Err(NoRun::Skipped(_))));
}

fn named(catalog: &str, namespace: &str, prefix: &str) -> impl Fn(&str) -> Option<String> {
    let values = [
        (OPT_IN, "1".to_owned()),
        (CATALOG_VAR, catalog.to_owned()),
        (NAMESPACE_VAR, namespace.to_owned()),
        (PREFIX_VAR, prefix.to_owned()),
    ];
    move |name: &str| {
        values
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.clone())
    }
}

#[test]
fn the_live_test_takes_the_names_the_operator_set() {
    assert_eq!(
        live_target(named("runnel-e2e-iceberg", "runnel-e2e-ns", "e2e-live/")),
        Ok(LiveTarget {
            catalog: "runnel-e2e-iceberg".into(),
            namespace: "runnel-e2e-ns".into(),
            bucket_prefix: "e2e-live".into(),
        })
    );
}

#[test]
fn the_live_test_refuses_the_shared_catalog_and_namespace_and_an_unsafe_prefix() {
    // The names the test used to hardcode are shared resources.
    for (catalog, namespace, prefix) in [
        ("runnel-iceberg-test", "runnel-e2e-ns", "e2e-live"),
        ("runnel-e2e-iceberg", "runnel_live", "e2e-live"),
        ("runnel-e2e-iceberg", "runnel-e2e-ns", "/"),
        ("runnel-e2e-iceberg", "runnel-e2e-ns", "/e2e-live"),
        ("runnel-e2e-iceberg", "runnel-e2e-ns", "e2e-live/../other"),
        ("runnel-e2e-iceberg", "runnel-e2e-ns", "e2e-live//x"),
        ("runnel-e2e-iceberg", "runnel-e2e-ns", "./e2e-live"),
    ] {
        assert!(
            matches!(
                live_target(named(catalog, namespace, prefix)),
                Err(NoRun::Refused(_))
            ),
            "{catalog} {namespace} {prefix:?} must be refused"
        );
    }
}

#[test]
fn a_table_must_sit_under_the_bucket_prefix() {
    let target = LiveTarget {
        catalog: "runnel-e2e-iceberg".into(),
        namespace: "runnel-e2e-ns".into(),
        bucket_prefix: "e2e-live".into(),
    };
    assert!(target.holds(
        &format!("gs://{DEFAULT_BUCKET}/e2e-live/_biglake/ns/t"),
        DEFAULT_BUCKET
    ));
    assert!(!target.holds(
        &format!("gs://{DEFAULT_BUCKET}/iceberg-test/_biglake/ns/t"),
        DEFAULT_BUCKET
    ));
    assert!(
        !target.holds(
            &format!("gs://{DEFAULT_BUCKET}/e2e-live-other/t"),
            DEFAULT_BUCKET
        ),
        "a sibling prefix is not under the prefix"
    );
    assert!(!target.holds("gs://another-bucket/e2e-live/t", DEFAULT_BUCKET));

    let (proj, bkt) = live_project_and_bucket(|k| match k {
        "RUNNEL_LIVE_ICEBERG_PROJECT" => Some("custom-proj".into()),
        "RUNNEL_LIVE_ICEBERG_BUCKET" => Some("custom-bkt".into()),
        _ => None,
    });
    assert_eq!((proj.as_str(), bkt.as_str()), ("custom-proj", "custom-bkt"));
}

#[test]
#[ignore = "writes to example-project; set RUNNEL_LIVE_ICEBERG=1 and the catalog, namespace and bucket prefix variables"]
fn publishes_snapshots_to_a_biglake_catalog() {
    let target = match live_target(process_env) {
        Ok(target) => target,
        Err(NoRun::Skipped(missing)) => {
            eprintln!(
                "SKIPPED: the live Iceberg test needs {} to be set; it writes nothing without them",
                missing.join(", ")
            );
            return;
        }
        Err(NoRun::Refused(reason)) => panic!("refusing to run: {reason}"),
    };
    let (project, bucket) = live_project_and_bucket(process_env);
    let (catalog_name, namespace) = (target.catalog.as_str(), target.namespace.as_str());
    let run = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let table = format!("{NAME_PREFIX}live-{run}");
    let warehouse = format!("bl://projects/{project}/catalogs/{catalog_name}");
    let mut catalog = biglake_catalog(
        BASE,
        &warehouse,
        biglake_http(&project).expect("quota project header"),
        GoogleAdcTokenProvider::default(),
    )
    .expect("catalog client");
    let mut store = GcsObjectStore::new(bucket.clone(), GoogleStorageClient::default());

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

    // The catalog chooses the table location (it must sit under the namespace path). The data
    // file is written under that location, so the table never lists files outside itself. The
    // operator creates the catalog and the namespace with locations under the bucket prefix; the test stops before it writes any data
    // file when the table landed anywhere else.
    catalog
        .ensure_namespace(namespace, TIMEOUT)
        .expect("namespace");
    let created = catalog
        .create_table(
            namespace,
            &table,
            None,
            &iceberg_schema(&schema).expect("schema"),
            &json!({"spec-id": 0, "fields": []}),
            TIMEOUT,
        )
        .expect("table");
    let table_location = created.metadata["location"]
        .as_str()
        .expect("table location")
        .to_string();
    eprintln!("LIVE_TABLE={namespace}.{table}");
    eprintln!("LIVE_TABLE_LOCATION={table_location}");
    assert!(
        target.holds(&table_location, &bucket),
        "the catalog put the table outside gs://{bucket}/{}/: {table_location}; \
         drop the table {namespace}.{table} and recreate the catalog and namespace under the prefix",
        target.bucket_prefix
    );
    let table_prefix = table_location
        .strip_prefix(&format!("gs://{bucket}/"))
        .expect("table location is in the test bucket")
        .to_string();
    let data_relative = format!("{table_prefix}/data/part-00000.parquet");
    store
        .put(&data_relative, bytes.clone(), TIMEOUT)
        .expect("data file");
    let files = [IcebergDataFile {
        path: format!("gs://{bucket}/{data_relative}"),
        record_count: 2,
        file_size_in_bytes: bytes.len() as i64,
        partition_day: None,
    }];

    let first = publish_snapshot(
        &mut catalog,
        &mut store,
        &Publication {
            namespace,
            table: &table,
            json_schema: &schema,
            snapshot_id: 1,
            run_id: "live-run",
            pipeline_id: "runnel-e2e-live",
            timestamp_ms: run as i64 * 1000,
            operation: "append",
            diff: false,
            files: &files,
            partition_column: None,
            bucket: &bucket,
            scheme: LocationScheme::Gs,
            attempt: "live-1",
        },
        TIMEOUT,
    )
    .expect("first publication");
    let PublishOutcome::Published {
        metadata_location: first_location,
        ..
    } = first
    else {
        panic!("first publication should commit, got {first:?}");
    };
    eprintln!("LIVE_METADATA_1={first_location}");

    let second = publish_snapshot(
        &mut catalog,
        &mut store,
        &Publication {
            namespace,
            table: &table,
            json_schema: &schema,
            snapshot_id: 2,
            run_id: "live-run",
            pipeline_id: "runnel-e2e-live",
            timestamp_ms: run as i64 * 1000 + 1,
            operation: "append",
            diff: false,
            files: &files,
            partition_column: None,
            bucket: &bucket,
            scheme: LocationScheme::Gs,
            attempt: "live-2",
        },
        TIMEOUT,
    )
    .expect("second publication");
    let PublishOutcome::Published {
        metadata_location: second_location,
        ..
    } = second
    else {
        panic!("second publication should commit, got {second:?}");
    };
    eprintln!("LIVE_METADATA_2={second_location}");

    let retry = publish_snapshot(
        &mut catalog,
        &mut store,
        &Publication {
            namespace,
            table: &table,
            json_schema: &schema,
            snapshot_id: 2,
            run_id: "live-run",
            pipeline_id: "runnel-e2e-live",
            timestamp_ms: run as i64 * 1000 + 1,
            operation: "append",
            diff: false,
            files: &files,
            partition_column: None,
            bucket: &bucket,
            scheme: LocationScheme::Gs,
            attempt: "live-3",
        },
        TIMEOUT,
    )
    .expect("retry");
    assert_eq!(retry, PublishOutcome::AlreadyPublished);
}
