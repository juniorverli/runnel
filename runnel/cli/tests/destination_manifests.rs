//! For every compiled destination adapter, the manifest under `destinations/` and the
//! adapter's own contract name the same values. The adapter's `allowed_fields` and, when it has one,
//! its `specification()` are compared with the manifest's `config_schema`: the same property names,
//! the same required names and the same secret leaves, without the fields the Pipeline owns and
//! without `type` (the manifest's `destination_type` names the destination type). A manifest and its adapter cannot
//! disagree without this test failing. Each adapter is covered under its own Cargo feature.

use std::collections::BTreeSet;
use std::sync::Once;

use runnel_core::destinations::{catalog_entry, registered};

fn destination_manifest(id: &str) -> Option<Value> {
    catalog_entry(id).map(|entry| entry.manifest)
}
use runnel_core::documents::PIPELINE_OWNED_DESTINATION_FIELDS;
use runnel_core::spec_secret_paths;
use serde_json::Value;

static REGISTER: Once = Once::new();

/// Registers every adapter this build compiles in, and returns the destination types.
fn register_compiled() -> Vec<&'static str> {
    let mut types: Vec<&'static str> = Vec::new();
    REGISTER.call_once(|| {
        runnel_destinations::devnull::register_devnull().expect("devnull");
        #[cfg(feature = "sheets")]
        runnel_sheets::destination::register_destination().expect("sheets");
        #[cfg(feature = "pubsub")]
        runnel_pubsub::destination::register_destination().expect("pubsub");
        #[cfg(feature = "gcs")]
        runnel_gcs::register_gcs().expect("gcs");
        #[cfg(feature = "localfs")]
        runnel_local::register_local().expect("local");
        #[cfg(feature = "s3")]
        runnel_s3::register_s3().expect("s3");
        #[cfg(feature = "azure")]
        runnel_azure_blob::register_azure_blob().expect("azure_blob");
        #[cfg(feature = "bigquery")]
        runnel_bigquery::bigquery_control::register().expect("bigquery");
        #[cfg(feature = "databricks")]
        runnel_databricks::register().expect("databricks");
        #[cfg(feature = "duckdb")]
        runnel_duckdb::register().expect("duckdb");
        #[cfg(feature = "mysql")]
        runnel_mysql::register().expect("mysql");
        #[cfg(feature = "mssql")]
        runnel_mssql::register().expect("mssql");
        #[cfg(feature = "postgres-destination")]
        runnel_postgres::destination::register_destination().expect("postgres");
        #[cfg(feature = "snowflake")]
        runnel_snowflake::register().expect("snowflake");
        #[cfg(feature = "redshift")]
        runnel_redshift::register().expect("redshift");
        #[cfg(feature = "clickhouse")]
        runnel_clickhouse::register().expect("clickhouse");
        #[cfg(feature = "kafka")]
        runnel_kafka::register().expect("kafka");
    });
    types.push("devnull");
    #[cfg(feature = "sheets")]
    types.push("sheets");
    #[cfg(feature = "pubsub")]
    types.push("pubsub");
    #[cfg(feature = "gcs")]
    types.push("gcs");
    #[cfg(feature = "localfs")]
    types.push("local");
    #[cfg(feature = "s3")]
    types.push("s3");
    #[cfg(feature = "azure")]
    types.push("azure_blob");
    #[cfg(feature = "bigquery")]
    types.push("bigquery");
    #[cfg(feature = "databricks")]
    types.push("databricks");
    #[cfg(feature = "duckdb")]
    types.push("duckdb");
    #[cfg(feature = "mysql")]
    types.push("mysql");
    #[cfg(feature = "mssql")]
    types.push("mssql");
    #[cfg(feature = "postgres-destination")]
    types.push("postgres");
    #[cfg(feature = "snowflake")]
    types.push("snowflake");
    #[cfg(feature = "redshift")]
    types.push("redshift");
    #[cfg(feature = "clickhouse")]
    types.push("clickhouse");
    #[cfg(feature = "kafka")]
    types.push("kafka");
    types
}

fn names(object: Option<&Value>) -> BTreeSet<String> {
    object
        .and_then(Value::as_object)
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default()
}

fn required(schema: &Value) -> BTreeSet<String> {
    schema["required"]
        .as_array()
        .map(|list| {
            list.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn destination_values(set: BTreeSet<String>) -> BTreeSet<String> {
    set.into_iter()
        .filter(|name| {
            name != "type" && !PIPELINE_OWNED_DESTINATION_FIELDS.contains(&name.as_str())
        })
        .collect()
}

fn is_secret_name(name: &str) -> bool {
    name == "secret" || name.ends_with("_secret")
}

fn check(destination_type: &str) {
    let manifest = destination_manifest(destination_type).expect("manifest exists");
    let schema = &manifest["config_schema"];
    let registration = registered(destination_type).expect("adapter registered");
    let manifest_properties = names(schema.get("properties"));
    assert_eq!(
        manifest_properties,
        destination_values(
            registration
                .contract
                .allowed_fields()
                .iter()
                .map(|f| (*f).to_owned())
                .collect()
        ),
        "{destination_type}: manifest properties differ from the adapter's allowed_fields",
    );
    let manifest_secrets = spec_secret_paths(schema);
    let named_secrets: BTreeSet<String> = manifest_properties
        .iter()
        .filter(|n| is_secret_name(n))
        .cloned()
        .collect();
    assert_eq!(
        manifest_secrets, named_secrets,
        "{destination_type}: secret markers differ from the secret field names"
    );
    let specification_dump = registration.contract.specification();
    let Some(specification) = specification_dump else {
        return;
    };
    let spec = &specification["connection_specification"];
    assert_eq!(
        manifest_properties,
        destination_values(names(spec.get("properties"))),
        "{destination_type}: manifest properties differ from the adapter's specification",
    );
    assert_eq!(
        destination_values(required(schema)),
        destination_values(required(spec)),
        "{destination_type}: required values differ from the adapter's specification",
    );
    assert_eq!(
        manifest_secrets,
        spec_secret_paths(spec),
        "{destination_type}: secrets differ from the adapter's specification",
    );
}

#[test]
fn manifest_and_adapter_name_the_same_values() {
    let types = register_compiled();
    assert!(
        !types.is_empty(),
        "this build compiles no destination adapter"
    );
    // DUMP_SPECS=<dir> writes each adapter's allowed fields and specification, for regenerating manifests.
    if let Ok(dir) = std::env::var("DUMP_SPECS") {
        for destination_type in &types {
            let contract = &registered(destination_type).unwrap().contract;
            let dump = serde_json::json!({"allowed": contract.allowed_fields(), "spec": contract.specification()});
            std::fs::write(format!("{dir}/{destination_type}.json"), dump.to_string()).unwrap();
        }
    }
    for destination_type in types {
        check(destination_type);
    }
}

#[test]
fn the_manifest_header_agrees_with_the_adapter_that_executes_it() {
    for destination_type in register_compiled() {
        let manifest = destination_manifest(destination_type).unwrap();
        assert_eq!(manifest["destination_type"], destination_type);
        let unavailable = manifest.get("status").is_some();
        assert!(
            !unavailable,
            "{destination_type}: every shipped destination manifest is available or opt-in and carries no unavailable status",
        );
    }
}
