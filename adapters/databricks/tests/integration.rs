//! Live check of the Databricks destination against a workspace. Ignored by default, and it returns
//! early unless the operator sets `RUNNEL_TEST_DATABRICKS_HOST`. It has no default workspace,
//! catalog or bucket, because a default would be a shared resource.
//!
//! - `RUNNEL_TEST_DATABRICKS_HOST`: the https origin of the workspace, with no path.
//! - `RUNNEL_TEST_DATABRICKS_WAREHOUSE`: the SQL warehouse id.
//! - `RUNNEL_TEST_DATABRICKS_CATALOG` and `RUNNEL_TEST_DATABRICKS_SCHEMA`: an existing catalog and
//!   schema the token may use.
//! - `RUNNEL_TEST_DATABRICKS_STAGING_BUCKET` and `RUNNEL_TEST_DATABRICKS_STAGING_PREFIX`: the
//!   staging location.
//! - `RUNNEL_TEST_DATABRICKS_PAT_REFERENCE`: the Secret Manager path of the token, such as
//!   `projects/<project>/secrets/<name>`.
//! - `RUNNEL_TEST_DATABRICKS_PAT`: the token value. The test reads it here and gives it only to the
//!   secret port. It is never printed.
//!
//! Run it with `cargo test -p runnel-databricks --test integration -- --ignored --nocapture`.

use std::time::Duration;

use runnel_core::execution::{ExecutionError, SecretPort, SecretValue};
use runnel_databricks::{Config, connect};
use serde_json::{Value, json};

/// Serves the token from the environment. The version names the reference, so a pin can resolve.
struct EnvSecret;

impl SecretPort for EnvSecret {
    fn access(
        &mut self,
        resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        let value =
            std::env::var("RUNNEL_TEST_DATABRICKS_PAT").map_err(|_| ExecutionError::Secret)?;
        Ok(SecretValue {
            version: format!("{resource}/versions/1"),
            value,
        })
    }
}

fn required(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} must be set when RUNNEL_TEST_DATABRICKS_HOST is"))
}

/// The destination document the environment describes, or `None` when the test is not opted in.
fn document_from_env() -> Option<Value> {
    std::env::var("RUNNEL_TEST_DATABRICKS_HOST").ok()?;
    Some(json!({
        "type": "databricks",
        "host": required("RUNNEL_TEST_DATABRICKS_HOST"),
        "warehouse_id": required("RUNNEL_TEST_DATABRICKS_WAREHOUSE"),
        "catalog": required("RUNNEL_TEST_DATABRICKS_CATALOG"),
        "target_schema": required("RUNNEL_TEST_DATABRICKS_SCHEMA"),
        "staging_bucket": required("RUNNEL_TEST_DATABRICKS_STAGING_BUCKET"),
        "staging_prefix": required("RUNNEL_TEST_DATABRICKS_STAGING_PREFIX"),
        "pat_secret": required("RUNNEL_TEST_DATABRICKS_PAT_REFERENCE"),
    }))
}

#[test]
#[ignore = "needs a Databricks workspace; set the RUNNEL_TEST_DATABRICKS_* variables"]
fn the_warehouse_answers_the_configured_token() {
    let Some(doc) = document_from_env() else {
        eprintln!("skipped: RUNNEL_TEST_DATABRICKS_HOST is not set");
        return;
    };
    let config = Config::parse(&doc).expect("the environment describes a valid destination");
    let (mut api, pins) = connect(&config, &mut EnvSecret, None, Duration::from_secs(60))
        .expect("the token resolves and a client opens");
    assert_eq!(pins.len(), 1, "one secret version is pinned");
    api.check(Duration::from_secs(60))
        .expect("the warehouse answers SELECT 1");
}
