//! Golden values for the BigQuery planner's persisted identities and write plans. The literals
//! were captured from the `runnel-bigquery` crate before the planner moved into the combined GCP crate and back here
//!. A changed literal means a digest preimage, a table or job name, or a write
//! script changed, and existing datasets would no longer match it.
use runnel_bigquery::bigquery_planner::{
    DestinationConfig, TableRef, WriteMode, connection_label_value, plan_write, query_job_id,
    scoped_connection_label_value,
};
use serde_json::{Value, json};

const OWNER: &str = "0123456789abcdef0123456789abcdef";

fn document() -> Value {
    json!({
        "type": "bigquery",
        "project_id": "runnel-test-1",
        "dataset_id": "analytics",
        "location": "US",
        "table_prefix": "api",
        "write_mode": "append",
        "schema": {"type": "object", "required": ["id"], "properties": {
            "id": {"type": "integer"}, "payload": {"type": "object"}
        }}
    })
}

fn names(table: &TableRef) -> (&str, &str, &str) {
    (&table.project, &table.dataset, &table.table)
}

#[test]
fn output_identity_pins_the_bigquery_contract() {
    let config = DestinationConfig::parse(&document()).unwrap();
    assert_eq!(
        config.output_identity().unwrap(),
        (
            "33e2b7fe9a11e3d4f458bb4476625b4dec15e019a4324b8e3f787d279d4bd1d1".to_owned(),
            "0a4b359eb81861b2335b997db6b6df6555c8289ff49de7245c5c7449dd07585e".to_owned(),
        )
    );
}

#[test]
fn table_staging_job_and_label_names_pin_plain_and_namespaced_streams() {
    let config = DestinationConfig::parse(&document()).unwrap();
    let plain = "[null,\"items\"]";
    let namespaced = "[\"analytics\",\"items\"]";
    assert_eq!(
        names(&config.table_for_stream("conn", plain).unwrap()),
        (
            "runnel-test-1",
            "analytics",
            "api_48ac414276361201c0803640e96dc36f"
        )
    );
    assert_eq!(
        names(&config.table_for_stream("conn", namespaced).unwrap()),
        (
            "runnel-test-1",
            "analytics",
            "api_122499feb3f53dde29b07f97c8ec0ea7"
        )
    );
    assert_eq!(
        names(
            &config
                .table_for_scoped_stream("control-bucket-one", "conn", plain)
                .unwrap()
        ),
        (
            "runnel-test-1",
            "analytics",
            "api_3c7252dc46e9527f34f168dee1e0c7bc"
        )
    );
    assert_eq!(
        names(
            &config
                .table_for_scoped_stream("control-bucket-one", "conn", namespaced)
                .unwrap()
        ),
        (
            "runnel-test-1",
            "analytics",
            "api_43311fea4776dc4cd20563510ef69fde"
        )
    );
    assert_eq!(
        config
            .staging_table_for_attempt("run-1", "attempt-1", plain)
            .unwrap(),
        "stage_853e25368645ef05ab3476a90c608de3"
    );
    assert_eq!(
        config
            .staging_table_for_attempt("run-1", "attempt-1", namespaced)
            .unwrap(),
        "stage_f50b524cd05cf2b69de98835ed9d3fbc"
    );
    assert_eq!(
        connection_label_value("conn").unwrap(),
        "4fc9364b4bee1084aacc35beb4b7caf7"
    );
    assert_eq!(
        scoped_connection_label_value("control-bucket-one", "conn").unwrap(),
        "59434b3ab36522c4a9220e3c3456d88e"
    );
    assert_eq!(
        query_job_id("run-1", "attempt-1", "load:x").unwrap(),
        "runnel_101484b4e5984549a880cc826ac91ab6ace599a41476b54624a826f1385238af"
    );
}

#[test]
fn write_plans_pin_all_five_modes() {
    let target = TableRef {
        project: "my-project".into(),
        dataset: "analytics".into(),
        table: "pokemon".into(),
    };
    let staging = TableRef {
        table: "stage_attempt_123".into(),
        ..target.clone()
    };
    let columns = vec!["id".to_owned(), "airbyte_extracted_at".to_owned()];
    let plans = [
        (WriteMode::FullRefreshOverwrite, FULL_REFRESH_OVERWRITE),
        (WriteMode::FullRefreshAppend, FULL_REFRESH_APPEND),
        (
            WriteMode::FullRefreshOverwriteDeduped,
            FULL_REFRESH_OVERWRITE_DEDUPED,
        ),
        (WriteMode::IncrementalAppend, INCREMENTAL_APPEND),
        (
            WriteMode::IncrementalAppendDeduped,
            INCREMENTAL_APPEND_DEDUPED,
        ),
    ];
    for (mode, expected) in plans {
        let plan = plan_write(
            mode,
            &target,
            &staging,
            &columns,
            &["id".into()],
            None,
            "airbyte_extracted_at",
            OWNER,
        )
        .unwrap();
        assert_eq!(plan.sql, expected, "{mode:?}");
    }
}

const FULL_REFRESH_OVERWRITE: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("runnel-connection", "0123456789abcdef0123456789abcdef")%') = 1 AS 'RNL-BIGQUERY-TABLE-NOT-OWNED';
DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TRUE;
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `airbyte_extracted_at`) SELECT `id`, `airbyte_extracted_at` FROM (SELECT `id`, `airbyte_extracted_at`, `_runnel_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_runnel_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1);
COMMIT TRANSACTION;"#;

const FULL_REFRESH_APPEND: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("runnel-connection", "0123456789abcdef0123456789abcdef")%') = 1 AS 'RNL-BIGQUERY-TABLE-NOT-OWNED';
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `airbyte_extracted_at`) SELECT `id`, `airbyte_extracted_at` FROM (SELECT `id`, `airbyte_extracted_at`, `_runnel_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_runnel_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1);
COMMIT TRANSACTION;"#;

const FULL_REFRESH_OVERWRITE_DEDUPED: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("runnel-connection", "0123456789abcdef0123456789abcdef")%') = 1 AS 'RNL-BIGQUERY-TABLE-NOT-OWNED';
CREATE TEMP TABLE `_runnel_replacement` AS SELECT `id`, `airbyte_extracted_at` FROM (SELECT `id`, `airbyte_extracted_at`, `_runnel_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_runnel_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1) QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_runnel_stage_ordinal` DESC, TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1;
DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TRUE;
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `airbyte_extracted_at`) SELECT `id`, `airbyte_extracted_at` FROM `_runnel_replacement`;
COMMIT TRANSACTION;"#;

const INCREMENTAL_APPEND: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("runnel-connection", "0123456789abcdef0123456789abcdef")%') = 1 AS 'RNL-BIGQUERY-TABLE-NOT-OWNED';
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `airbyte_extracted_at`) SELECT `id`, `airbyte_extracted_at` FROM (SELECT `id`, `airbyte_extracted_at`, `_runnel_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_runnel_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1);
COMMIT TRANSACTION;"#;

const INCREMENTAL_APPEND_DEDUPED: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("runnel-connection", "0123456789abcdef0123456789abcdef")%') = 1 AS 'RNL-BIGQUERY-TABLE-NOT-OWNED';
CREATE TEMP TABLE `_runnel_delta_keys` AS SELECT DISTINCT TO_JSON_STRING(STRUCT(`id`)) AS `_runnel_key` FROM (SELECT `id`, `airbyte_extracted_at`, `_runnel_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_runnel_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1);
CREATE TEMP TABLE `_runnel_replacement` AS SELECT `id`, `airbyte_extracted_at` FROM (SELECT `id`, `airbyte_extracted_at`, 0 AS `_runnel_source_priority`, 0 AS `_runnel_stage_ordinal` FROM `my-project`.`analytics`.`pokemon` WHERE TO_JSON_STRING(STRUCT(`id`)) IN (SELECT `_runnel_key` FROM `_runnel_delta_keys`) UNION ALL SELECT `id`, `airbyte_extracted_at`, 1 AS `_runnel_source_priority`, `_runnel_stage_ordinal` FROM (SELECT `id`, `airbyte_extracted_at`, `_runnel_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_runnel_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1)) QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_runnel_source_priority` DESC, `_runnel_stage_ordinal` DESC, TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC) = 1;
DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TO_JSON_STRING(STRUCT(`id`)) IN (SELECT `_runnel_key` FROM `_runnel_delta_keys`);
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `airbyte_extracted_at`) SELECT `id`, `airbyte_extracted_at` FROM `_runnel_replacement`;
COMMIT TRANSACTION;"#;
