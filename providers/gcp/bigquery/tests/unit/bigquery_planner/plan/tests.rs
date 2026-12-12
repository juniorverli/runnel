use super::*;
use crate::bigquery_planner::tests::*;
use crate::bigquery_planner::*;
use serde_json::{Value, json};

const OWNER: &str = "0123456789abcdef0123456789abcdef";

#[test]
fn dedup_plans_rank_by_the_typed_cursor_then_origin_then_position() {
    let config = |write_mode: &str, updated_at: Value| {
        let mut value = destination_config(write_mode);
        value["schema"]["properties"]["updated_at"] = updated_at;
        value["schema"]["properties"]["label"] = json!({"type":"string"});
        DestinationConfig::parse(&value).unwrap()
    };
    let typed = json!({"type":["null","string"],"format":"date-time"});
    let plan = |write_mode: &str, source_mode: &str, cursor: Option<&str>| {
        config(write_mode, typed.clone()).plan_stream(
            "conn",
            source_mode,
            "items",
            "stage",
            &["id".into()],
            cursor,
        )
    };
    let incremental = plan("append_deduped", "incremental", Some("updated_at"))
        .unwrap()
        .sql;
    assert!(incremental.contains(
        "PARTITION BY `id` ORDER BY `updated_at` DESC NULLS LAST, `_runnel_source_priority` DESC, `_runnel_stage_ordinal` DESC, TO_JSON_STRING("
    ));
    let full_refresh = plan("overwrite_deduped", "full_refresh", Some("updated_at"))
        .unwrap()
        .sql;
    assert!(full_refresh.contains(
        "PARTITION BY `id` ORDER BY `updated_at` DESC NULLS LAST, `_runnel_stage_ordinal` DESC, TO_JSON_STRING("
    ));
    // Without a cursor the rule starts at origin, then position, as before.
    let keyless = plan("append_deduped", "incremental", None).unwrap().sql;
    assert!(keyless.contains(
        "PARTITION BY `id` ORDER BY `_runnel_source_priority` DESC, `_runnel_stage_ordinal` DESC, TO_JSON_STRING("
    ));
    assert!(!keyless.contains("NULLS LAST"));
    // Non-dedup modes never rank, so the cursor leaves their SQL unchanged.
    for (write_mode, source_mode) in [("append", "incremental"), ("overwrite", "full_refresh")] {
        assert_eq!(
            plan(write_mode, source_mode, Some("updated_at")).unwrap(),
            plan(write_mode, source_mode, None).unwrap()
        );
    }
    for kind in [
        json!({"type":"integer"}),
        json!({"type":"string","format":"date"}),
    ] {
        assert!(
            config("append_deduped", kind)
                .plan_stream(
                    "conn",
                    "incremental",
                    "items",
                    "stage",
                    &["id".into()],
                    Some("updated_at")
                )
                .is_ok()
        );
    }
    // Untyped, JSON, missing, or unsafe cursor columns are refused.
    for cursor in ["label", "payload", "missing", "updated_at`; DROP"] {
        assert!(
            plan("append_deduped", "incremental", Some(cursor)).is_err(),
            "{cursor}"
        );
    }
    assert!(deduped_select("src", &["id".into()], &["id".into()], Some("other"), true).is_err());
}

#[test]
fn every_publication_script_asserts_target_ownership_before_dml() {
    let config = DestinationConfig::parse(&destination_config("append_deduped")).unwrap();
    let label = connection_label_value("conn").unwrap();
    let first = config
        .plan_stream(
            "conn",
            "incremental",
            "[null,\"items\"]",
            "stage_1",
            &["id".into()],
            None,
        )
        .unwrap();
    let second = config
        .plan_stream(
            "conn",
            "incremental",
            "[null,\"other\"]",
            "stage_2",
            &["id".into()],
            None,
        )
        .unwrap();
    let expected = |target: &TableRef| {
        format!(
            "ASSERT (SELECT COUNT(*) FROM `runnel-test-1`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = '{}' AND option_name = 'labels' AND option_value LIKE '%STRUCT(\"runnel-connection\", \"{label}\")%') = 1 AS 'RNL-BIGQUERY-TABLE-NOT-OWNED';",
            target.table
        )
    };
    let assertion = expected(&first.target);
    let body = first
        .sql
        .strip_prefix("BEGIN TRANSACTION;\n")
        .unwrap()
        .to_owned();
    assert!(body.starts_with(&assertion), "{body}");
    assert!(
        first.sql.find("ASSERT").unwrap() < first.sql.find("CREATE TEMP TABLE").unwrap()
            && first.sql.find("ASSERT").unwrap() < first.sql.find("DELETE FROM").unwrap()
    );
    let combined = combine_transaction_plans(&[first.clone(), second.clone()]).unwrap();
    assert_eq!(combined.matches("ASSERT (SELECT COUNT(*)").count(), 2);
    let second_assertion = expected(&second.target);
    assert!(combined.contains(&assertion));
    assert!(combined.contains(&second_assertion));
    assert!(
        combined.find(&second_assertion).unwrap()
            < combined.find("`_runnel_replacement_1`").unwrap()
    );

    let table = TableRef {
        project: "project".into(),
        dataset: "dataset".into(),
        table: "table".into(),
    };
    for bad_label in ["", "ABCDEF", "abc'); DROP TABLE x; --", &"a".repeat(64)] {
        assert!(
            plan_write(
                WriteMode::FullRefreshAppend,
                &table,
                &table,
                &["id".into()],
                &[],
                None,
                "id",
                bad_label
            )
            .is_err(),
            "{bad_label}"
        );
    }
}

#[test]
fn plans_all_five_modes_and_compacts_old_keys_for_incremental_dedup() {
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
    let modes = [
        WriteMode::FullRefreshOverwrite,
        WriteMode::FullRefreshAppend,
        WriteMode::FullRefreshOverwriteDeduped,
        WriteMode::IncrementalAppend,
        WriteMode::IncrementalAppendDeduped,
    ];
    let plans = modes
        .iter()
        .map(|mode| {
            plan_write(
                *mode,
                &target,
                &staging,
                &columns,
                &["id".into()],
                None,
                "airbyte_extracted_at",
                OWNER,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    assert!(plans.iter().all(|plan| {
        plan.sql.starts_with("BEGIN TRANSACTION;") && plan.sql.ends_with("COMMIT TRANSACTION;")
    }));
    assert!(
        plans[0]
            .sql
            .contains("DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TRUE")
    );
    assert!(
        plans[0]
            .sql
            .contains("INSERT INTO `my-project`.`analytics`.`pokemon`")
    );
    assert!(
        plans[1]
            .sql
            .contains("INSERT INTO `my-project`.`analytics`.`pokemon`")
    );
    assert!(!plans[1].sql.contains("DELETE FROM"));
    assert!(plans[1].sql.contains(
        "PARTITION BY `_runnel_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC"
    ));
    assert!(
        plans[2]
            .sql
            .contains("ROW_NUMBER() OVER (PARTITION BY `id`")
    );
    assert!(
        plans[3]
            .sql
            .contains("INSERT INTO `my-project`.`analytics`.`pokemon`")
    );
    assert!(
        plans[2]
            .sql
            .contains("CREATE TEMP TABLE `_runnel_replacement`")
    );
    assert!(
        plans[2]
            .sql
            .contains("DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TRUE")
    );
    assert!(
        plans[4]
            .sql
            .contains("CREATE TEMP TABLE `_runnel_replacement`")
    );
    // Incremental dedup rewrites only the keys the attempt staged.
    assert!(
        !plans[4]
            .sql
            .contains("DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TRUE")
    );
    assert!(plans[4].sql.contains(
        "CREATE TEMP TABLE `_runnel_delta_keys` AS SELECT DISTINCT TO_JSON_STRING(STRUCT(`id`)) AS `_runnel_key`"
    ));
    assert!(plans[4].sql.contains(
        "DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TO_JSON_STRING(STRUCT(`id`)) IN (SELECT `_runnel_key` FROM `_runnel_delta_keys`)"
    ));
    assert!(plans[4].sql.contains(
        "FROM `my-project`.`analytics`.`pokemon` WHERE TO_JSON_STRING(STRUCT(`id`)) IN (SELECT `_runnel_key` FROM `_runnel_delta_keys`) UNION ALL"
    ));
    assert!(!plans[4].sql.contains("CREATE OR REPLACE TABLE"));
    assert!(plans[4].sql.contains("UNION ALL"));
    assert!(
        plans[4]
            .sql
            .contains("_runnel_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123`")
    );
    assert!(plans[4].sql.contains("`_runnel_source_priority` DESC"));
    assert!(
        plans[4]
            .sql
            .contains("TO_JSON_STRING(STRUCT(`id`, `airbyte_extracted_at`)) DESC")
    );
}

#[test]
fn query_job_ids_are_stable_scoped_and_safe_for_bigquery() {
    let first = query_job_id("run/one", "attempt:1", "publish").unwrap();
    assert_eq!(
        first,
        query_job_id("run/one", "attempt:1", "publish").unwrap()
    );
    assert_ne!(
        first,
        query_job_id("run/one", "attempt:2", "publish").unwrap()
    );
    assert_ne!(
        first,
        query_job_id("run/one", "attempt:1", "cleanup").unwrap()
    );
    assert!(first.starts_with("runnel_"));
    assert!(
        first
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    );
    assert!(query_job_id("", "attempt", "publish").is_err());
}

#[test]
fn multi_stream_transaction_combines_targets_and_names_temp_tables_uniquely() {
    let target = TableRef {
        project: "project".into(),
        dataset: "dataset".into(),
        table: "first".into(),
    };
    let first = plan_write(
        WriteMode::FullRefreshOverwriteDeduped,
        &target,
        &TableRef {
            table: "stage_first".into(),
            ..target.clone()
        },
        &["id".into(), "airbyte_extracted_at".into()],
        &["id".into()],
        None,
        "airbyte_extracted_at",
        OWNER,
    )
    .unwrap();
    let second_target = TableRef {
        table: "second".into(),
        ..target.clone()
    };
    let second = plan_write(
        WriteMode::IncrementalAppendDeduped,
        &second_target,
        &TableRef {
            table: "stage_second".into(),
            ..second_target.clone()
        },
        &["id".into(), "airbyte_extracted_at".into()],
        &["id".into()],
        None,
        "airbyte_extracted_at",
        OWNER,
    )
    .unwrap();
    let sql = combine_transaction_plans(&[first.clone(), second]).unwrap();
    assert_eq!(sql.matches("BEGIN TRANSACTION;").count(), 1);
    assert_eq!(sql.matches("COMMIT TRANSACTION;").count(), 1);
    assert!(sql.contains("`_runnel_replacement_0`"));
    assert!(sql.contains("`_runnel_replacement_1`"));
    assert!(sql.contains("`project`.`dataset`.`first`"));
    assert!(sql.contains("`project`.`dataset`.`second`"));
    assert!(combine_transaction_plans(&[first.clone(), first]).is_err());
    assert!(combine_transaction_plans(&[]).is_err());
}

#[test]
fn write_plans_reject_missing_keys_duplicate_columns_and_sql_fragments() {
    let table = TableRef {
        project: "project".into(),
        dataset: "dataset".into(),
        table: "table".into(),
    };
    assert!(
        plan_write(
            WriteMode::IncrementalAppendDeduped,
            &table,
            &table,
            &["id".into()],
            &[],
            None,
            "id",
            OWNER
        )
        .is_err()
    );
    assert!(
        plan_write(
            WriteMode::IncrementalAppend,
            &table,
            &table,
            &["id".into(), "id".into()],
            &[],
            None,
            "id",
            OWNER
        )
        .is_err()
    );
    assert!(
        plan_write(
            WriteMode::FullRefreshOverwrite,
            &TableRef {
                table: "x` DROP TABLE t".into(),
                ..table.clone()
            },
            &table,
            &["id".into()],
            &[],
            None,
            "id",
            OWNER
        )
        .is_err()
    );
}
