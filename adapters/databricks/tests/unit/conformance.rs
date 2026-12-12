//! The rows the Databricks destination stages and the statements that move them into a table
//! carry the output contract. The warehouse is not reached: the destination has never run against
//! one. The rows are judged as the staged files hold them, cast back the way the publication's
//! `CAST` expressions read them, and the statements are checked for naming every column.

use runnel_core::commit::WriteMode;
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, LogicalType, PAYLOAD_COLUMN,
    conformance::{self, NormalizedRow, RunFacts},
};
use serde_json::{Map, Value, json};

use crate::planner::{
    Column, ORDINAL, columns, publish_sql, stage_ddl, stage_schema, table_columns, target_ddl,
};
use crate::staging::staged_row;

fn declared() -> Vec<Column> {
    columns(&conformance::schema(), false).expect("the conformance schema has columns")
}

/// The staged rows of the conformance records, from position `offset` of the stream.
fn staged(context: &RecordContext, offset: u64) -> Vec<Map<String, Value>> {
    conformance::records()
        .iter()
        .enumerate()
        .map(|(index, record)| {
            staged_row(
                &declared(),
                None,
                record,
                0,
                usize::try_from(offset).unwrap() + index,
                u64::try_from(index + 1).unwrap(),
                context,
            )
            .expect("the conformance records stage")
        })
        .collect()
}

/// One staged row read back as the warehouse reads it: the text of a number as the number, of a
/// timestamp as microseconds, of the two JSON columns parsed.
fn normalized(row: &Map<String, Value>) -> NormalizedRow {
    let columns = row
        .iter()
        .filter(|(name, _)| name.as_str() != ORDINAL)
        .map(|(name, value)| {
            let kind = CONTROL_COLUMNS
                .iter()
                .find(|column| column.name == name)
                .map(|column| column.logical_type)
                .or((name == PAYLOAD_COLUMN).then_some(LogicalType::Json));
            let value = match (kind, value) {
                (Some(LogicalType::Json), Value::String(text)) => {
                    serde_json::from_str(text).unwrap()
                }
                (Some(LogicalType::Timestamp), Value::String(text)) => json!(
                    chrono::DateTime::parse_from_rfc3339(text)
                        .unwrap()
                        .timestamp_micros()
                ),
                (Some(LogicalType::Integer), Value::String(text)) => {
                    json!(text.parse::<i64>().unwrap())
                }
                (None, Value::String(text)) if name == "id" => json!(text.parse::<i64>().unwrap()),
                _ => value.clone(),
            };
            (name.clone(), value)
        });
    conformance::normalized(columns)
}

fn facts(context: &RecordContext, offset: u64) -> RunFacts {
    let micros = context.extracted_at.timestamp_micros();
    RunFacts {
        connection_id: context.connection_id.clone(),
        run_id: context.run_id.clone(),
        stream_key: context.stream_key.clone(),
        records: conformance::records(),
        record_offset: offset,
        not_before_micros: micros,
        not_after_micros: micros,
    }
}

#[test]
fn conforms_to_output_contract() {
    let context = conformance::context();
    let rows: Vec<NormalizedRow> = staged(&context, 0).iter().map(normalized).collect();
    conformance::verify(&facts(&context, 0), &rows)
        .unwrap_or_else(|violation| panic!("{violation}"));
}

#[test]
fn rows_after_an_earlier_unit_continue_the_positions_of_the_run() {
    let context = RecordContext {
        record_offset: 10,
        ..conformance::context()
    };
    let rows: Vec<NormalizedRow> = staged(&context, 10).iter().map(normalized).collect();
    conformance::verify(&facts(&context, 10), &rows)
        .unwrap_or_else(|violation| panic!("{violation}"));
}

#[test]
fn a_retried_attempt_stages_the_raw_ids_of_a_run_that_was_not_retried() {
    let first = conformance::context();
    let retry = RecordContext {
        attempt_id: "conformance-attempt-2".to_owned(),
        ..first.clone()
    };
    let raw_ids = |context: &RecordContext| -> Vec<Value> {
        staged(context, 0)
            .iter()
            .map(|row| row["_runnel_raw_id"].clone())
            .collect()
    };
    assert_eq!(raw_ids(&first), raw_ids(&retry));
}

#[test]
fn the_table_the_stage_and_every_mode_name_each_contract_column() {
    let table = table_columns(&declared());
    let names: Vec<&str> = table.iter().map(|column| column.name.as_str()).collect();
    let mut expected: Vec<&str> = vec!["id", "name", PAYLOAD_COLUMN];
    expected.extend(CONTROL_COLUMNS.iter().map(|column| column.name));
    assert_eq!(names, expected);

    let ddl = target_ddl("`c`.`s`.`t`", &table, "owner", true).unwrap();
    let expected_definitions = [
        "`id` DECIMAL(38, 0)",
        "`name` STRING",
        "`_runnel_data_json` STRING",
        "`_runnel_raw_id` STRING",
        "`_runnel_extracted_at` TIMESTAMP",
        "`_runnel_loaded_at` TIMESTAMP",
        "`_runnel_generation_id` BIGINT",
        "`_runnel_metadata_json` STRING",
    ];
    let definitions = ddl
        .split_once(" (")
        .unwrap()
        .1
        .split_once(") USING DELTA")
        .unwrap()
        .0;
    assert_eq!(definitions, expected_definitions.join(", "));
    let stage = stage_ddl("`c`.`s`.`stage`", &table).unwrap();
    for column in &table {
        assert!(ddl.contains(&format!("`{}` ", column.name)), "{ddl}");
        assert!(
            stage.contains(&format!("`{}` STRING", column.name)),
            "{stage}"
        );
    }
    // The types the contract's logical types take in Delta.
    assert!(ddl.contains("`_runnel_extracted_at` TIMESTAMP"), "{ddl}");
    assert!(ddl.contains("`_runnel_loaded_at` TIMESTAMP"), "{ddl}");
    assert!(ddl.contains("`_runnel_generation_id` BIGINT"), "{ddl}");
    assert!(ddl.contains("`_runnel_raw_id` STRING"), "{ddl}");
    assert!(ddl.contains("`_runnel_data_json` STRING"), "{ddl}");
    assert!(ddl.contains("`_runnel_metadata_json` STRING"), "{ddl}");

    for (mode, keys) in [
        (WriteMode::Append, vec![]),
        (WriteMode::Overwrite, vec![]),
        (WriteMode::AppendDeduped, vec!["id".to_owned()]),
        (WriteMode::OverwriteDeduped, vec!["id".to_owned()]),
    ] {
        let sql = publish_sql("`t`", "`stage`", &table, mode, &keys, None).unwrap();
        for column in &table {
            assert!(
                sql.contains(&format!("`{}`", column.name)),
                "{mode:?}: {sql}"
            );
        }
        let names = expected
            .iter()
            .map(|name| format!("`{name}`"))
            .collect::<Vec<_>>();
        let names_csv = names.join(", ");
        let projections = expected_definitions
            .iter()
            .map(|definition| {
                let (name, kind) = definition.split_once(" ").unwrap();
                if kind == "STRING" {
                    format!("{name} AS {name}")
                } else {
                    format!("CAST({name} AS {kind}) AS {name}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        if mode.is_deduplicated() {
            assert!(
                sql.contains(&format!(
                    "USING (SELECT {names_csv} FROM (SELECT {projections}, "
                )),
                "{sql}"
            );
            let values = names
                .iter()
                .map(|name| format!("s.{name}"))
                .collect::<Vec<_>>()
                .join(", ");
            assert!(
                sql.contains(&format!(
                    "WHEN NOT MATCHED THEN INSERT ({names_csv}) VALUES ({values})"
                )),
                "{sql}"
            );
            let assignments = names
                .iter()
                .map(|name| format!("t.{name} = s.{name}"))
                .collect::<Vec<_>>()
                .join(", ");
            assert!(
                sql.contains(&format!("THEN UPDATE SET {assignments} WHEN NOT MATCHED")),
                "{sql}"
            );
        } else {
            assert!(
                sql.ends_with(&format!(
                    "`t` ({names_csv}) SELECT {projections} FROM `stage`"
                )),
                "{sql}"
            );
        }
        // A control column moves by name from the stage, cast to its type, never made up.
        assert!(
            sql.contains("CAST(`_runnel_generation_id` AS BIGINT)"),
            "{sql}"
        );
        assert!(
            sql.contains("CAST(`_runnel_loaded_at` AS TIMESTAMP)"),
            "{sql}"
        );
    }
}

#[test]
fn the_staged_files_carry_the_control_columns_but_list_the_payload_to_the_common_writer_once() {
    let schema = stage_schema(&table_columns(&declared()));
    let properties = schema["properties"].as_object().unwrap();
    for column in CONTROL_COLUMNS {
        assert_eq!(properties[column.name], json!({"type": "string"}));
    }
    // The common writer adds the payload column itself, from the record's own value of it.
    assert!(!properties.contains_key(PAYLOAD_COLUMN));
    assert!(properties.contains_key(ORDINAL));
}

#[test]
fn a_declared_column_named_like_a_contract_column_is_refused() {
    for name in [
        PAYLOAD_COLUMN,
        "_runnel_raw_id",
        "_runnel_loaded_at",
        "_runnel_stage_ordinal",
    ] {
        let schema = json!({"type": "object", "properties": {name: {"type": "string"}}});
        assert_eq!(
            columns(&schema, false).unwrap_err(),
            "RNL-DATABRICKS-COLUMN-NAME",
            "{name}"
        );
    }
}

#[test]
fn append_refuses_a_table_published_under_the_earlier_layout() {
    use runnel_core::commit::{
        CasResult, CommitControlPort, CommitError, CommitPointer, ExternalCommittedOutput,
        ExternalStreamView, ExternalTableRef, SourceSyncMode, VersionedObject,
    };
    use runnel_core::destinations::LoadedDestination;
    use std::time::Duration;

    struct UntouchedControl;
    impl CommitControlPort for UntouchedControl {
        fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
            panic!("a different layout cannot continue by schema evolution");
        }

        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<u64, CommitError> {
            panic!("the refusal does not write control state");
        }

        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<CasResult, CommitError> {
            panic!("the refusal does not write control state");
        }
    }

    let mut document = super::config::document();
    document["schema"] = conformance::schema();
    let config = crate::control::Config::parse(&document).unwrap();
    let identity = config.output_identity();
    let mut previous_identity = identity.clone();
    previous_identity.format = crate::control::digest("databricks-string");
    let stream = "records".to_owned();
    let target = ExternalTableRef {
        project: "main".to_owned(),
        dataset: "runnel".to_owned(),
        table: "records".to_owned(),
    };
    let mut pointer = CommitPointer::empty();
    pointer.external_streams.insert(
        stream.clone(),
        ExternalStreamView {
            identity: previous_identity,
            target: target.clone(),
        },
    );
    let mut output = ExternalCommittedOutput {
        stream,
        identity,
        target,
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 1,
        evolution: None,
    };
    for mode in [WriteMode::Append, WriteMode::AppendDeduped] {
        output.mode = mode;
        assert!(matches!(
            crate::receipt::additive(
                &mut UntouchedControl,
                "connection",
                &pointer,
                std::slice::from_mut(&mut output)
            ),
            Err(CommitError::AppendIdentityMismatch),
        ));
        assert!(output.evolution.is_none());
    }
}
