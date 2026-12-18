//! The rename of the columns an output contract version renames, against a loopback server that
//! answers each statement from a script: the order of the statements, the refusal of a table
//! without column mapping and of a table with both names, and a dry run that sends no `ALTER`.

use std::time::{Duration, Instant};

use runnel_core::commit::ExternalTableRef;
use runnel_core::output_contract::{PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
use serde_json::json;

use crate::auth::Auth;
use crate::contract_migration::{
    COLUMN_MAPPING_REQUIRED, COLUMNS_CONFLICT, rename_contract_columns,
};
use crate::sql_api::SqlApi;

use super::loopback::{Never, serve};

fn rows(rows: &[&[&str]]) -> String {
    json!({
        "statement_id": "stmt",
        "status": {"state": "SUCCEEDED"},
        "manifest": {"total_chunk_count": 1, "truncated": false,
            "schema": {"columns": [{"name": "c0", "position": 0}, {"name": "c1", "position": 1}]}},
        "result": {"data_array": rows},
    })
    .to_string()
}

fn client(base: &url::Url) -> SqlApi {
    SqlApi::new(
        base.clone(),
        "warehouse-1".into(),
        Auth::Pat("pat".into()),
        false,
    )
    .expect("the loopback client builds")
}

fn tables() -> Vec<(String, ExternalTableRef)> {
    vec![(
        "items".to_owned(),
        ExternalTableRef {
            project: "main".to_owned(),
            dataset: "raw".to_owned(),
            table: "items".to_owned(),
        },
    )]
}

const RENAMES: &[(&str, &str)] = &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)];

fn end() -> Instant {
    Instant::now() + Duration::from_secs(20)
}

#[test]
fn a_table_with_column_mapping_is_renamed_after_its_columns_and_properties_are_read() {
    let (base, server) = serve(vec![
        (200, rows(&[&["id"], &[RETIRED_PAYLOAD_COLUMN]])),
        (200, rows(&[&["delta.columnMapping.mode", "name"]])),
        (200, rows(&[])),
    ]);
    let renamed =
        rename_contract_columns(&mut client(&base), &tables(), RENAMES, false, end(), &Never)
            .unwrap();
    assert_eq!(
        renamed[0].renamed,
        vec![(RETIRED_PAYLOAD_COLUMN.to_owned(), PAYLOAD_COLUMN.to_owned())]
    );
    let seen = server.join().unwrap();
    assert_eq!(seen.len(), 3);
    assert!(seen[0].body.contains("information_schema.columns"));
    assert!(seen[1].body.contains("SHOW TBLPROPERTIES"));
    assert!(
        seen[2]
            .body
            .contains("ALTER TABLE `main`.`raw`.`items` RENAME COLUMN")
    );
}

#[test]
fn a_table_without_column_mapping_is_refused_and_nothing_is_altered() {
    let (base, server) = serve(vec![
        (200, rows(&[&[RETIRED_PAYLOAD_COLUMN]])),
        (200, rows(&[])),
    ]);
    let refused =
        rename_contract_columns(&mut client(&base), &tables(), RENAMES, false, end(), &Never);
    assert_eq!(refused.unwrap_err(), COLUMN_MAPPING_REQUIRED);
    let seen = server.join().unwrap();
    assert!(
        seen.iter()
            .all(|request| !request.body.contains("ALTER TABLE"))
    );
}

#[test]
fn a_table_with_both_names_is_refused() {
    let (base, server) = serve(vec![(
        200,
        rows(&[&[RETIRED_PAYLOAD_COLUMN], &[PAYLOAD_COLUMN]]),
    )]);
    let refused =
        rename_contract_columns(&mut client(&base), &tables(), RENAMES, false, end(), &Never);
    assert_eq!(refused.unwrap_err(), COLUMNS_CONFLICT);
    assert_eq!(server.join().unwrap().len(), 1);
}

#[test]
fn a_table_that_has_the_new_name_needs_no_statement_but_the_read() {
    let (base, server) = serve(vec![(200, rows(&[&["id"], &[PAYLOAD_COLUMN]]))]);
    let renamed =
        rename_contract_columns(&mut client(&base), &tables(), RENAMES, false, end(), &Never)
            .unwrap();
    assert!(renamed[0].renamed.is_empty());
    assert_eq!(server.join().unwrap().len(), 1);
}

#[test]
fn a_dry_run_reads_and_alters_nothing() {
    let (base, server) = serve(vec![
        (200, rows(&[&[RETIRED_PAYLOAD_COLUMN]])),
        (200, rows(&[&["delta.columnMapping.mode", "id"]])),
    ]);
    let planned =
        rename_contract_columns(&mut client(&base), &tables(), RENAMES, true, end(), &Never)
            .unwrap();
    assert_eq!(planned[0].renamed.len(), 1);
    let seen = server.join().unwrap();
    assert_eq!(seen.len(), 2);
    assert!(
        seen.iter()
            .all(|request| !request.body.contains("ALTER TABLE"))
    );
}
