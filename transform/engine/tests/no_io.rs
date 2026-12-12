//! The library reads no file, opens no URL and writes nothing. Every hostile statement is rejected
//! before it runs, and a control query still works.

mod common;

use std::path::PathBuf;

use common::*;
use runnel_transform::TransformError;

fn scratch_file(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("transform-no-io");
    std::fs::create_dir_all(&dir).expect("scratch directory");
    let path = dir.join(name);
    let _ = std::fs::remove_file(&path);
    path
}

fn must_fail(sql: &str) -> TransformError {
    run_one("out", sql, &inputs_of(fixture_batch())).expect_err(&format!("must be rejected: {sql}"))
}

fn must_be_sql_error(sql: &str) {
    match must_fail(sql) {
        TransformError::Sql { .. } => {}
        other => panic!("expected Sql for `{sql}`, got {other:?}"),
    }
}

#[test]
fn a_control_query_without_relations_still_runs() {
    let out = run_one("one", "SELECT 1 AS one", &inputs_of(fixture_batch())).expect("control runs");

    assert_eq!(rows(&out), vec![row(&["1"])]);
}

#[test]
fn copy_to_a_local_file_is_rejected_and_writes_no_file() {
    let target = scratch_file("copy-out.csv");
    let sql = format!("COPY raw TO '{}'", target.display());

    must_be_sql_error(&sql);

    assert!(
        !target.exists(),
        "COPY must not create {}",
        target.display()
    );
}

#[test]
fn create_external_table_is_rejected() {
    must_be_sql_error("CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '/etc/passwd'");
}

#[test]
fn create_table_and_insert_are_rejected() {
    must_be_sql_error("CREATE TABLE t AS SELECT 1 AS one");
    must_be_sql_error("INSERT INTO raw (raw_id) VALUES ('x')");
}

#[test]
fn set_is_rejected() {
    must_be_sql_error("SET datafusion.execution.batch_size = 1");
}

#[test]
fn more_than_one_statement_is_rejected() {
    must_be_sql_error("SELECT 1 AS one; SELECT 2 AS two");
}

#[test]
fn a_file_path_in_from_is_rejected_as_a_missing_relation() {
    match must_fail("SELECT * FROM '/etc/passwd'") {
        TransformError::MissingRelation { relation, .. } => {
            assert!(relation.contains("/etc/passwd"), "relation: {relation}")
        }
        other => panic!("expected MissingRelation, got {other:?}"),
    }
}

#[test]
fn a_url_in_from_is_rejected_as_a_missing_relation() {
    match must_fail("SELECT * FROM 'https://example.com/data.csv'") {
        TransformError::MissingRelation { relation, .. } => {
            assert!(relation.contains("example.com"), "relation: {relation}")
        }
        other => panic!("expected MissingRelation, got {other:?}"),
    }
}

#[test]
fn a_table_function_that_reads_a_file_is_rejected() {
    must_fail("SELECT * FROM read_csv('/etc/passwd')");
    must_fail("SELECT * FROM read_parquet('/etc/passwd')");
    must_fail("SELECT * FROM read_json('https://example.com/data.json')");
}
