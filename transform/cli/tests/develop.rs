//! The `runnel-transform develop` command: the golden table, the Parquet output and the input errors.
//! Set `RUNNEL_TRANSFORM_UPDATE_GOLDEN=1` to rewrite `tests/golden/survey_readings.txt` after a reviewed change.

// The synthetic raw fixture of the `runnel-transform` library tests.
#[path = "../../engine/tests/common/mod.rs"]
mod common;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;

use arrow::array::RecordBatch;
use common::*;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};

/// A directory of its own for every call, so tests running in parallel never share a file.
fn scratch_dir() -> PathBuf {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("runnel-transform-cli")
        .join(format!(
            "{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
    std::fs::create_dir_all(&dir).expect("scratch directory");
    dir
}

fn write_parquet(path: &Path, batch: &RecordBatch) {
    write_parquet_with(path, batch, Compression::UNCOMPRESSED);
}

fn write_parquet_with(path: &Path, batch: &RecordBatch, compression: Compression) {
    let props = WriterProperties::builder()
        .set_compression(compression)
        .build();
    let file = File::create(path).expect("create parquet");
    let mut writer =
        ArrowWriter::try_new(file, batch.schema(), Some(props)).expect("parquet writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close parquet");
}

fn fixture_parquet() -> PathBuf {
    let path = scratch_dir().join("raw.parquet");
    write_parquet(&path, &fixture_batch());
    path
}

#[test]
fn develop_reads_a_brotli_compressed_parquet_input_to_the_same_golden_table() {
    let path = scratch_dir().join("raw-brotli.parquet");
    write_parquet_with(
        &path,
        &fixture_batch(),
        Compression::BROTLI(Default::default()),
    );
    let reader = SerializedFileReader::new(File::open(&path).expect("open parquet"))
        .expect("parquet reader");
    let codec = reader.metadata().row_group(0).column(0).compression();
    assert!(
        matches!(codec, Compression::BROTLI(_)),
        "fixture codec: {codec:?}"
    );

    let output = transform()
        .arg("develop")
        .arg("--input")
        .arg(&path)
        .arg("--sql")
        .arg(sql_path("survey_readings.sql"))
        .output()
        .expect("runnel-transform runs");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf-8 output");
    let golden = std::fs::read_to_string(golden_path())
        .expect("golden file exists; run with RUNNEL_TRANSFORM_UPDATE_GOLDEN=1 once");
    assert_eq!(stdout, golden);
}

fn sql_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../engine/sql")
        .join(name)
}

fn golden_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("golden")
        .join("survey_readings.txt")
}

fn transform() -> Command {
    Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
}

#[test]
fn develop_prints_the_survey_readings_table_that_matches_the_golden_file() {
    let output = transform()
        .arg("develop")
        .arg("--input")
        .arg(fixture_parquet())
        .arg("--sql")
        .arg(sql_path("survey_readings.sql"))
        .output()
        .expect("runnel-transform runs");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf-8 output");
    if std::env::var_os("RUNNEL_TRANSFORM_UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(golden_path().parent().expect("golden dir")).expect("golden dir");
        std::fs::write(golden_path(), &stdout).expect("write golden");
    }
    let golden = std::fs::read_to_string(golden_path())
        .expect("golden file exists; run with RUNNEL_TRANSFORM_UPDATE_GOLDEN=1 once");
    assert_eq!(stdout, golden);
}

#[test]
fn develop_with_output_writes_parquet_with_the_declared_schema() {
    let out = scratch_dir().join("survey_readings-out.parquet");
    let _ = std::fs::remove_file(&out);

    let status = transform()
        .arg("develop")
        .arg("--input")
        .arg(fixture_parquet())
        .arg("--sql")
        .arg(sql_path("survey_readings.sql"))
        .arg("--output")
        .arg(&out)
        .status()
        .expect("runnel-transform runs");

    assert!(status.success());
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&out).expect("output exists"))
        .expect("parquet reader")
        .build()
        .expect("parquet batches");
    let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().expect("read batches");
    let names: Vec<String> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(
        names,
        vec![
            "survey_uid",
            "survey_end_at",
            "observer_role",
            "reading_uid",
            "has_memo",
            "extracted_at",
            "source_raw_id",
        ]
    );
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 4);
}

#[test]
fn develop_fails_with_a_message_when_the_input_file_is_missing() {
    let output = transform()
        .arg("develop")
        .arg("--input")
        .arg(scratch_dir().join("does-not-exist.parquet"))
        .arg("--sql")
        .arg(sql_path("survey_readings.sql"))
        .output()
        .expect("runnel-transform runs");

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("input"), "stderr: {stderr}");
}

#[test]
fn develop_reports_a_sql_error_and_exits_with_failure() {
    let sql = scratch_dir().join("broken.sql");
    std::fs::write(&sql, "SELECT FROM WHERE").expect("write sql");

    let output = transform()
        .arg("develop")
        .arg("--input")
        .arg(fixture_parquet())
        .arg("--sql")
        .arg(&sql)
        .output()
        .expect("runnel-transform runs");

    assert!(!output.status.success());
    assert!(!output.stderr.is_empty());
}
