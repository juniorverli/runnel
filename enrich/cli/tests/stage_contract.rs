//! The output contract through `runnel-enrich run`, on a local destination: a destination still on
//! contract version 2 is refused before anything is written, and an enrich output carries the six
//! `_runnel_*` columns of the contract with its names and types and records the contract version as
//! an extractor destination does.
//!
//! The version 2 destination is made from a real run of the current build: the version records of
//! the stage's pipelines are removed and the commit pointers stay, which is what a destination of
//! the release before the version record looks like.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use std::path::{Path, PathBuf};
use std::time::Duration;

use arrow::datatypes::{DataType, TimeUnit};
use fixture::{Memo, Ops, Settings, World};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use responder::Script;
use runnel_core::commit::{self, CommitControlPort, DataVersion};
use runnel_core::output_contract::{
    COLUMN_PREFIX, CONTRACT_VERSION, CONTROL_COLUMNS, ENRICH_COLUMN_PREFIX, LogicalType, PAYLOAD,
    VERSION_METADATA_KEY,
};
use runnel_local::LocalObjectStore;

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 64 << 20;
const TABLE: &str = "memo_enrichment";

/// The output pipeline of the stage `pipeline`'s table.
fn output_pipeline(pipeline: &str) -> String {
    format!("{pipeline}--{TABLE}")
}

/// The object file of the control record `path` in a local destination.
fn control_file(destination: &Path, path: &str) -> PathBuf {
    destination
        .join("objects")
        .join(runnel_core::digest::sha256_hex(path))
}

/// What the control store of the destination says the data of `pipeline` was written under.
fn data_version(world: &World, pipeline: &str) -> DataVersion {
    let mut store =
        LocalObjectStore::open_existing(world.destination()).expect("open the destination");
    commit::read_data_version(&mut store, pipeline, TIMEOUT).expect("the version is readable")
}

/// The record of the contract version of `pipeline`, as a file of the local destination.
fn version_record(world: &World, pipeline: &str) -> PathBuf {
    control_file(
        &world.destination(),
        &commit::output_contract_version_path(pipeline, CONTRACT_VERSION),
    )
}

/// Makes the data of `pipelines` what the release before the version record left: the record is
/// removed and the commit pointer, which holds the committed view, stays.
fn make_version_2(world: &World, pipelines: &[&str]) {
    for pipeline in pipelines {
        let record = version_record(world, pipeline);
        assert!(
            record.is_file(),
            "the run recorded no contract version for {pipeline}"
        );
        std::fs::remove_file(record).expect("remove the version record");
    }
    for pipeline in pipelines {
        assert_eq!(
            data_version(world, pipeline),
            DataVersion::Version(2),
            "{pipeline}"
        );
    }
}

/// Every file of the destination with the digest of its bytes, in path order.
fn listing(root: &Path) -> Vec<(PathBuf, String)> {
    fn walk(dir: &Path, out: &mut Vec<(PathBuf, String)>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let entry = entry.expect("a directory entry");
            if entry.metadata().expect("metadata").is_dir() {
                walk(&entry.path(), out);
            } else {
                let bytes = std::fs::read(entry.path()).expect("read a file");
                out.push((entry.path(), runnel_core::digest::sha256_hex(bytes)));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, &mut out);
    out.sort();
    out
}

/// The bytes of every part of the committed view of `pipeline`'s table.
fn committed_parts(world: &World, pipeline: &str) -> Vec<Vec<u8>> {
    let mut store =
        LocalObjectStore::open_existing(world.destination()).expect("open the destination");
    let key = serde_json::to_string(&(None::<&str>, TABLE)).expect("a stream key");
    let view = commit::resolve_stream_view(&mut store, pipeline, &key, TIMEOUT)
        .expect("resolve the view")
        .expect("the output table committed");
    view.objects
        .iter()
        .map(|object| {
            store
                .read_output(object, MAX_BYTES, TIMEOUT)
                .expect("read a part")
        })
        .collect()
}

/// The columns of a Parquet part with their Arrow types, and the contract version its footer
/// records.
fn part_footer(bytes: &[u8]) -> (Vec<(String, DataType)>, Option<String>) {
    let path = std::env::temp_dir().join(format!(
        "runnel-stage-contract-{}.parquet",
        uuid::Uuid::new_v4()
    ));
    std::fs::write(&path, bytes).expect("write the part");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(&path).expect("open the part"),
    )
    .expect("a Parquet part");
    let columns = builder
        .schema()
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect();
    let version = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|values| {
            values
                .iter()
                .find(|value| value.key == VERSION_METADATA_KEY)
        })
        .and_then(|value| value.value.clone());
    std::fs::remove_file(&path).expect("remove the part");
    (columns, version)
}

#[test]
fn enrich_run_refuses_a_destination_on_contract_version_2_and_writes_nothing() {
    let world = World::new("v2-refused");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-v2", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);
    let (code, first, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{first} {stderr}");

    let output = output_pipeline("surveys-v2");
    for id in ["surveys-v2", output.as_str()] {
        assert_eq!(
            data_version(&world, id),
            DataVersion::Version(CONTRACT_VERSION),
            "{id}"
        );
    }

    // The destination as the release before the version record left it, with a window the next
    // run would enrich.
    make_version_2(&world, &["surveys-v2", output.as_str()]);
    world.publish_origin("origin-2", &[Memo::stored("r2")]);
    let calls = fake.seen().len();
    let before = listing(&world.destination());

    let (code, refused, stderr) = world.run(&pipeline, "key-2");

    assert_ne!(code, Some(0), "{refused} {stderr}");
    assert_eq!(
        refused["code"],
        commit::MIGRATION_REQUIRED,
        "{refused} {stderr}"
    );
    assert!(
        refused["hint"]
            .as_str()
            .is_some_and(|hint| hint.contains("runnel-ops migrate")),
        "the refusal names the command: {refused}"
    );
    assert_eq!(fake.seen().len(), calls, "a refused run called the model");
    assert_eq!(listing(&world.destination()), before, "a refused run wrote");
}

#[test]
fn enrich_outputs_carry_the_six_control_columns_and_record_the_contract_version() {
    let world = World::new("columns");
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-columns", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);
    let (code, result, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");

    // The stage's own pipeline and its output pipeline record the version, as an extractor
    // destination does.
    let output = output_pipeline("surveys-columns");
    for id in ["surveys-columns", output.as_str()] {
        assert_eq!(
            data_version(&world, id),
            DataVersion::Version(CONTRACT_VERSION),
            "{id}"
        );
        assert!(version_record(&world, id).is_file(), "no record for {id}");
    }

    let mut contract = CONTROL_COLUMNS.to_vec();
    contract.push(PAYLOAD);
    let mut contract_names: Vec<&str> = contract.iter().map(|column| column.name).collect();
    contract_names.sort_unstable();
    assert_eq!(contract_names.len(), 6, "the contract has six columns");

    let parts = committed_parts(&world, &output);
    assert!(!parts.is_empty(), "the output has no part");
    for part in parts {
        let (columns, version) = part_footer(&part);
        assert_eq!(
            version.as_deref(),
            Some(CONTRACT_VERSION.to_string().as_str()),
            "the part's footer records the contract version"
        );
        let type_of = |name: &str| {
            columns
                .iter()
                .find(|(column, _)| column == name)
                .map(|(_, data_type)| data_type)
                .unwrap_or_else(|| panic!("the part has no column {name}: {columns:?}"))
        };
        for column in &contract {
            let found = type_of(column.name);
            let as_contract = match column.logical_type {
                LogicalType::Text | LogicalType::Json => matches!(found, DataType::Utf8),
                LogicalType::Timestamp => {
                    matches!(found, DataType::Timestamp(TimeUnit::Microsecond, _))
                }
                LogicalType::Integer => matches!(found, DataType::Int64),
            };
            assert!(
                as_contract,
                "{} is {found:?}, the contract says {}",
                column.name,
                column.logical_type.as_str()
            );
        }
        for name in ["survey_id", "memo_id", "transcript"] {
            type_of(name);
        }
        // The writer adds these six under the prefix. The only other names under it are the row
        // columns of Runnel Enrich, which the table's own schema declares.
        let (enrich, mut writer): (Vec<&str>, Vec<&str>) = columns
            .iter()
            .map(|(name, _)| name.as_str())
            .filter(|name| name.starts_with(COLUMN_PREFIX))
            .partition(|name| name.starts_with(ENRICH_COLUMN_PREFIX));
        writer.sort_unstable();
        assert_eq!(writer, contract_names);
        assert!(!enrich.is_empty(), "the table declares row columns");
        for name in enrich {
            assert!(
                runnel_enrich::row_columns().contains(&name),
                "{name} is not a row column of Runnel Enrich"
            );
        }
    }
}
