use super::*;
use crate::commit::store_contract::MemoryObjectStore;
use crate::commit::{
    ExternalStreamView, ExternalTableRef, POINTER_SCHEMA_VERSION, StreamView, pointer_path,
    record_output_schema,
};
use crate::digest::sha256_hex;
use crate::execution::{ExecutionError, ObjectPort};
use crate::mapping::schema_document_identity;
use serde_json::json;

const T: Duration = Duration::from_secs(5);
const PIPELINE: &str = "p";

fn step() -> &'static Step {
    step_from(2).expect("a step starts at version 2")
}

fn old_policy() -> String {
    format!("{}x-in-{RETIRED_PAYLOAD_COLUMN};y", step().policy.0)
}

fn old_document() -> Value {
    json!({"mapping_policy": old_policy(), "columns": ["id"]})
}

fn snapshot(store: &mut MemoryObjectStore) -> Vec<(String, u64)> {
    let mut all = store
        .list_objects("", 10_000, T)
        .unwrap()
        .into_iter()
        .map(|object| (object.path, object.generation))
        .collect::<Vec<_>>();
    all.sort();
    all
}

fn part_path(name: &str) -> String {
    format!("pipelines/{PIPELINE}/out/items/dt=2026-01-01/{name}")
}

/// A destination written under contract version 2: one stream `items` of parts that each hold one
/// record, and the recorded schema document of its identity.
fn v2_destination(parts: &[(&str, &[u8])]) -> MemoryObjectStore {
    let mut store = MemoryObjectStore::default();
    let document = old_document();
    let identity = OutputIdentity {
        schema: schema_document_identity(&document).unwrap(),
        format: "parquet".into(),
    };
    record_output_schema(&mut store, PIPELINE, &identity, &document, T).unwrap();
    let mut objects = Vec::new();
    for (name, bytes) in parts {
        let path = part_path(name);
        let generation = store.put(&path, bytes.to_vec(), T).unwrap();
        objects.push(ObjectRef {
            path,
            generation,
            sha256: sha256_hex(bytes),
            bytes: bytes.len() as u64,
            records: 1,
        });
    }
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    };
    pointer.streams.insert(
        "items".into(),
        StreamView {
            identity,
            objects,
            segments: Vec::new(),
            identity_reset: false,
            previous_identities: Vec::new(),
        },
    );
    write_pointer(&mut store, &pointer, None);
    store
}

fn write_pointer(store: &mut MemoryObjectStore, pointer: &CommitPointer, expected: Option<u64>) {
    let bytes = serde_json::to_vec(pointer).unwrap();
    assert!(matches!(
        store
            .compare_and_swap(&pointer_path(PIPELINE), expected, bytes, T)
            .unwrap(),
        CasResult::Written { .. }
    ));
}

fn read_pointer(store: &mut MemoryObjectStore) -> CommitPointer {
    let object = store.read(&pointer_path(PIPELINE), T).unwrap().unwrap();
    serde_json::from_slice(&object.bytes).unwrap()
}

/// The rewrite the tests use: `v3:` in front of the bytes, one record per part.
fn prefix_rewrite(_: &str, bytes: &[u8], _: &Step) -> Result<(Vec<u8>, u64), CommitError> {
    let mut out = b"v3:".to_vec();
    out.extend_from_slice(bytes);
    Ok((out, 1))
}

fn migrate(store: &mut MemoryObjectStore, dry_run: bool) -> Result<ObjectMigration, CommitError> {
    let mut objects = store.clone();
    migrate_object_streams(
        store,
        &mut objects,
        PIPELINE,
        step(),
        &mut prefix_rewrite,
        dry_run,
        T,
    )
}

#[test]
fn a_migrated_part_keeps_its_directory_and_takes_the_version_in_its_name() {
    assert_eq!(
        migrated_part_path("pipelines/p/out/items/dt=2026-01-01/part-1.parquet", 3),
        "pipelines/p/out/items/dt=2026-01-01/contract-3-part-1.parquet"
    );
    assert_eq!(
        migrated_part_path("part-1.avro", 3),
        "contract-3-part-1.avro"
    );
}

#[test]
fn a_part_migrated_before_loses_the_earlier_prefix_instead_of_stacking_it() {
    assert_eq!(
        migrated_part_path("a/contract-3-part-1.csv", 4),
        "a/contract-4-part-1.csv"
    );
    // A name that only looks like the prefix is part of the name.
    assert_eq!(
        migrated_part_path("a/contract-x-part-1.csv", 3),
        "a/contract-3-contract-x-part-1.csv"
    );
    assert_eq!(
        migrated_part_path("a/contract--1.csv", 3),
        "a/contract-3-contract--1.csv"
    );
}

#[test]
fn the_step_table_ends_at_the_current_version_and_renames_the_payload_column() {
    assert_eq!(STEPS.last().map(|step| step.to), Some(CONTRACT_VERSION));
    assert!(STEPS.windows(2).all(|pair| pair[0].to == pair[1].from));
    assert_eq!(
        step().renames,
        [(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)].as_slice()
    );
    assert!(step_from(CONTRACT_VERSION).is_none());
}

#[test]
fn an_identity_document_moves_its_policy_and_the_column_the_policy_names() {
    let migrated = migrate_identity_document(&old_document(), step()).unwrap();
    assert_eq!(
        migrated["mapping_policy"],
        format!("{}x-in-{PAYLOAD_COLUMN};y", step().policy.1)
    );
    assert_eq!(migrated["columns"], json!(["id"]));
}

#[test]
fn a_policy_inside_a_wrapped_document_moves_too_and_a_current_document_does_not() {
    let wrapped = json!({
        "mapping_policy": old_policy(),
        "stream_write_mode": "append",
        "base_output": old_document(),
    });
    let migrated = migrate_identity_document(&wrapped, step()).unwrap();
    assert!(
        migrated["base_output"]["mapping_policy"]
            .as_str()
            .unwrap()
            .starts_with(step().policy.1)
    );
    assert!(migrate_identity_document(&migrated, step()).is_none());
    assert!(migrate_identity_document(&json!({"columns": []}), step()).is_none());
}

#[test]
fn a_store_with_nothing_written_is_new() {
    let mut store = MemoryObjectStore::default();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::New
    );
    write_pointer(
        &mut store,
        &CommitPointer {
            schema_version: POINTER_SCHEMA_VERSION,
            ..CommitPointer::default()
        },
        None,
    );
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::New
    );
}

#[test]
fn a_pointer_with_a_view_and_no_record_is_version_two() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Version(2)
    );
}

#[test]
fn the_highest_recorded_version_is_the_version_of_the_data() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    record_version(&mut store, PIPELINE, 3, T).unwrap();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Version(3)
    );
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Version(CONTRACT_VERSION + 1)
    );
}

#[test]
fn recording_a_version_twice_changes_nothing() {
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, 3, T).unwrap();
    let before = snapshot(&mut store);
    record_version(&mut store, PIPELINE, 3, T).unwrap();
    assert_eq!(snapshot(&mut store), before);
    assert!(matches!(
        record_version(&mut store, "../x", 3, T),
        Err(CommitError::InvalidPipelineId)
    ));
}

#[test]
fn a_run_against_version_two_is_refused_before_anything_is_written() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    let before = snapshot(&mut store);
    let refused = require_current_contract(&mut store, PIPELINE, T);
    assert!(matches!(
        refused,
        Err(RunFailure::Execution(MIGRATION_REQUIRED))
    ));
    // No version record, no part, no pointer change: version 3 rows cannot reach the v2 data.
    assert_eq!(snapshot(&mut store), before);
}

#[test]
fn a_destination_with_no_data_is_new_and_is_recorded_as_current() {
    let mut store = MemoryObjectStore::default();
    require_current_contract(&mut store, PIPELINE, T).unwrap();
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::Version(CONTRACT_VERSION)
    );
    require_current_contract(&mut store, PIPELINE, T).unwrap();
}

#[test]
fn the_read_only_check_refuses_version_two_and_writes_nothing() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    let before = snapshot(&mut store);
    assert!(matches!(
        check_current_contract(&mut store, PIPELINE, T),
        Err(RunFailure::Execution(MIGRATION_REQUIRED))
    ));
    assert_eq!(snapshot(&mut store), before);
}

#[test]
fn the_read_only_check_leaves_a_new_destination_new_and_accepts_the_current_one() {
    let mut store = MemoryObjectStore::default();
    check_current_contract(&mut store, PIPELINE, T).unwrap();
    // Unlike `require_current_contract`, it records no version for a destination that holds nothing.
    assert!(snapshot(&mut store).is_empty());
    assert_eq!(
        read_data_version(&mut store, PIPELINE, T).unwrap(),
        DataVersion::New
    );
    record_version(&mut store, PIPELINE, CONTRACT_VERSION, T).unwrap();
    check_current_contract(&mut store, PIPELINE, T).unwrap();
}

#[test]
fn the_read_only_check_refuses_data_of_a_newer_version() {
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    assert!(matches!(
        check_current_contract(&mut store, PIPELINE, T),
        Err(RunFailure::Execution(VERSION_NEWER))
    ));
}

#[test]
fn data_of_a_newer_version_is_not_taken_for_current() {
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    assert!(matches!(
        require_current_contract(&mut store, PIPELINE, T),
        Err(RunFailure::Execution(VERSION_NEWER))
    ));
}

#[test]
fn data_of_a_newer_version_is_refused_with_its_own_code_and_an_upgrade_hint() {
    // The two checks, a run's and a companion's, report the same code, and it is not the generic
    // `control_state_invalid` of a damaged pointer.
    let mut store = MemoryObjectStore::default();
    record_version(&mut store, PIPELINE, CONTRACT_VERSION + 1, T).unwrap();
    for refused in [
        require_current_contract(&mut store, PIPELINE, T),
        check_current_contract(&mut store, PIPELINE, T),
    ] {
        let Err(RunFailure::Execution(code)) = refused else {
            panic!("data of a newer version is refused: {refused:?}")
        };
        assert_eq!(code, VERSION_NEWER);
        assert_ne!(code, "control_state_invalid");
    }
    // The refusal writes nothing: no record of the current version appears beside the newer one.
    assert!(
        store
            .read(&output_contract_version_path(PIPELINE, CONTRACT_VERSION), T)
            .unwrap()
            .is_none()
    );
    // The code is registered, and its hint tells the operator to upgrade.
    let hint = crate::diagnostic_registry::hint(VERSION_NEWER).expect("the code has a hint");
    assert!(
        hint.contains("newer version") && hint.contains("upgrade"),
        "{hint}"
    );
    assert!(hint.chars().count() <= 160, "{hint}");
}

#[test]
fn a_migration_rewrites_every_part_under_a_new_name_and_moves_the_identity() {
    let mut store = v2_destination(&[("part-1.parquet", b"one"), ("part-2.parquet", b"two")]);
    let before = read_pointer(&mut store);
    let report = migrate(&mut store, false).unwrap();
    assert_eq!(report.streams.len(), 1);
    let stream = &report.streams[0];
    assert_eq!(
        (stream.parts, stream.records, stream.parts_rewritten),
        (2, 2, 2)
    );
    assert_eq!((stream.parts_deleted, stream.parts_kept), (2, 0));
    assert!(!stream.already_current);
    assert!(report.pointer_generation.is_some());

    let after = read_pointer(&mut store);
    let view = &after.streams["items"];
    let paths = view
        .objects
        .iter()
        .map(|object| object.path.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        paths,
        [
            part_path("contract-3-part-1.parquet"),
            part_path("contract-3-part-2.parquet")
        ]
    );
    let new_document = migrate_identity_document(&old_document(), step()).unwrap();
    assert_eq!(
        view.identity.schema,
        schema_document_identity(&new_document).unwrap()
    );
    assert_eq!(
        view.identity.format,
        before.streams["items"].identity.format
    );
    // The recorded document of the new identity is there for the next run to compare.
    assert_eq!(
        crate::commit::read_schema_document(&mut store, PIPELINE, &view.identity.schema, T)
            .unwrap(),
        Some(new_document)
    );
    // The new parts hold the rewritten bytes and verify against their references.
    for (object, original) in view.objects.iter().zip([b"one", b"two"]) {
        let bytes = store.read_output(object, 1 << 20, T).unwrap();
        assert_eq!(bytes, [b"v3:".as_slice(), original.as_slice()].concat());
    }
    // The old parts are gone and nothing else of the destination was touched.
    let remaining = snapshot(&mut store)
        .into_iter()
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    assert!(!remaining.contains(&part_path("part-1.parquet")));
    assert!(!remaining.contains(&part_path("part-2.parquet")));
}

#[test]
fn a_migration_run_twice_is_a_no_op_the_second_time() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    migrate(&mut store, false).unwrap();
    let before = snapshot(&mut store);
    let again = migrate(&mut store, false).unwrap();
    assert!(again.streams[0].already_current);
    assert_eq!(again.streams[0].parts_rewritten, 0);
    assert_eq!(again.pointer_generation, None);
    assert_eq!(snapshot(&mut store), before);
}

#[test]
fn a_dry_run_writes_and_deletes_nothing_and_counts_the_view() {
    let mut store = v2_destination(&[("part-1.parquet", b"one"), ("part-2.parquet", b"two")]);
    let before = snapshot(&mut store);
    let report = migrate(&mut store, true).unwrap();
    assert_eq!(snapshot(&mut store), before);
    let stream = &report.streams[0];
    assert_eq!((stream.parts, stream.records, stream.bytes), (2, 2, 6));
    assert_eq!(stream.parts_rewritten, 0);
    assert_eq!(report.pointer_generation, None);
}

#[test]
fn a_migration_stopped_after_the_swap_finishes_the_deletion_when_it_runs_again() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    let old = read_pointer(&mut store).streams["items"].objects[0].clone();
    migrate(&mut store, false).unwrap();
    // The state of a process that stopped between the swap and the deletion: the pointer is
    // published, and the superseded record still names the old part, which is still there.
    let generation = store.put(&old.path, b"one".to_vec(), T).unwrap();
    let held = read_pointer(&mut store).streams["items"].objects[0].clone();
    let record = SupersededParts {
        schema_version: 1,
        pipeline_id: PIPELINE.into(),
        to_version: 3,
        objects: vec![
            ObjectRef {
                generation,
                ..old.clone()
            },
            held.clone(),
        ],
    };
    let existing = read_superseded_parts(&mut store, PIPELINE, 3, T).unwrap();
    store
        .compare_and_swap(
            &superseded_parts_path(PIPELINE, 3),
            existing.map(|(_, generation)| generation),
            serde_json::to_vec(&record).unwrap(),
            T,
        )
        .unwrap();

    // The migration that runs again is all current, and it deletes what the stopped one left.
    let again = migrate(&mut store, false).unwrap();
    assert!(again.streams[0].already_current);
    assert_eq!(again.parts_settled, 1, "{again:?}");
    assert!(store.read_output(&old, 1 << 20, T).is_err());
    // The part the pointer holds is never deleted, even when the record names it.
    store.verify_output(&held, T).unwrap();
    // The record is settled: a third call deletes nothing.
    let third = migrate(&mut store, false).unwrap();
    assert_eq!(third.parts_settled, 0);
    assert!(
        settle_superseded_parts(&mut store, PIPELINE, 3, T)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_migration_stopped_before_the_swap_reuses_the_parts_it_already_wrote() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    // The new part of an earlier attempt, written and never published.
    store
        .put(
            &part_path("contract-3-part-1.parquet"),
            b"v3:one".to_vec(),
            T,
        )
        .unwrap();
    let report = migrate(&mut store, false).unwrap();
    assert_eq!(report.streams[0].parts_rewritten, 1);
    let view = read_pointer(&mut store).streams["items"].clone();
    assert_eq!(view.objects[0].path, part_path("contract-3-part-1.parquet"));
    store.verify_output(&view.objects[0], T).unwrap();
}

#[test]
fn a_part_of_an_earlier_attempt_with_other_bytes_stops_the_migration() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    store
        .put(
            &part_path("contract-3-part-1.parquet"),
            b"other".to_vec(),
            T,
        )
        .unwrap();
    let before = read_pointer(&mut store);
    assert!(migrate(&mut store, false).is_err());
    assert_eq!(read_pointer(&mut store), before);
}

#[test]
fn a_part_with_another_row_count_than_its_reference_stops_the_migration_unpublished() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    let before = snapshot(&mut store);
    let mut miscounted = |_: &str, bytes: &[u8], _: &Step| Ok((bytes.to_vec(), 2));
    assert!(matches!(
        migrate_object_streams(
            &mut store.clone(),
            &mut store,
            PIPELINE,
            step(),
            &mut miscounted,
            false,
            T
        ),
        Err(CommitError::InvalidPreparedOutput)
    ));
    assert_eq!(snapshot(&mut store), before);
}

#[test]
fn a_failing_rewrite_leaves_the_destination_as_it_was() {
    let mut store = v2_destination(&[("part-1.parquet", b"one"), ("part-2.parquet", b"two")]);
    let before = read_pointer(&mut store);
    let mut calls = 0;
    let mut failing = |_: &str, bytes: &[u8], _: &Step| {
        calls += 1;
        if calls == 2 {
            Err(CommitError::StoreFailure)
        } else {
            Ok((bytes.to_vec(), 1))
        }
    };
    assert!(
        migrate_object_streams(
            &mut store.clone(),
            &mut store,
            PIPELINE,
            step(),
            &mut failing,
            false,
            T
        )
        .is_err()
    );
    assert_eq!(read_pointer(&mut store), before);
    store
        .verify_output(&before.streams["items"].objects[0], T)
        .unwrap();
    store
        .verify_output(&before.streams["items"].objects[1], T)
        .unwrap();
}

#[test]
fn a_stream_whose_schema_document_is_missing_is_refused_before_any_write() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    let schema = read_pointer(&mut store).streams["items"]
        .identity
        .schema
        .clone();
    let path = format!("pipelines/{PIPELINE}/schemas/{schema}.json");
    let object = store.read(&path, T).unwrap().unwrap();
    store
        .delete_object_generation(&path, object.generation, T)
        .unwrap();
    let before = snapshot(&mut store);
    assert!(matches!(
        migrate(&mut store, false),
        Err(CommitError::InvalidPreparedOutput)
    ));
    assert_eq!(snapshot(&mut store), before);
}

#[test]
fn the_streams_whose_schema_document_is_missing_are_named_before_anything_is_written() {
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    assert!(
        identity_unavailable_streams(&mut store, PIPELINE, T)
            .unwrap()
            .is_empty()
    );
    let schema = read_pointer(&mut store).streams["items"]
        .identity
        .schema
        .clone();
    let path = format!("pipelines/{PIPELINE}/schemas/{schema}.json");
    let object = store.read(&path, T).unwrap().unwrap();
    store
        .delete_object_generation(&path, object.generation, T)
        .unwrap();
    assert_eq!(
        identity_unavailable_streams(&mut store, PIPELINE, T).unwrap(),
        ["items"]
    );
}

#[test]
fn a_destination_with_no_pointer_has_nothing_to_migrate() {
    let mut store = MemoryObjectStore::default();
    assert_eq!(
        migrate(&mut store, false).unwrap(),
        ObjectMigration::default()
    );
}

fn external_destination(format: &str) -> MemoryObjectStore {
    let mut store = MemoryObjectStore::default();
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        ..CommitPointer::default()
    };
    pointer.external_streams.insert(
        "items".into(),
        ExternalStreamView {
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: format.into(),
            },
            target: ExternalTableRef {
                project: "p".into(),
                dataset: "d".into(),
                table: "t".into(),
            },
        },
    );
    write_pointer(&mut store, &pointer, None);
    store
}

#[test]
fn external_table_streams_adopt_the_current_format_identity_in_one_swap() {
    let mut store = external_destination("old-format");
    let current = OutputIdentity {
        schema: "a".repeat(64),
        format: "new-format".into(),
    };
    let renames = step().renames;
    let dry = adopt_external_identities(&mut store, PIPELINE, &current, renames, true, T).unwrap();
    assert_eq!(dry.streams, ["items"]);
    assert_eq!(dry.pointer_generation, None);
    assert_eq!(
        read_pointer(&mut store).external_streams["items"]
            .identity
            .format,
        "old-format"
    );

    let done =
        adopt_external_identities(&mut store, PIPELINE, &current, renames, false, T).unwrap();
    assert_eq!(done.streams, ["items"]);
    assert!(done.pointer_generation.is_some());
    let view = read_pointer(&mut store).external_streams["items"].clone();
    assert_eq!(view.identity.format, "new-format");
    // Only the format moves: the typed columns, and so the schema identity, are the same.
    assert_eq!(view.identity.schema, "a".repeat(64));
    assert_eq!(view.target.table, "t");

    let again =
        adopt_external_identities(&mut store, PIPELINE, &current, renames, false, T).unwrap();
    assert!(again.streams.is_empty());
    assert_eq!(again.already_current, ["items"]);
    assert_eq!(again.pointer_generation, None);
}

/// The output schema of a destination that hashes the control columns into its identity, under
/// `payload` as the name of the payload column.
fn output_schema_with(payload: &str, extra: Option<&str>) -> Value {
    let mut properties = serde_json::Map::new();
    properties.insert("id".into(), json!({"type": "integer"}));
    properties.insert(payload.into(), json!({"type": "string"}));
    if let Some(extra) = extra {
        properties.insert(extra.into(), json!({"type": "string"}));
    }
    json!({"type": "object", "properties": properties, "required": ["id", payload]})
}

fn identity_of(document: &Value, format: &str) -> OutputIdentity {
    OutputIdentity {
        schema: schema_document_identity(document).unwrap(),
        format: format.into(),
    }
}

/// A destination whose stream was last written under `previous`, with its schema document recorded
/// when there is one.
fn external_under(previous: &OutputIdentity, document: Option<&Value>) -> MemoryObjectStore {
    let mut store = external_destination("unused");
    if let Some(document) = document {
        record_output_schema(&mut store, PIPELINE, previous, document, T).unwrap();
    }
    let mut pointer = read_pointer(&mut store);
    pointer.external_streams.get_mut("items").unwrap().identity = previous.clone();
    let generation = store
        .read(&pointer_path(PIPELINE), T)
        .unwrap()
        .unwrap()
        .generation;
    write_pointer(&mut store, &pointer, Some(generation));
    store
}

fn stored_identity(store: &mut MemoryObjectStore) -> OutputIdentity {
    read_pointer(store).external_streams["items"]
        .identity
        .clone()
}

#[test]
fn a_schema_identity_that_differs_only_by_the_rename_is_adopted_with_its_document() {
    let old = output_schema_with(RETIRED_PAYLOAD_COLUMN, None);
    let new = output_schema_with(PAYLOAD_COLUMN, None);
    let previous = identity_of(&old, "old-format");
    let current = identity_of(&new, "new-format");
    let mut store = external_under(&previous, Some(&old));
    let renames = step().renames;

    // A dry run reports and writes nothing.
    let before = snapshot(&mut store);
    let dry = adopt_external_identities(&mut store, PIPELINE, &current, renames, true, T).unwrap();
    assert_eq!(dry.streams, ["items"]);
    assert_eq!(snapshot(&mut store), before);

    let done =
        adopt_external_identities(&mut store, PIPELINE, &current, renames, false, T).unwrap();
    assert_eq!(done.streams, ["items"]);
    assert!(done.pointer_generation.is_some());
    assert_eq!(stored_identity(&mut store), current);
    // The document of the identity the pointer names now is stored, and it is the renamed one.
    assert_eq!(
        crate::commit::read_schema_document(&mut store, PIPELINE, &current.schema, T).unwrap(),
        Some(new)
    );

    // Idempotent: a second run finds the stream current and writes nothing.
    let settled = snapshot(&mut store);
    let again =
        adopt_external_identities(&mut store, PIPELINE, &current, renames, false, T).unwrap();
    assert!(again.streams.is_empty());
    assert_eq!(again.already_current, ["items"]);
    assert_eq!(again.pointer_generation, None);
    assert_eq!(snapshot(&mut store), settled);
}

#[test]
fn a_schema_identity_that_differs_by_anything_else_is_not_adopted() {
    let old = output_schema_with(RETIRED_PAYLOAD_COLUMN, None);
    let previous = identity_of(&old, "old-format");
    let renames = step().renames;
    // Another column besides the rename; another type; another name that is not renamed.
    let mut retyped = output_schema_with(PAYLOAD_COLUMN, None);
    retyped["properties"][PAYLOAD_COLUMN] = json!({"type": "integer"});
    for other in [
        output_schema_with(PAYLOAD_COLUMN, Some("added")),
        retyped,
        output_schema_with("another_payload", None),
        // The old name still there: nothing was renamed.
        output_schema_with(RETIRED_PAYLOAD_COLUMN, Some("added")),
    ] {
        let current = identity_of(&other, "new-format");
        let mut store = external_under(&previous, Some(&old));
        let done =
            adopt_external_identities(&mut store, PIPELINE, &current, renames, false, T).unwrap();
        // The format moves as before; the schema identity stays for the evolution check to judge.
        assert_eq!(done.streams, ["items"], "{other}");
        let stored = stored_identity(&mut store);
        assert_eq!(stored.schema, previous.schema, "{other}");
        assert_eq!(stored.format, "new-format");
        assert_eq!(
            crate::commit::read_schema_document(&mut store, PIPELINE, &current.schema, T).unwrap(),
            None,
            "a document nothing proved was recorded: {other}"
        );
    }
}

#[test]
fn a_schema_identity_whose_document_was_never_recorded_is_not_adopted() {
    let old = output_schema_with(RETIRED_PAYLOAD_COLUMN, None);
    let new = output_schema_with(PAYLOAD_COLUMN, None);
    let previous = identity_of(&old, "old-format");
    let current = identity_of(&new, "new-format");
    let mut store = external_under(&previous, None);
    let done = adopt_external_identities(&mut store, PIPELINE, &current, step().renames, false, T)
        .unwrap();
    assert_eq!(done.streams, ["items"]);
    assert_eq!(stored_identity(&mut store).schema, previous.schema);
}

#[test]
fn a_destination_never_migrated_is_untouched_by_the_adoption() {
    let new = output_schema_with(PAYLOAD_COLUMN, None);
    let current = identity_of(&new, "new-format");
    let renames = step().renames;
    // No pointer at all.
    let mut empty = MemoryObjectStore::default();
    let report =
        adopt_external_identities(&mut empty, PIPELINE, &current, renames, false, T).unwrap();
    assert_eq!(report, ExternalMigration::default());
    assert!(snapshot(&mut empty).is_empty());
    // A stream already under the current identity.
    let mut store = external_under(&current, Some(&new));
    let before = snapshot(&mut store);
    let report =
        adopt_external_identities(&mut store, PIPELINE, &current, renames, false, T).unwrap();
    assert_eq!(report.already_current, ["items"]);
    assert!(report.streams.is_empty());
    assert_eq!(snapshot(&mut store), before);
}

#[test]
fn a_run_holding_the_pipeline_is_refused_and_a_pipeline_with_no_run_or_no_pointer_is_not() {
    use crate::commit::{ActiveRun, ManifestInputs};
    let mut store = external_destination("old-format");
    require_no_active_run(&mut store, PIPELINE, T).unwrap();
    require_no_active_run(&mut MemoryObjectStore::default(), PIPELINE, T).unwrap();

    let mut pointer = read_pointer(&mut store);
    pointer.active_run = Some(ActiveRun {
        source_schema_observations: std::collections::BTreeMap::new(),
        run_id: "run-1".into(),
        attempt_id: "a".into(),
        owner: "o".into(),
        fence: 1,
        lease_deadline: chrono::Utc::now() + chrono::Duration::hours(1),
        created_at: None,
        manifest_inputs: ManifestInputs::default(),
        cursor_boundaries: std::collections::BTreeMap::new(),
        resolved_secret_versions: std::collections::BTreeMap::new(),
        repair_id: None,
    });
    let generation = store
        .read(&pointer_path(PIPELINE), T)
        .unwrap()
        .unwrap()
        .generation;
    write_pointer(&mut store, &pointer, Some(generation));
    let before = snapshot(&mut store);
    assert_eq!(
        require_no_active_run(&mut store, PIPELINE, T),
        Err(CommitError::LeaseAlreadyHeld)
    );
    assert_eq!(snapshot(&mut store), before, "the check wrote");
}

#[test]
fn the_history_of_a_migrated_view_names_the_parts_that_took_the_place_of_the_old_ones() {
    use crate::commit::{CommittedRun, SourceSyncMode, WriteMode};
    let mut store = v2_destination(&[("part-1.parquet", b"one")]);
    let mut pointer = read_pointer(&mut store);
    let old = pointer.streams["items"].objects[0].clone();
    pointer.history.push(CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: "run-1".into(),
        attempt_id: "a".into(),
        stream: "items".into(),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::FullRefresh,
        objects: vec![old.clone()],
        prepared_record: None,
    });
    let generation = store
        .read(&pointer_path(PIPELINE), T)
        .unwrap()
        .unwrap()
        .generation;
    write_pointer(&mut store, &pointer, Some(generation));

    migrate(&mut store, false).unwrap();
    let after = read_pointer(&mut store);
    let current = &after.streams["items"].objects;
    assert_eq!(after.history[0].objects, *current);
    assert_ne!(after.history[0].objects[0].path, old.path);
    // The part the history names is there to be read.
    let part = &after.history[0].objects[0];
    assert_eq!(store.read_output(part, 1 << 20, T).unwrap(), b"v3:one");
}

/// A store with a fault its upload does not notice: it reports success and keeps other bytes.
struct SilentlyAltering(MemoryObjectStore);

impl ObjectPort for SilentlyAltering {
    fn put(
        &mut self,
        path: &str,
        mut data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        data.push(b'!');
        self.0.put(path, data, timeout)
    }
}

#[test]
fn a_part_the_store_altered_silently_stops_the_migration_before_anything_is_deleted() {
    let mut store = v2_destination(&[("part-1.parquet", b"one"), ("part-2.parquet", b"two")]);
    let before = snapshot(&mut store);
    let pointer = read_pointer(&mut store);
    let mut objects = SilentlyAltering(store.clone());
    let outcome = migrate_object_streams(
        &mut store,
        &mut objects,
        PIPELINE,
        step(),
        &mut prefix_rewrite,
        false,
        T,
    );
    assert_eq!(outcome.unwrap_err(), CommitError::InvalidPreparedOutput);
    assert_eq!(read_pointer(&mut store), pointer);
    for old in &pointer.streams["items"].objects {
        store.verify_output(old, T).unwrap();
    }
    // Only what the failed attempt wrote is new; every old part is as it was.
    let after = snapshot(&mut store);
    assert!(before.iter().all(|entry| after.contains(entry)));
}
