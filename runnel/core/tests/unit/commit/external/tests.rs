use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use crate::mapping::{Mapper, OutputIdentity};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::json;
use std::collections::BTreeMap;

use crate::destinations::{
    DestinationContract, DestinationFlags, DestinationRegistration, LoadedDestination,
    StreamSelection,
};
use std::sync::{Arc, Mutex};

struct NoContract;
impl DestinationContract for NoContract {
    fn allowed_fields(&self) -> &'static [&'static str] {
        &["type"]
    }
    fn validate(&self, _: &serde_json::Value, _: &[StreamSelection]) -> Vec<crate::Diagnostic> {
        Vec::new()
    }
    fn load(&self, _: &serde_json::Value) -> Result<Arc<dyn LoadedDestination>, crate::Diagnostic> {
        unreachable!("these destinations are never loaded")
    }
}

/// A registered reader that records what recovery hands it.
struct Reader {
    prefix: &'static str,
    seen: Mutex<Vec<(u64, String, u64)>>,
}
impl TerminalRecordReader for Reader {
    fn record_prefix(&self) -> &'static str {
        self.prefix
    }
    fn run_manifest(
        &self,
        _: &ObjectRef,
        _: &[u8],
        _: &str,
        _: &str,
    ) -> Result<RunManifest, CommitError> {
        Err(CommitError::InvalidManifest)
    }
    fn run_status(
        &self,
        _: &ObjectRef,
        _: &[u8],
        _: &str,
        _: &str,
    ) -> Result<TerminalRunStatus, CommitError> {
        Err(CommitError::InvalidManifest)
    }
    fn recover_expired(
        &self,
        _: &mut dyn CommitControlPort,
        _: &str,
        expired: &ExpiredRun<'_>,
        _: DateTime<Utc>,
        _: std::time::Duration,
    ) -> Result<ExternalRecovery, CommitError> {
        self.seen.lock().unwrap().push((
            expired.pointer_generation,
            expired.active.owner.clone(),
            expired.active.fence,
        ));
        Ok(ExternalRecovery::ReconciliationRequired)
    }
}

fn reader(kind: &'static str, prefix: &'static str) -> Arc<Reader> {
    let reader = Arc::new(Reader {
        prefix,
        seen: Mutex::new(Vec::new()),
    });
    crate::destinations::register(DestinationRegistration {
        destination_type: kind,
        contract: Arc::new(NoContract),
        flags: DestinationFlags::default(),
        terminal_records: Some(reader.clone()),
    })
    .unwrap();
    // A repeated registration keeps the first reader.
    let registered = crate::destinations::registered(kind).unwrap();
    assert_eq!(
        registered
            .terminal_records
            .as_ref()
            .unwrap()
            .record_prefix(),
        prefix
    );
    reader
}

fn inputs(destination_type: &str) -> ManifestInputs {
    let mut inputs = test_manifest_inputs(vec!["items".into()]);
    inputs.destination_type = destination_type.into();
    inputs.destination_bucket.clear();
    inputs
}

fn store_with(pointer: &CommitPointer) -> MemoryStore {
    let mut store = MemoryStore {
        next_generation: 5,
        ..MemoryStore::default()
    };
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(pointer).unwrap(),
            generation: 5,
        },
    );
    store
}

fn active(destination_type: &str, lease_deadline: DateTime<Utc>) -> ActiveRun {
    ActiveRun {
        repair_id: None,
        source_schema_observations: Default::default(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        owner: "worker-1".into(),
        fence: 3,
        lease_deadline,
        created_at: Some(lease_deadline - ChronoDuration::seconds(30)),
        manifest_inputs: inputs(destination_type),
        cursor_boundaries: BTreeMap::new(),
        resolved_secret_versions: BTreeMap::new(),
    }
}

fn terminal_ref(path: &str) -> ObjectRef {
    ObjectRef {
        path: path.into(),
        generation: 2,
        sha256: "a".repeat(64),
        bytes: 10,
        records: 1,
    }
}

#[test]
fn unregistered_destination_state_fails_closed_on_every_path() {
    let timeout = std::time::Duration::from_secs(1);
    // A committed run under a prefix nobody registered in this process.
    let pointer = CommitPointer {
        terminal_outcomes: vec![terminal_ref(
            "unregistered-commits/conn/run-1/attempt-1.json",
        )],
        ..CommitPointer::empty()
    };
    let mut store = store_with(&pointer);
    let before = store.objects.clone();
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "run-1",
            "attempt-2",
            "worker-2",
            now(),
            lease_policy(),
            timeout,
        ),
        Err(CommitError::UnregisteredDestination),
        "a run committed by an unknown destination must not be claimed again"
    );
    assert_eq!(
        inspect_run_status(&mut store, "conn", "run-1", timeout),
        Err(CommitError::UnregisteredDestination)
    );
    assert_eq!(
        read_run_manifest(&mut store, "conn", "run-1", timeout),
        Err(CommitError::UnregisteredDestination)
    );
    assert_eq!(
        recover_expired_run(&mut store, "conn", now(), timeout),
        Err(CommitError::UnregisteredDestination)
    );
    assert_eq!(store.objects, before);

    // An expired attempt of an unknown destination type.
    let pointer = CommitPointer {
        active_run: Some(active("unregistered", now() - ChronoDuration::seconds(1))),
        fencing_epoch: 3,
        ..CommitPointer::empty()
    };
    let mut store = store_with(&pointer);
    let before = store.objects.clone();
    assert_eq!(
        recover_expired_run(&mut store, "conn", now(), timeout),
        Err(CommitError::UnregisteredDestination),
        "recovery must not abandon an attempt whose provider job may have succeeded"
    );
    assert_eq!(
        inspect_run_status(&mut store, "conn", "run-1", timeout),
        Err(CommitError::UnregisteredDestination)
    );
    assert_eq!(store.objects, before);

    let mut store = MemoryStore::default();
    assert_eq!(
        claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            "worker-1",
            now(),
            lease_policy(),
            timeout,
            inputs("unregistered"),
        ),
        Err(CommitError::UnregisteredDestination)
    );
    assert!(store.objects.is_empty());
}

#[test]
fn recovery_calls_only_the_active_destinations_hook_with_the_observed_run() {
    let timeout = std::time::Duration::from_secs(1);
    let hooked = reader("hook-test", "hook-test-commits");
    let other = reader("hook-other", "hook-other-commits");
    let expired = active("hook-test", now() - ChronoDuration::seconds(1));
    let pointer = CommitPointer {
        active_run: Some(expired.clone()),
        fencing_epoch: 3,
        ..CommitPointer::empty()
    };
    let mut store = store_with(&pointer);
    let before = store.objects.clone();
    assert_eq!(
        recover_expired_run(&mut store, "conn", now(), timeout),
        Err(CommitError::ProviderReconciliationRequired)
    );
    assert_eq!(
        *hooked.seen.lock().unwrap(),
        vec![(5, expired.owner.clone(), expired.fence)]
    );
    assert!(other.seen.lock().unwrap().is_empty());
    assert_eq!(store.objects, before);
}

fn output(stream: &str) -> ExternalCommittedOutput {
    ExternalCommittedOutput {
        stream: stream.into(),
        identity: identity("schema", "table"),
        target: ExternalTableRef {
            project: "project".into(),
            dataset: "dataset".into(),
            table: stream.into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::FullRefresh,
        records: 1,
        evolution: None,
    }
}

#[test]
fn external_sync_token_checkpoint_rejects_invalid_state_before_mutating_pointer() {
    let mut pointer = CommitPointer::empty();
    pointer.active_run = Some(active("sync-test", now() + ChronoDuration::seconds(30)));
    let mut output = output("items");
    output.source_mode = SourceSyncMode::Incremental;
    let mut cursor = checkpoint("sync");
    cursor.kind = CursorStateKind::SyncToken;
    for invalid in [
        serde_json::json!({"state_type":"sync_token","token":false}),
        serde_json::json!({"state_type":"sync_token","token":""}),
        serde_json::json!({"state_type":"sync_token","states":[]}),
    ] {
        cursor.value = invalid;
        let before = pointer.clone();
        assert_eq!(
            advance_external_checkpoint(&mut pointer, &output, &cursor, chrono::Utc::now()),
            Err(CommitError::InvalidPreparedOutput)
        );
        assert_eq!(pointer, before);
    }
    cursor.value = serde_json::json!({"state_type":"sync_token","token":"z"});
    advance_external_checkpoint(&mut pointer, &output, &cursor, chrono::Utc::now()).unwrap();
    cursor.value = serde_json::json!({"state_type":"sync_token","token":"a"});
    advance_external_checkpoint(&mut pointer, &output, &cursor, chrono::Utc::now()).unwrap();
    assert_eq!(pointer.cursor_states["items"], cursor);
    // A checkpoint of another kind or cursor identity replaces the stored one: the run decided to
    // continue or start again, and the pointer only moves its cursor.
    cursor.kind = CursorStateKind::Datetime;
    cursor.value = serde_json::json!("2026-09-27");
    cursor.identity.cursor_definition_sha256 = "another-cursor".into();
    let replaced = pointer.cursor_states["items"].clone();
    advance_external_checkpoint(&mut pointer, &output, &cursor, chrono::Utc::now()).unwrap();
    assert_eq!(
        pointer.cursor_states["items"],
        carry_previous_cursor(Some(&replaced), cursor.clone())
    );
    assert!(pointer.cursor_states["items"].previous.is_some());
}

#[test]
fn external_publication_cas_is_fenced_and_rejects_malformed_publications() {
    let timeout = std::time::Duration::from_secs(1);
    reader("cas-test", "cas-test-commits");
    let pointer = CommitPointer {
        active_run: Some(active("cas-test", now() + ChronoDuration::seconds(30))),
        fencing_epoch: 3,
        ..CommitPointer::empty()
    };
    let path = "pipelines/conn/commit-pointer.json";
    let record = terminal_ref("cas-test-commits/conn/run-1/attempt-1.json");
    let cas = |store: &mut MemoryStore,
               owner: &str,
               fence: u64,
               outputs: &[ExternalCommittedOutput],
               record: &ObjectRef| {
        compare_and_swap_external_publication(
            store,
            path,
            pointer.clone(),
            5,
            "run-1",
            "attempt-1",
            owner,
            fence,
            outputs,
            &BTreeMap::new(),
            record,
            timeout,
        )
    };

    let mut store = store_with(&pointer);
    let before = store.objects.clone();
    let items = [output("items")];
    assert_eq!(
        cas(&mut store, "worker-2", 3, &items, &record),
        Err(CommitError::FencedOwner)
    );
    assert_eq!(
        cas(&mut store, "worker-1", 4, &items, &record),
        Err(CommitError::FencedOwner)
    );
    for (outputs, record) in [
        (Vec::new(), record.clone()),
        (vec![output("items"), output("items")], record.clone()),
        (
            items.to_vec(),
            terminal_ref("commits/conn/run-1/attempt-1.json"),
        ),
        (
            items.to_vec(),
            terminal_ref("outcomes/conn/run-1/attempt-1.json"),
        ),
        (
            items.to_vec(),
            terminal_ref("unregistered-commits/conn/run-1/attempt-1.json"),
        ),
        (
            items.to_vec(),
            terminal_ref("cas-test-commits/conn/run-2/attempt-1.json"),
        ),
        (
            items.to_vec(),
            terminal_ref("cas-test-commits/other/run-1/attempt-1.json"),
        ),
    ] {
        assert_eq!(
            cas(&mut store, "worker-1", 3, &outputs, &record),
            Err(CommitError::InvalidPreparedOutput),
            "{outputs:?} {record:?}"
        );
    }
    assert_eq!(store.objects, before, "no rejected publication writes");

    let generation = cas(&mut store, "worker-1", 3, &items, &record)
        .unwrap()
        .unwrap();
    let published: CommitPointer = serde_json::from_slice(&store.objects[path].bytes).unwrap();
    assert_eq!(store.objects[path].generation, generation);
    assert!(published.active_run.is_none());
    assert_eq!(published.external_streams["items"].target, items[0].target);
    assert_eq!(published.terminal_outcomes, vec![record.clone()]);
    assert_eq!(published.history[0].prepared_record, Some(record));
}

#[test]
fn external_publication_cas_validates_sync_token_checkpoints() {
    reader("sync-cas-test", "sync-cas-commits");
    let pointer = CommitPointer {
        active_run: Some(active("sync-cas-test", now() + ChronoDuration::seconds(30))),
        fencing_epoch: 3,
        ..CommitPointer::empty()
    };
    let mut output = output("items");
    output.source_mode = SourceSyncMode::Incremental;
    let record = terminal_ref("sync-cas-commits/conn/run-1/attempt-1.json");
    for (value, valid) in [
        (
            serde_json::json!({"state_type":"sync_token", "token":false}),
            false,
        ),
        (
            serde_json::json!({"state_type":"sync_token", "token":""}),
            false,
        ),
        (
            serde_json::json!({"state_type":"sync_token", "token":"opaque/a?b+"}),
            true,
        ),
    ] {
        let mut cursor = checkpoint("sync");
        cursor.kind = CursorStateKind::SyncToken;
        cursor.value = value;
        let mut store = store_with(&pointer);
        let before = store.objects.clone();
        let result = compare_and_swap_external_publication(
            &mut store,
            "pipelines/conn/commit-pointer.json",
            pointer.clone(),
            5,
            "run-1",
            "attempt-1",
            "worker-1",
            3,
            std::slice::from_ref(&output),
            &BTreeMap::from([("items".into(), cursor.clone())]),
            &record,
            std::time::Duration::from_secs(1),
        );
        if valid {
            assert!(result.unwrap().is_some());
            let saved: CommitPointer =
                serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes)
                    .unwrap();
            assert_eq!(saved.cursor_states["items"], cursor);
            assert_eq!(saved.external_streams["items"].target, output.target);
        } else {
            assert_eq!(result, Err(CommitError::InvalidPreparedOutput));
            assert_eq!(store.objects, before);
        }
    }
}

#[test]
fn external_append_rejects_a_target_change_without_mutating_the_pointer() {
    reader("target-test", "target-test-commits");
    let timeout = std::time::Duration::from_secs(1);
    let mut previous = output("items");
    previous.target.table = "old_items".into();
    let mut pointer = CommitPointer {
        active_run: Some(active("target-test", now() + ChronoDuration::seconds(30))),
        fencing_epoch: 3,
        ..CommitPointer::empty()
    };
    pointer.external_streams.insert(
        "items".into(),
        ExternalStreamView {
            identity: previous.identity,
            target: previous.target,
        },
    );
    let mut store = store_with(&pointer);
    let before = store.objects.clone();
    assert_eq!(
        compare_and_swap_external_publication(
            &mut store,
            "pipelines/conn/commit-pointer.json",
            pointer,
            5,
            "run-1",
            "attempt-1",
            "worker-1",
            3,
            &[output("items")],
            &BTreeMap::new(),
            &terminal_ref("target-test-commits/conn/run-1/attempt-1.json"),
            timeout,
        ),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(store.objects, before);
}

const T: std::time::Duration = std::time::Duration::from_secs(1);

fn evolving_mapper(
    format: &str,
    required: serde_json::Value,
    properties: serde_json::Value,
) -> Mapper {
    Mapper::compile_with_metadata(
        &json!({"type":"object","required":required,"properties":properties}),
        format,
    )
    .unwrap()
}

/// Record `mapper`'s schema document for the pipeline and return its identity.
fn recorded(store: &mut MemoryStore, mapper: &Mapper) -> OutputIdentity {
    let identity = mapper.identity();
    record_external_output_schema(store, "conn", &identity, mapper.identity_document(), T).unwrap();
    identity
}

fn proof_between(
    store: &mut MemoryStore,
    previous: &OutputIdentity,
    current: &OutputIdentity,
) -> Option<EvolutionProof> {
    external_evolution_proof(store, "conn", previous, current, T).unwrap()
}

/// An append of the `items` stream under `identity`, carrying `evolution`.
fn appending(
    identity: &OutputIdentity,
    evolution: Option<EvolutionProof>,
) -> ExternalCommittedOutput {
    ExternalCommittedOutput {
        identity: identity.clone(),
        evolution,
        ..output("items")
    }
}

#[test]
fn external_evolution_proof_is_additive_only() {
    let mut store = MemoryStore::default();
    let base = recorded(
        &mut store,
        &evolving_mapper("avro", json!(["id"]), json!({"id":{"type":"integer"}})),
    );
    let added = recorded(
        &mut store,
        &evolving_mapper(
            "avro",
            json!(["id"]),
            json!({"id":{"type":"integer"},"note":{"type":"string"}}),
        ),
    );
    let minted = proof_between(&mut store, &base, &added).expect("one optional column added");
    assert_eq!((minted.from(), minted.to()), (&base, &added));
    // A removed column.
    assert!(proof_between(&mut store, &added, &base).is_none());
    // A retyped property.
    let retyped = recorded(
        &mut store,
        &evolving_mapper("avro", json!(["id"]), json!({"id":{"type":"string"}})),
    );
    assert!(proof_between(&mut store, &base, &retyped).is_none());
    // A new required property.
    let required = recorded(
        &mut store,
        &evolving_mapper(
            "avro",
            json!(["id", "note"]),
            json!({"id":{"type":"integer"},"note":{"type":"string"}}),
        ),
    );
    assert!(proof_between(&mut store, &base, &required).is_none());
    // A different format.
    let parquet = recorded(
        &mut store,
        &evolving_mapper(
            "parquet",
            json!(["id"]),
            json!({"id":{"type":"integer"},"note":{"type":"string"}}),
        ),
    );
    assert!(proof_between(&mut store, &base, &parquet).is_none());
    // Equal identities.
    assert!(proof_between(&mut store, &base, &base).is_none());
    // A document never recorded, on either side.
    let unrecorded = evolving_mapper(
        "avro",
        json!(["id"]),
        json!({"id":{"type":"integer"},"extra":{"type":"string"}}),
    )
    .identity();
    assert!(proof_between(&mut store, &base, &unrecorded).is_none());
    assert!(proof_between(&mut store, &unrecorded, &added).is_none());
}

#[test]
fn external_publication_accepts_a_matching_proof_only() {
    let timeout = T;
    reader("proof-evolve-test", "proof-evolve-commits");
    let schema = |properties: serde_json::Value| evolving_mapper("avro", json!(["id"]), properties);
    // a: the view's identity. b, c: a chain of additive changes. d: another stream's
    // identity, additive over a but not c.
    let ma = schema(json!({"id":{"type":"integer"}}));
    let mb = schema(json!({"id":{"type":"integer"},"note":{"type":"string"}}));
    let mc =
        schema(json!({"id":{"type":"integer"},"note":{"type":"string"},"extra":{"type":"string"}}));
    let md = schema(json!({"id":{"type":"integer"},"other":{"type":"boolean"}}));
    let (a, c, d) = (ma.identity(), mc.identity(), md.identity());
    let mut view_pointer = CommitPointer {
        active_run: Some(active(
            "proof-evolve-test",
            now() + ChronoDuration::seconds(30),
        )),
        fencing_epoch: 3,
        ..CommitPointer::empty()
    };
    view_pointer.external_streams.insert(
        "items".into(),
        ExternalStreamView {
            identity: a.clone(),
            target: output("items").target,
        },
    );
    let pointer = view_pointer;
    let path = "pipelines/conn/commit-pointer.json";
    let record = terminal_ref("proof-evolve-commits/conn/run-1/attempt-1.json");
    let publish = |store: &mut MemoryStore, output: ExternalCommittedOutput| {
        compare_and_swap_external_publication(
            store,
            path,
            pointer.clone(),
            5,
            "run-1",
            "attempt-1",
            "worker-1",
            3,
            &[output],
            &BTreeMap::new(),
            &record,
            timeout,
        )
    };

    let mut store = store_with(&pointer);
    recorded(&mut store, &ma);
    let b = recorded(&mut store, &mb);
    recorded(&mut store, &mc);
    recorded(&mut store, &md);
    let from_a = proof_between(&mut store, &a, &c).expect("a to c adds one optional column");
    let from_b = proof_between(&mut store, &b, &c).expect("b to c adds one optional column");
    let before = store.objects.clone();

    assert_eq!(
        publish(&mut store, appending(&c, None)),
        Err(CommitError::AppendIdentityMismatch),
        "an append without a proof stays refused"
    );
    assert_eq!(
        publish(&mut store, appending(&c, Some(from_b.clone()))),
        Err(CommitError::AppendIdentityMismatch),
        "a proof must start at the view's identity"
    );
    assert_eq!(
        publish(&mut store, appending(&d, Some(from_a.clone()))),
        Err(CommitError::AppendIdentityMismatch),
        "a proof minted for another identity does not bless this output"
    );
    let mut retargeted = appending(&c, Some(from_a.clone()));
    retargeted.target.table = "other_items".into();
    assert_eq!(
        publish(&mut store, retargeted),
        Err(CommitError::AppendIdentityMismatch),
        "a target change stays refused under a proof"
    );
    assert_eq!(store.objects, before, "no refused publication writes");

    let generation = publish(&mut store, appending(&c, Some(from_a.clone())))
        .unwrap()
        .unwrap();
    let published: CommitPointer = serde_json::from_slice(&store.objects[path].bytes).unwrap();
    assert_eq!(store.objects[path].generation, generation);
    assert_eq!(published.external_streams["items"].identity, c);

    // Overwrite modes are not append-checked, with or without a proof.
    let mut overwrite = appending(&d, None);
    overwrite.mode = WriteMode::Overwrite;
    let mut fresh = store_with(&pointer);
    assert!(publish(&mut fresh, overwrite).unwrap().is_some());

    // The incremental checkpoint path applies the same rule.
    let incremental = |identity: &OutputIdentity, evolution: Option<EvolutionProof>| {
        let mut output = appending(identity, evolution);
        output.source_mode = SourceSyncMode::Incremental;
        output
    };
    let cursor = checkpoint("cursor");
    let mut advancing = pointer.clone();
    assert_eq!(
        advance_external_checkpoint(
            &mut advancing,
            &incremental(&c, None),
            &cursor,
            chrono::Utc::now()
        ),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(advancing, pointer, "a refused checkpoint writes nothing");
    let mut retargeted = incremental(&c, Some(from_a.clone()));
    retargeted.target.table = "other_items".into();
    assert_eq!(
        advance_external_checkpoint(&mut advancing, &retargeted, &cursor, chrono::Utc::now()),
        Err(CommitError::AppendIdentityMismatch)
    );
    assert_eq!(advancing, pointer);
    advance_external_checkpoint(
        &mut advancing,
        &incremental(&c, Some(from_a)),
        &cursor,
        chrono::Utc::now(),
    )
    .unwrap();
    assert_eq!(advancing.external_streams["items"].identity, c);
}

#[test]
fn record_external_output_schema_is_idempotent() {
    let mut store = MemoryStore::default();
    let mapper = evolving_mapper("avro", json!(["id"]), json!({"id":{"type":"integer"}}));
    let identity = mapper.identity();
    record_external_output_schema(&mut store, "conn", &identity, mapper.identity_document(), T)
        .unwrap();
    let writes = store.create_calls;
    let stored = store.objects.clone();
    record_external_output_schema(&mut store, "conn", &identity, mapper.identity_document(), T)
        .unwrap();
    assert_eq!(
        store.create_calls, writes,
        "the same bytes are not written again"
    );
    assert_eq!(store.objects, stored);
    assert_eq!(
        read_schema_document(&mut store, "conn", &identity.schema, T).unwrap(),
        Some(mapper.identity_document().clone())
    );

    // A document that does not hash to the identity is refused, and nothing is written.
    let other = evolving_mapper("avro", json!(["id"]), json!({"id":{"type":"string"}}));
    assert_eq!(
        record_external_output_schema(&mut store, "conn", &identity, other.identity_document(), T),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(store.create_calls, writes);

    // A store failure is best effort, as on the object path: nothing is recorded.
    let next = evolving_mapper(
        "avro",
        json!(["id"]),
        json!({"id":{"type":"integer"},"note":{"type":"string"}}),
    );
    let next_identity = next.identity();
    store.fail_create_on = Some(store.create_calls + 1);
    assert_eq!(
        record_external_output_schema(
            &mut store,
            "conn",
            &next_identity,
            next.identity_document(),
            T
        ),
        Ok(())
    );
    assert_eq!(
        read_schema_document(&mut store, "conn", &next_identity.schema, T),
        Ok(None)
    );
}

#[test]
fn state_of_a_destination_declared_not_compiled_fails_naming_its_feature() {
    let timeout = std::time::Duration::from_secs(1);
    crate::destinations::register_not_compiled(
        "absent-status",
        "absent-status-feature",
        Some("absent-status-commits"),
    )
    .unwrap();
    let message = crate::destinations::not_compiled("absent-status").unwrap();
    assert!(message.contains("`absent-status-feature`"));
    let not_compiled = CommitError::AdapterNotCompiled(message);

    // A committed run under the declared destination's terminal prefix.
    let pointer = CommitPointer {
        terminal_outcomes: vec![terminal_ref(
            "absent-status-commits/conn/run-1/attempt-1.json",
        )],
        ..CommitPointer::empty()
    };
    let mut store = store_with(&pointer);
    let before = store.objects.clone();
    assert_eq!(
        inspect_run_status(&mut store, "conn", "run-1", timeout),
        Err(not_compiled)
    );
    assert_eq!(
        read_run_manifest(&mut store, "conn", "run-1", timeout).map(|_| ()),
        Err(not_compiled)
    );
    assert_eq!(store.objects, before);

    // An active attempt of the declared destination type.
    let pointer = CommitPointer {
        active_run: Some(active("absent-status", now() + ChronoDuration::seconds(60))),
        fencing_epoch: 3,
        ..CommitPointer::empty()
    };
    let mut store = store_with(&pointer);
    let before = store.objects.clone();
    assert_eq!(
        inspect_run_status(&mut store, "conn", "run-1", timeout),
        Err(not_compiled)
    );
    assert_eq!(store.objects, before);
    assert_eq!(safe_commit_error(&not_compiled), "adapter_not_compiled");
}

mod history_callbacks {
    use super::*;
    use crate::execution::CancellationPort;
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        time::Duration,
    };

    struct Signal(Arc<AtomicBool>);
    impl CancellationPort for Signal {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    struct CallbackReader {
        legacy_late: bool,
    }
    impl TerminalRecordReader for CallbackReader {
        fn record_prefix(&self) -> &'static str {
            if self.legacy_late {
                "history-legacy-callback"
            } else {
                "history-bounded-callback"
            }
        }
        fn run_manifest(
            &self,
            _: &ObjectRef,
            _: &[u8],
            _: &str,
            _: &str,
        ) -> Result<RunManifest, CommitError> {
            Err(CommitError::InvalidManifest)
        }
        fn run_status(
            &self,
            _: &ObjectRef,
            _: &[u8],
            _: &str,
            _: &str,
        ) -> Result<TerminalRunStatus, CommitError> {
            Err(CommitError::InvalidManifest)
        }
        fn recover_expired(
            &self,
            _: &mut dyn CommitControlPort,
            _: &str,
            _: &ExpiredRun<'_>,
            _: DateTime<Utc>,
            _: Duration,
        ) -> Result<ExternalRecovery, CommitError> {
            std::thread::sleep(Duration::from_millis(150));
            Ok(ExternalRecovery::ReconciliationRequired)
        }
        fn recover_expired_with_history(
            &self,
            store: &mut dyn CommitControlPort,
            pipeline_id: &str,
            expired: &ExpiredRun<'_>,
            now: DateTime<Utc>,
            timeout: Duration,
            history: &mut HistoryReadContext<'_>,
        ) -> Result<ExternalRecovery, CommitError> {
            if self.legacy_late {
                // A legacy/custom adapter can return late: the core must check it too.
                return self.recover_expired(store, pipeline_id, expired, now, timeout);
            }
            for path in ["callback/one", "callback/two", "callback/three"] {
                history.complete(store.read(path, history.timeout(timeout)?))?;
            }
            Ok(ExternalRecovery::ReconciliationRequired)
        }
    }
    struct CallbackStore {
        inner: MemoryStore,
        callback_timeouts: Vec<Duration>,
        stop_after: Option<usize>,
        delay: bool,
        signal: Arc<AtomicBool>,
        writes: usize,
    }
    impl CommitControlPort for CallbackStore {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            if path.starts_with("callback/") {
                self.callback_timeouts.push(timeout);
                if self.stop_after == Some(self.callback_timeouts.len()) {
                    if self.delay {
                        std::thread::sleep(Duration::from_millis(150));
                    } else {
                        self.signal.store(true, Ordering::SeqCst);
                    }
                } else {
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
            self.inner.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            self.writes += 1;
            self.inner.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.writes += 1;
            self.inner
                .compare_and_swap(path, generation, bytes, timeout)
        }
    }
    fn setup(legacy_late: bool) -> CallbackStore {
        let kind = if legacy_late {
            "history-legacy-callback"
        } else {
            "history-bounded-callback"
        };
        crate::destinations::register(DestinationRegistration {
            destination_type: kind,
            contract: Arc::new(NoContract),
            flags: DestinationFlags::default(),
            terminal_records: Some(Arc::new(CallbackReader { legacy_late })),
        })
        .unwrap();
        let mut pointer = CommitPointer::empty();
        pointer.active_run = Some(active(kind, Utc::now() - ChronoDuration::seconds(1)));
        CallbackStore {
            inner: store_with(&pointer),
            callback_timeouts: Vec::new(),
            stop_after: None,
            delay: false,
            signal: Arc::new(AtomicBool::new(false)),
            writes: 0,
        }
    }

    #[test]
    fn history_recovery_checks_a_late_registered_callback_result() {
        let mut store = setup(true);
        let mut history = HistoryReadContext::new(Duration::from_millis(100), None);
        let error = recover_expired_run_with_history(
            &mut store,
            "conn",
            Utc::now(),
            Duration::from_secs(1),
            &mut history,
        )
        .unwrap_err();
        assert!(
            matches!(error, CommitError::HistoryRead(d) if d.failure == HistoryReadFailure::DeadlineExceeded)
        );
        assert_eq!(store.writes, 0);
    }

    #[test]
    fn history_recovery_callback_shrinks_one_budget_and_stops_before_next_effect() {
        for delayed in [false, true] {
            let mut store = setup(false);
            store.stop_after = Some(2);
            store.delay = delayed;
            let signal = Signal(Arc::clone(&store.signal));
            let mut history = HistoryReadContext::new(Duration::from_millis(100), Some(&signal));
            let error = recover_expired_run_with_history(
                &mut store,
                "conn",
                Utc::now(),
                Duration::from_secs(1),
                &mut history,
            )
            .unwrap_err();
            assert!(
                matches!(error, CommitError::HistoryRead(d) if d.failure == if delayed { HistoryReadFailure::DeadlineExceeded } else { HistoryReadFailure::Cancelled })
            );
            assert_eq!(store.callback_timeouts.len(), 2);
            assert!(store.callback_timeouts[1] < store.callback_timeouts[0]);
            assert_eq!(store.writes, 0);
        }
    }
}
