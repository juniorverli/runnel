//! The drift check against an in-memory control store and no destination adapter: what a stream
//! whose rows live in a table (an external stream) is compared on in an overwrite mode, and what
//! an object view is not.
use super::*;
use crate::commit::{
    CasResult, CommitPointer, ExternalStreamView, ExternalTableRef, StreamView, VersionedObject,
    pointer_path, record_output_schema, record_stream_definition,
};
use crate::schema_drift::{
    AdditivePolicy, RemovalPolicy, WideningPolicy, take_applied, take_refused,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const PIPELINE: &str = "conn";
const STREAM: &str = "items";
const TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Default)]
struct TestStore {
    objects: BTreeMap<String, VersionedObject>,
    last_generation: u64,
}

impl CommitControlPort for TestStore {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        self.last_generation += 1;
        let generation = self.last_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if self.objects.get(path).map(|object| object.generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.last_generation += 1;
        let generation = self.last_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }
}

fn document(properties: Value, required: &[&str]) -> Value {
    json!({
        "mapping_policy": "test-policy",
        "schema": {"type": "object", "properties": properties, "required": required}
    })
}

fn identity_of(document: &Value) -> OutputIdentity {
    OutputIdentity {
        schema: crate::mapping::schema_document_identity(document).expect("an identity"),
        format: "columnar".into(),
    }
}

fn base() -> Value {
    document(
        json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "score": {"type": "integer"},
        }),
        &["id"],
    )
}

fn with_region() -> Value {
    document(
        json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "score": {"type": "integer"},
            "region": {"type": "string"},
        }),
        &["id"],
    )
}

fn without_name() -> Value {
    document(
        json!({"id": {"type": "integer"}, "score": {"type": "integer"}}),
        &["id"],
    )
}

fn score_as(kind: &str) -> Value {
    document(
        json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "score": {"type": kind},
        }),
        &["id"],
    )
}

fn definition(key: &[&[&str]]) -> StreamDefinition {
    StreamDefinition {
        primary_key: key
            .iter()
            .map(|path| path.iter().map(|part| (*part).to_owned()).collect())
            .collect(),
        cursor_field: None,
        cursor_kind: None,
    }
}

fn policy(
    additive: AdditivePolicy,
    removal: RemovalPolicy,
    widening: WideningPolicy,
) -> DriftPolicy {
    DriftPolicy {
        additive,
        removal,
        widening,
        ..DriftPolicy::default()
    }
}

/// Everything the policy applies.
fn permissive() -> DriftPolicy {
    policy(
        AdditivePolicy::Apply,
        RemovalPolicy::Keep,
        WideningPolicy::Apply,
    )
}

/// What a run leaves behind: how the check ended, the notes it made, and the store.
struct Outcome {
    result: Result<(), CommitError>,
    applied: Vec<crate::schema_drift::DriftDiagnostic>,
    refused: Vec<crate::schema_drift::DriftDiagnostic>,
    before: BTreeMap<String, VersionedObject>,
    after: BTreeMap<String, VersionedObject>,
}

impl Outcome {
    fn store_unchanged(&self) -> bool {
        self.before == self.after
    }

    /// The paths the check added to the store.
    fn added(&self) -> Vec<&String> {
        self.after
            .keys()
            .filter(|path| !self.before.contains_key(*path))
            .collect()
    }
}

/// Commit `old` (and its recorded definition) as the stream's output, then run the check of a
/// run that writes `new` with the definition `now`.
#[allow(clippy::too_many_arguments)]
fn run(
    external: bool,
    mode: WriteMode,
    old: &Value,
    new: &Value,
    recorded: &StreamDefinition,
    now: &StreamDefinition,
    policy: &DriftPolicy,
) -> Outcome {
    let (old_identity, new_identity) = (identity_of(old), identity_of(new));
    let mut store = TestStore::default();
    record_output_schema(&mut store, PIPELINE, &old_identity, old, TIMEOUT).unwrap();
    record_stream_definition(&mut store, PIPELINE, STREAM, None, recorded, TIMEOUT);
    let mut pointer = CommitPointer::empty();
    if external {
        pointer.external_streams.insert(
            STREAM.into(),
            ExternalStreamView {
                identity: old_identity,
                target: ExternalTableRef {
                    project: "project".into(),
                    dataset: "dataset".into(),
                    table: "items".into(),
                },
            },
        );
    } else {
        pointer.streams.insert(
            STREAM.into(),
            StreamView {
                identity: old_identity,
                objects: Vec::new(),
                segments: Vec::new(),
                identity_reset: false,
                previous_identities: Vec::new(),
            },
        );
    }
    store
        .create_immutable(
            &pointer_path(PIPELINE),
            serde_json::to_vec(&pointer).unwrap(),
            TIMEOUT,
        )
        .unwrap();
    // The preflight records the schema a run writes under before it calls the check.
    record_output_schema(&mut store, PIPELINE, &new_identity, new, TIMEOUT).unwrap();
    let before = store.objects.clone();
    take_applied();
    take_refused();
    let result = check(
        &mut store,
        PIPELINE,
        STREAM,
        mode,
        Current {
            identity: &new_identity,
            cursor: None,
            definition: now,
            policy,
        },
        TIMEOUT,
    );
    Outcome {
        result,
        applied: take_applied(),
        refused: take_refused(),
        before,
        after: store.objects,
    }
}

fn external_overwrite(old: &Value, new: &Value, policy: &DriftPolicy) -> Outcome {
    let key = definition(&[&["id"]]);
    run(true, WriteMode::Overwrite, old, new, &key, &key, policy)
}

fn object_overwrite(old: &Value, new: &Value, policy: &DriftPolicy) -> Outcome {
    let key = definition(&[&["id"]]);
    run(false, WriteMode::Overwrite, old, new, &key, &key, policy)
}

fn only_note(
    notes: &[crate::schema_drift::DriftDiagnostic],
) -> &crate::schema_drift::DriftDiagnostic {
    assert_eq!(notes.len(), 1, "{notes:?}");
    &notes[0]
}

#[test]
fn an_additive_change_of_an_external_overwrite_is_applied_and_noted() {
    let outcome = external_overwrite(&base(), &with_region(), &DriftPolicy::default());
    assert_eq!(outcome.result, Ok(()));
    assert!(outcome.refused.is_empty());
    let note = only_note(&outcome.applied);
    assert_eq!(note.code, crate::schema_drift::CODE_ADDITIVE);
    assert_eq!(note.field, "region");
    assert_eq!(note.outcome, "applied");
    assert_eq!(note.old_type, None);
    assert_eq!(note.new_type.as_deref(), Some("string"));
    // An additive change needs no record: the commit protocol's own rule carries it.
    assert!(outcome.store_unchanged(), "{:?}", outcome.added());
}

#[test]
fn an_additive_change_of_an_external_overwrite_is_refused_when_the_policy_says_so() {
    let refusing = policy(
        AdditivePolicy::Refuse,
        RemovalPolicy::Keep,
        WideningPolicy::Refuse,
    );
    let outcome = external_overwrite(&base(), &with_region(), &refusing);
    assert_eq!(
        outcome.result,
        Err(CommitError::SchemaDriftRefused(DriftClass::Additive))
    );
    assert!(outcome.applied.is_empty());
    let note = only_note(&outcome.refused);
    assert_eq!(note.code, crate::schema_drift::CODE_ADDITIVE);
    assert_eq!(note.field, "region");
    assert_eq!(note.outcome, "refused");
    assert!(outcome.store_unchanged());
}

#[test]
fn a_removed_field_of_an_external_overwrite_is_kept_and_carried_by_a_record() {
    let outcome = external_overwrite(&base(), &without_name(), &DriftPolicy::default());
    assert_eq!(outcome.result, Ok(()));
    assert!(outcome.refused.is_empty());
    let note = only_note(&outcome.applied);
    assert_eq!(note.code, crate::schema_drift::CODE_REMOVAL);
    assert_eq!(note.field, "name");
    assert_eq!(note.old_type.as_deref(), Some("string"));
    assert_eq!(note.new_type, None);
    let added = outcome.added();
    assert_eq!(added.len(), 1, "{added:?}");
    assert!(
        added[0].contains(".drift-from-") && added[0].ends_with(DriftClass::Removal.name()),
        "{added:?}"
    );
}

#[test]
fn a_removed_field_of_an_external_overwrite_is_refused_when_the_policy_says_so() {
    let refusing = policy(
        AdditivePolicy::Apply,
        RemovalPolicy::Refuse,
        WideningPolicy::Refuse,
    );
    let outcome = external_overwrite(&base(), &without_name(), &refusing);
    assert_eq!(
        outcome.result,
        Err(CommitError::SchemaDriftRefused(DriftClass::Removal))
    );
    assert!(outcome.applied.is_empty());
    let note = only_note(&outcome.refused);
    assert_eq!(note.code, crate::schema_drift::CODE_REMOVAL);
    assert_eq!(note.field, "name");
    assert!(outcome.store_unchanged());
}

#[test]
fn a_widening_of_an_external_overwrite_is_refused_by_default() {
    let outcome = external_overwrite(&base(), &score_as("string"), &DriftPolicy::default());
    assert_eq!(
        outcome.result,
        Err(CommitError::SchemaDriftRefused(DriftClass::Widening))
    );
    assert!(outcome.applied.is_empty());
    let note = only_note(&outcome.refused);
    assert_eq!(note.code, crate::schema_drift::CODE_WIDENING);
    assert_eq!(note.field, "score");
    assert_eq!(note.old_type.as_deref(), Some("integer"));
    assert_eq!(note.new_type.as_deref(), Some("string"));
    assert!(outcome.store_unchanged());
}

#[test]
fn a_widening_of_an_external_overwrite_is_applied_when_the_policy_says_so() {
    let outcome = external_overwrite(&base(), &score_as("string"), &permissive());
    assert_eq!(outcome.result, Ok(()));
    assert!(outcome.refused.is_empty());
    assert_eq!(
        only_note(&outcome.applied).code,
        crate::schema_drift::CODE_WIDENING
    );
    let added = outcome.added();
    assert_eq!(added.len(), 1, "{added:?}");
    assert!(added[0].ends_with(DriftClass::Widening.name()), "{added:?}");
}

#[test]
fn a_breaking_change_of_an_external_overwrite_is_refused_under_every_policy() {
    for policy in [DriftPolicy::default(), permissive()] {
        let outcome = external_overwrite(&base(), &score_as("boolean"), &policy);
        assert_eq!(
            outcome.result,
            Err(CommitError::SchemaDriftRefused(DriftClass::Breaking))
        );
        assert!(outcome.applied.is_empty());
        let note = only_note(&outcome.refused);
        assert_eq!(note.code, crate::schema_drift::CODE_BREAKING);
        assert_eq!(note.field, "score");
        assert_eq!(note.old_type.as_deref(), Some("integer"));
        assert_eq!(note.new_type.as_deref(), Some("boolean"));
        assert!(outcome.store_unchanged());
    }
}

#[test]
fn the_worst_class_of_several_changes_names_the_refusal() {
    // A removal and a widening at once: the default policy keeps the first and refuses the second.
    let both = document(
        json!({"id": {"type": "integer"}, "score": {"type": "string"}}),
        &["id"],
    );
    let outcome = external_overwrite(&base(), &both, &DriftPolicy::default());
    assert_eq!(
        outcome.result,
        Err(CommitError::SchemaDriftRefused(DriftClass::Widening))
    );
    assert_eq!(only_note(&outcome.refused).field, "score");
    assert_eq!(only_note(&outcome.applied).field, "name");
}

#[test]
fn a_primary_key_change_of_an_external_overwrite_is_breaking_even_though_the_schema_is_the_same() {
    let recorded = definition(&[&["id"]]);
    let now = definition(&[&["id"], &["region"]]);
    let outcome = run(
        true,
        WriteMode::Overwrite,
        &base(),
        &base(),
        &recorded,
        &now,
        &permissive(),
    );
    assert_eq!(
        outcome.result,
        Err(CommitError::SchemaDriftRefused(DriftClass::Breaking))
    );
    assert!(outcome.applied.is_empty());
    let note = only_note(&outcome.refused);
    assert_eq!(note.code, crate::schema_drift::CODE_BREAKING);
    assert_eq!(note.field, crate::schema_drift::KEY_FIELD);
    assert_eq!(note.old_type.as_deref(), Some("id"));
    assert_eq!(note.new_type.as_deref(), Some("id, region"));
    // The new definition is not recorded: the next run meets the same refusal.
    assert!(outcome.store_unchanged());
}

#[test]
fn an_unchanged_external_overwrite_stream_passes_and_notes_nothing() {
    let outcome = external_overwrite(&base(), &base(), &DriftPolicy::default());
    assert_eq!(outcome.result, Ok(()));
    assert!(outcome.applied.is_empty() && outcome.refused.is_empty());
    assert!(outcome.store_unchanged());
}

#[test]
fn an_object_view_overwrite_is_not_compared_whatever_the_change() {
    let refusing = policy(
        AdditivePolicy::Refuse,
        RemovalPolicy::Refuse,
        WideningPolicy::Refuse,
    );
    let changes = [
        with_region(),
        without_name(),
        score_as("string"),
        score_as("boolean"),
    ];
    for new in &changes {
        let outcome = object_overwrite(&base(), new, &refusing);
        assert_eq!(outcome.result, Ok(()), "{new}");
        assert!(
            outcome.applied.is_empty() && outcome.refused.is_empty(),
            "{new}"
        );
        assert!(outcome.store_unchanged(), "{new}");
    }
}

#[test]
fn an_object_view_overwrite_does_not_compare_the_primary_key() {
    let recorded = definition(&[&["id"]]);
    let now = definition(&[&["id"], &["region"]]);
    let outcome = run(
        false,
        WriteMode::Overwrite,
        &base(),
        &base(),
        &recorded,
        &now,
        &DriftPolicy::default(),
    );
    assert_eq!(outcome.result, Ok(()));
    assert!(outcome.applied.is_empty() && outcome.refused.is_empty());
}

#[test]
fn the_same_changes_of_an_object_view_are_compared_in_an_append_mode() {
    // The contrast that gives the test above its meaning: the harness does refuse an object view
    // where the check compares one.
    let key = definition(&[&["id"]]);
    let outcome = run(
        false,
        WriteMode::Append,
        &base(),
        &score_as("boolean"),
        &key,
        &key,
        &DriftPolicy::default(),
    );
    assert_eq!(
        outcome.result,
        Err(CommitError::SchemaDriftRefused(DriftClass::Breaking))
    );
}
