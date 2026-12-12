use super::*;
use crate::commit::tests::*;
use crate::mapping::Mapper;
use serde_json::json;

const T: std::time::Duration = std::time::Duration::from_secs(1);

fn mapper(properties: Value) -> Mapper {
    Mapper::compile_with_metadata(
        &json!({"type":"object","required":["id"],"properties":properties}),
        "avro",
    )
    .unwrap()
}

fn recorded(store: &mut MemoryStore, mapper: &Mapper) -> OutputIdentity {
    let identity = mapper.identity();
    record_output_schema(store, "conn", &identity, mapper.identity_document(), T).unwrap();
    identity
}

#[test]
fn persisted_schema_documents_keep_exact_numeric_constraints() {
    let mut store = MemoryStore::default();
    let mapper = mapper(json!({"id":{"type":"integer","minimum":9007199254740993_u64}}));
    let identity = recorded(&mut store, &mapper);
    let stored = read_schema_document(&mut store, "conn", &identity.schema, T)
        .unwrap()
        .unwrap();
    assert_eq!(&stored, mapper.identity_document());
    record_output_schema(&mut store, "conn", &identity, &stored, T).unwrap();
}

#[test]
fn legacy_output_remains_readable_and_cannot_append_into_lossless_policy() {
    use crate::commit::*;
    let mut store = MemoryStore::default();
    let current = mapper(json!({"id":{"type":"integer","minimum":9007199254740993_u64}}));
    let mut legacy_document = current.identity_document().clone();
    legacy_document["mapping_policy"] = json!(
        "runnel-output-mapping-v6:declared-complex-properties-rfc8785-json-strings;nullable-scalar-unions-typed;declared-date-time-properties-use-logical-types;nullable-generation-id;metadata-timestamps-use-logical-types;airbyte-direct-mixed-metadata-column-names;unmapped-top-level-properties-rfc8785-json-in-_runnel_data_json"
    );
    let legacy = OutputIdentity {
        schema: crate::mapping::schema_document_identity(&legacy_document).unwrap(),
        format: current.identity().format,
    };
    record_output_schema(&mut store, "conn", &legacy, &legacy_document, T).unwrap();
    let old = read_schema_document(&mut store, "conn", &legacy.schema, T)
        .unwrap()
        .unwrap();
    assert_eq!(
        crate::mapping::schema_document_identity(&old),
        Some(legacy.schema.clone())
    );
    let current = recorded(&mut store, &current);
    assert!(!evolution_allowed(&mut store, "conn", &legacy, &current, T).unwrap());
    let mut first = incremental_prepared(
        "r1",
        "staging/conn/r1/attempt/part-0.avro",
        Some(checkpoint("cursor")),
        None,
        1,
    );
    first.identity = legacy.clone();
    commit_for_test(&mut store, first, T).unwrap();
    let (_, fence) = claim_run(
        &mut store,
        "conn",
        "r2",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    let mut next = incremental_prepared(
        "r2",
        "staging/conn/r2/attempt/part-0.avro",
        Some(checkpoint("cursor")),
        None,
        1,
    );
    next.identity = current;
    next.evolves_from = Some(legacy);
    assert_eq!(
        commit_checkpoint(&mut store, next, "owner", fence, &now, &|| Some(T), T),
        Err(CommitError::AppendIdentityMismatch)
    );
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(pointer.streams["items"].objects.len(), 1);
}

#[test]
fn a_new_optional_column_continues_the_view_and_any_other_change_does_not() {
    let mut store = MemoryStore::default();
    let base = recorded(&mut store, &mapper(json!({"id":{"type":"integer"}})));
    let added = recorded(
        &mut store,
        &mapper(json!({"id":{"type":"integer"},"note":{"type":"string"}})),
    );
    assert!(evolution_allowed(&mut store, "conn", &base, &added, T).unwrap());
    // Going back drops a column: not additive.
    assert!(!evolution_allowed(&mut store, "conn", &added, &base, T).unwrap());
    // A changed type, or a new required column.
    let retyped = recorded(&mut store, &mapper(json!({"id":{"type":"string"}})));
    assert!(!evolution_allowed(&mut store, "conn", &base, &retyped, T).unwrap());
    let required = Mapper::compile_with_metadata(
        &json!({"type":"object","required":["id","note"],"properties":{"id":{"type":"integer"},"note":{"type":"string"}}}),
        "avro",
    )
    .unwrap();
    let required = recorded(&mut store, &required);
    assert!(!evolution_allowed(&mut store, "conn", &base, &required, T).unwrap());
    // Another format.
    let parquet = Mapper::compile_with_metadata(
        &json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"note":{"type":"string"}}}),
        "parquet",
    )
    .unwrap();
    let parquet = recorded(&mut store, &parquet);
    assert!(!evolution_allowed(&mut store, "conn", &base, &parquet, T).unwrap());
    // `required` in another order, or only annotations changed: the same columns.
    let schema = |required: serde_json::Value, id: serde_json::Value| {
        Mapper::compile_with_metadata(
            &json!({"type":"object","required":required,"properties":{"id":id,"title":{"type":"string"}}}),
            "avro",
        )
        .unwrap()
    };
    let ordered = recorded(
        &mut store,
        &schema(json!(["id", "title"]), json!({"type":"integer"})),
    );
    let reordered = recorded(
        &mut store,
        &schema(
            json!(["title", "id"]),
            json!({"type":"integer","description":"The record's key."}),
        ),
    );
    assert!(evolution_allowed(&mut store, "conn", &ordered, &reordered, T).unwrap());
    // A property named like an annotation is still a column.
    let without_title = recorded(
        &mut store,
        &Mapper::compile_with_metadata(
            &json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}),
            "avro",
        )
        .unwrap(),
    );
    assert!(!evolution_allowed(&mut store, "conn", &ordered, &without_title, T).unwrap());
}

#[test]
fn an_unrecorded_or_tampered_schema_keeps_the_view_strict() {
    let mut store = MemoryStore::default();
    let old = mapper(json!({"id":{"type":"integer"}}));
    let new = recorded(
        &mut store,
        &mapper(json!({"id":{"type":"integer"},"note":{"type":"string"}})),
    );
    // The earlier schema was never recorded (a connection from before this change).
    assert!(!evolution_allowed(&mut store, "conn", &old.identity(), &new, T).unwrap());
    // A document whose content does not hash to its name is refused.
    let path = format!("connections/conn/schemas/{}.json", old.identity().schema);
    store
        .create_immutable(&path, br#"{"schema":{}}"#.to_vec(), T)
        .unwrap();
    assert!(!evolution_allowed(&mut store, "conn", &old.identity(), &new, T).unwrap());
    // A document that does not hash to the identity is not recorded.
    assert!(record_output_schema(&mut store, "conn", &new, &json!({"schema":{}}), T).is_err());
}

#[test]
fn a_checkpoint_continues_an_evolved_view_and_a_callers_own_claim_is_ignored() {
    use crate::commit::*;
    let mut store = MemoryStore::default();
    let base = recorded(&mut store, &mapper(json!({"id":{"type":"integer"}})));
    let added = recorded(
        &mut store,
        &mapper(json!({"id":{"type":"integer"},"note":{"type":"string"}})),
    );
    let retyped = recorded(&mut store, &mapper(json!({"id":{"type":"string"}})));
    // A view written under the base schema.
    let mut first = incremental_prepared(
        "r1",
        "staging/conn/r1/attempt/part-0.avro",
        Some(checkpoint("cursor")),
        None,
        1,
    );
    first.identity = base.clone();
    commit_for_test(&mut store, first, T).unwrap();
    // The next run, with one optional column more, checkpoints into the same view.
    let (_, fence) = claim_run(
        &mut store,
        "conn",
        "r2",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    let mut next = incremental_prepared(
        "r2",
        "staging/conn/r2/attempt/part-0.avro",
        Some(checkpoint("cursor")),
        None,
        1,
    );
    next.identity = added.clone();
    commit_checkpoint(&mut store, next, "owner", fence, &now, &|| Some(T), T)
        .unwrap()
        .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(pointer.streams["items"].identity, added);
    assert_eq!(pointer.streams["items"].objects.len(), 2);
    // A retyped schema claiming to evolve from the view is still refused.
    let mut forged = incremental_prepared(
        "r2",
        "staging/conn/r2/attempt/part-1.avro",
        Some(checkpoint("cursor")),
        None,
        1,
    );
    forged.identity = retyped;
    forged.evolves_from = Some(added);
    assert_eq!(
        commit_checkpoint(&mut store, forged, "owner", fence, &now, &|| Some(T), T),
        Err(CommitError::AppendIdentityMismatch)
    );
}

#[test]
fn tuning_transition_preserves_the_view_only_in_the_proven_direction() {
    let mut store = MemoryStore::default();
    let base = mapper(json!({"id":{"type":"integer"}}));
    let composed = |digest| {
        base.clone()
            .with_partition_composition(&json!({
                "policy": "partition-scope-composition-v3",
                "declarations_sha256": digest
            }))
            .unwrap()
    };
    let old = recorded(&mut store, &composed("legacy-scope"));
    let new = recorded(&mut store, &composed("tuning-independent-scope"));
    let different = recorded(&mut store, &composed("different-source-scope"));
    assert!(!evolution_allowed(&mut store, "conn", &old, &new, T).unwrap());
    record_scope_tuning_transition(&mut store, "conn", &old, &new, T).unwrap();
    assert!(evolution_allowed(&mut store, "conn", &old, &new, T).unwrap());
    assert!(!evolution_allowed(&mut store, "conn", &new, &old, T).unwrap());
    assert!(!evolution_allowed(&mut store, "conn", &different, &new, T).unwrap());
}
