use super::*;
use serde_json::json;

fn document(properties: Value, required: &[&str]) -> Value {
    json!({
        "mapping_policy": "test-policy",
        "schema": {"type": "object", "properties": properties, "required": required}
    })
}

fn shape(properties: Value, required: &[&str]) -> Shape {
    shape_of(&document(properties, required)).expect("a shape")
}

fn only(changes: &[Change]) -> &Change {
    assert_eq!(changes.len(), 1, "{changes:?}");
    &changes[0]
}

#[test]
fn a_new_optional_field_is_additive() {
    let old = shape(json!({"id": {"type": "integer"}}), &["id"]);
    let new = shape(
        json!({"id": {"type": "integer"}, "note": {"type": "string"}}),
        &["id"],
    );
    let changes = classify(&old, &new);
    let change = only(&changes);
    assert_eq!(change.class, DriftClass::Additive);
    assert_eq!(change.field, "note");
    assert_eq!(change.old_type, None);
    assert_eq!(change.new_type.as_deref(), Some("string"));
}

#[test]
fn a_new_required_field_cannot_be_held_by_old_rows_and_is_breaking() {
    let old = shape(json!({"id": {"type": "integer"}}), &["id"]);
    let new = shape(
        json!({"id": {"type": "integer"}, "note": {"type": "string"}}),
        &["id", "note"],
    );
    assert_eq!(only(&classify(&old, &new)).class, DriftClass::Breaking);
}

#[test]
fn a_removed_field_is_a_removal() {
    let old = shape(
        json!({"id": {"type": "integer"}, "note": {"type": ["string", "null"]}}),
        &["id"],
    );
    let new = shape(json!({"id": {"type": "integer"}}), &["id"]);
    let changes = classify(&old, &new);
    let change = only(&changes);
    assert_eq!(change.class, DriftClass::Removal);
    assert_eq!(change.field, "note");
    assert_eq!(change.old_type.as_deref(), Some("string"));
    assert_eq!(change.new_type, None);
}

#[test]
fn types_that_hold_every_old_value_are_widenings() {
    let cases = [
        (json!({"type": "integer"}), json!({"type": "number"})),
        (json!({"type": "integer"}), json!({"type": "string"})),
        (json!({"type": "boolean"}), json!({"type": "string"})),
        (
            json!({"type": "string", "format": "date"}),
            json!({"type": "string", "format": "date-time"}),
        ),
        (
            json!({"type": "string", "format": "date-time"}),
            json!({"type": "string"}),
        ),
        (
            json!({"type": "integer"}),
            json!({"type": "number", "x-runnel-precision": 28, "x-runnel-scale": 4}),
        ),
        (
            json!({"type": "number", "x-runnel-precision": 10, "x-runnel-scale": 2}),
            json!({"type": "number", "x-runnel-precision": 12, "x-runnel-scale": 3}),
        ),
    ];
    for (before, after) in cases {
        let old = shape(json!({"v": before.clone()}), &["v"]);
        let new = shape(json!({"v": after.clone()}), &["v"]);
        let changes = classify(&old, &new);
        assert_eq!(
            only(&changes).class,
            DriftClass::Widening,
            "{before} to {after}"
        );
    }
}

#[test]
fn r14_structured_values_to_string_are_breaking_even_when_widening_is_enabled() {
    let text = shape(json!({"v": {"type": "string"}}), &["v"]);
    for kind in ["object", "array"] {
        let old = shape(json!({"v": {"type": kind}}), &["v"]);
        let policy = DriftPolicy {
            widening: WideningPolicy::Apply,
            ..DriftPolicy::default()
        };
        let decision = decide(classify(&old, &text), &policy);
        assert!(
            decision.applied.is_empty(),
            "{kind} to string: {decision:?}"
        );
        assert_eq!(only(&decision.refused).class, DriftClass::Breaking);
    }
}

#[test]
fn types_that_lose_something_are_breaking() {
    let cases = [
        (json!({"type": "string"}), json!({"type": "integer"})),
        (json!({"type": "number"}), json!({"type": "integer"})),
        (json!({"type": "boolean"}), json!({"type": "integer"})),
        (
            json!({"type": "number"}),
            json!({"type": "number", "x-runnel-precision": 10, "x-runnel-scale": 2}),
        ),
        (
            json!({"type": "integer"}),
            json!({"type": "number", "x-runnel-precision": 10, "x-runnel-scale": 2}),
        ),
        (
            json!({"type": "number", "x-runnel-precision": 12, "x-runnel-scale": 3}),
            json!({"type": "number", "x-runnel-precision": 10, "x-runnel-scale": 2}),
        ),
        (
            json!({"type": "string"}),
            json!({"type": "string", "format": "date-time"}),
        ),
        (json!({"type": "string"}), json!({"type": "object"})),
        (
            json!({"type": "string", "format": "date-time"}),
            json!({"type": "string", "format": "date"}),
        ),
    ];
    for (before, after) in cases {
        let old = shape(json!({"v": before.clone()}), &["v"]);
        let new = shape(json!({"v": after.clone()}), &["v"]);
        let changes = classify(&old, &new);
        assert_eq!(
            only(&changes).class,
            DriftClass::Breaking,
            "{before} to {after}"
        );
    }
}

#[test]
fn nullability_relaxing_is_a_widening_and_tightening_is_breaking() {
    let required = shape(json!({"v": {"type": "integer"}}), &["v"]);
    let optional = shape(json!({"v": {"type": "integer"}}), &[]);
    let relaxed = classify(&required, &optional);
    assert_eq!(only(&relaxed).class, DriftClass::Widening);
    assert_eq!(only(&relaxed).old_type.as_deref(), Some("integer not null"));
    let tightened = classify(&optional, &required);
    assert_eq!(only(&tightened).class, DriftClass::Breaking);
}

#[test]
fn a_nullable_union_spelling_is_the_same_column_as_an_optional_field() {
    let union = shape(json!({"v": {"type": ["integer", "null"]}}), &["v"]);
    let optional = shape(json!({"v": {"type": "integer"}}), &[]);
    assert!(classify(&union, &optional).is_empty());
}

#[test]
fn an_unchanged_schema_has_no_changes_and_nested_structure_is_not_a_column() {
    let old = shape(
        json!({"id": {"type": "integer"}, "meta": {"type": "object", "properties": {"a": {"type": "string"}}}}),
        &["id"],
    );
    let new = shape(
        json!({"id": {"type": "integer"}, "meta": {"type": "object", "properties": {"b": {"type": "integer"}}}}),
        &["id"],
    );
    assert!(classify(&old, &new).is_empty());
}

#[test]
fn several_changes_are_reported_in_field_order_with_their_classes() {
    let old = shape(
        json!({"a": {"type": "integer"}, "b": {"type": "string"}, "c": {"type": "boolean"}}),
        &[],
    );
    let new = shape(
        json!({"a": {"type": "number"}, "b": {"type": "integer"}, "d": {"type": "string"}}),
        &[],
    );
    let changes = classify(&old, &new);
    let summary = changes
        .iter()
        .map(|change| (change.field.as_str(), change.class))
        .collect::<Vec<_>>();
    assert_eq!(
        summary,
        vec![
            ("a", DriftClass::Widening),
            ("b", DriftClass::Breaking),
            ("c", DriftClass::Removal),
            ("d", DriftClass::Additive),
        ]
    );
    assert_eq!(
        classes(&changes),
        vec![
            DriftClass::Additive,
            DriftClass::Removal,
            DriftClass::Widening,
            DriftClass::Breaking
        ]
    );
}

#[test]
fn the_shape_reads_every_document_form_and_follows_references() {
    let wrapped = json!({
        "mapping_policy": "p",
        "stream_write_mode": "append",
        "base_output": document(json!({"id": {"type": "integer"}}), &["id"]),
    });
    assert!(shape_of(&wrapped).unwrap().fields.contains_key("id"));
    let raw = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    assert!(shape_of(&raw).unwrap().fields.contains_key("id"));
    let referenced = document(json!({"when": {"$ref": "#/$defs/stamp"}}), &["when"]);
    let mut referenced = referenced;
    referenced["schema"]["$defs"] = json!({"stamp": {"type": "string", "format": "date-time"}});
    assert_eq!(
        shape_of(&referenced).unwrap().fields["when"].kind,
        FieldKind::DateTime
    );
    assert!(shape_of(&json!({"nothing": true})).is_none());
}

#[test]
fn only_a_change_of_columns_is_judged() {
    let old = document(json!({"id": {"type": "integer"}}), &["id"]);
    let new = document(
        json!({"id": {"type": "integer"}, "note": {"type": "string"}}),
        &["id"],
    );
    assert!(columns_differ_only(&old, &new));
    let mut other_policy = new.clone();
    other_policy["mapping_policy"] = json!("another");
    assert!(!columns_differ_only(&old, &other_policy));
    let mut constraint = new.clone();
    constraint["schema"]["additionalProperties"] = json!(false);
    assert!(!columns_differ_only(&old, &constraint));
    let mut constrained_column = document(
        json!({"id": {"type": "integer", "minimum": 1}, "note": {"type": "string"}}),
        &["id"],
    );
    assert!(!columns_differ_only(&old, &constrained_column));
    constrained_column["schema"]["properties"]["id"] = json!({"type": "integer"});
    assert!(columns_differ_only(&old, &constrained_column));
}

#[test]
fn the_default_policy_applies_additive_and_removal_and_refuses_widening() {
    let policy = DriftPolicy::default();
    assert!(policy.applies(DriftClass::Additive));
    assert!(policy.applies(DriftClass::Removal));
    assert!(!policy.applies(DriftClass::Widening));
    assert!(!policy.applies(DriftClass::Breaking));
}

#[test]
fn a_breaking_change_is_refused_under_every_policy() {
    let all_apply = DriftPolicy::overlay(
        DriftPolicy::default(),
        &json!({"additive": "apply", "removal": "keep", "widening": "apply"}),
    )
    .unwrap();
    assert!(!all_apply.applies(DriftClass::Breaking));
    let change = Change {
        class: DriftClass::Breaking,
        field: "v".into(),
        old_type: Some("string".into()),
        new_type: Some("integer".into()),
    };
    let decision = decide(vec![change], &all_apply);
    assert!(decision.applied.is_empty());
    assert_eq!(decision.refused.len(), 1);
}

#[test]
fn a_policy_value_is_read_over_the_pipeline_policy() {
    let pipeline = DriftPolicy::overlay(
        DriftPolicy::default(),
        &json!({"widening": "apply", "additive": "refuse"}),
    )
    .unwrap();
    assert_eq!(pipeline.widening, WideningPolicy::Apply);
    assert_eq!(pipeline.additive, AdditivePolicy::Refuse);
    let stream = DriftPolicy::overlay(pipeline, &json!({"additive": "apply"})).unwrap();
    assert_eq!(stream.additive, AdditivePolicy::Apply);
    assert_eq!(stream.widening, WideningPolicy::Apply);
}

#[test]
fn a_policy_with_an_unknown_key_or_value_is_refused() {
    for value in [
        json!({"breaking": "apply"}),
        json!({"additive": "maybe"}),
        json!({"removal": "apply"}),
        json!({"widening": 1}),
        json!("apply"),
    ] {
        assert!(
            DriftPolicy::overlay(DriftPolicy::default(), &value).is_err(),
            "{value}"
        );
    }
}

#[test]
fn each_class_has_its_own_code_and_a_diagnostic_that_names_the_field_and_both_types() {
    let codes = DriftClass::ALL.map(DriftClass::code);
    assert_eq!(
        codes,
        [
            "RNL-SCHEMA-DRIFT-ADDITIVE",
            "RNL-SCHEMA-DRIFT-REMOVAL",
            "RNL-SCHEMA-DRIFT-WIDENING",
            "RNL-SCHEMA-DRIFT-BREAKING"
        ]
    );
    let change = Change {
        class: DriftClass::Breaking,
        field: "amount".into(),
        old_type: Some("string".into()),
        new_type: Some("integer".into()),
    };
    let diagnostic = change.diagnostic("orders", "refused");
    assert_eq!(diagnostic.code, "RNL-SCHEMA-DRIFT-BREAKING");
    for part in [
        "orders",
        "amount",
        "string",
        "integer",
        "Nothing was written",
    ] {
        assert!(diagnostic.message.contains(part), "{}", diagnostic.message);
    }
    assert!(diagnostic.action.contains("runnel state reset"));
    assert!(diagnostic.action.contains("new stream name"));
}

#[test]
fn noted_decisions_are_taken_once_and_in_two_lists() {
    let _ = take_applied();
    let _ = take_refused();
    let decision = decide(
        vec![
            Change {
                class: DriftClass::Additive,
                field: "n".into(),
                old_type: None,
                new_type: Some("string".into()),
            },
            Change {
                class: DriftClass::Widening,
                field: "w".into(),
                old_type: Some("integer".into()),
                new_type: Some("number".into()),
            },
        ],
        &DriftPolicy::default(),
    );
    note("orders", &decision);
    assert_eq!(take_applied().len(), 1);
    let refused = take_refused();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].code, "RNL-SCHEMA-DRIFT-WIDENING");
    assert!(take_applied().is_empty() && take_refused().is_empty());
}

#[test]
fn a_definition_change_is_breaking_and_names_what_changed() {
    let change = definition_change("cursor");
    assert_eq!(change.class, DriftClass::Breaking);
    let diagnostic = change.diagnostic("orders", "refused");
    assert!(diagnostic.message.contains("cursor"));
}

fn definition(key: &[&[&str]], field: Option<&str>, kind: Option<&str>) -> StreamDefinition {
    StreamDefinition {
        primary_key: key
            .iter()
            .map(|path| path.iter().map(|part| (*part).to_owned()).collect())
            .collect(),
        cursor_field: field.map(str::to_owned),
        cursor_kind: kind.map(str::to_owned),
    }
}

#[test]
fn a_definition_is_described_the_way_an_operator_writes_it() {
    let both = definition(
        &[&["tenant"], &["id"]],
        Some("updated_at"),
        Some("datetime"),
    );
    assert_eq!(both.describe_key(), "tenant, id");
    assert_eq!(both.describe_cursor(), "updated_at (datetime)");
    let nested = definition(&[&["address", "zip"]], None, Some("sync_token"));
    assert_eq!(nested.describe_key(), "address.zip");
    assert_eq!(nested.describe_cursor(), "a sync_token cursor");
    let none = definition(&[], None, None);
    assert_eq!(none.describe_key(), "none");
    assert_eq!(none.describe_cursor(), "none");
}

#[test]
fn a_key_change_is_breaking_and_names_both_keys_where_the_key_matters() {
    let old = definition(&[&["id"]], Some("updated_at"), Some("datetime"));
    let new = definition(
        &[&["id"], &["region"]],
        Some("updated_at"),
        Some("datetime"),
    );
    let changes = compare_definitions(&old, &new, true);
    let change = only(&changes);
    assert_eq!(change.class, DriftClass::Breaking);
    assert_eq!(change.field, KEY_FIELD);
    assert_eq!(change.old_type.as_deref(), Some("id"));
    assert_eq!(change.new_type.as_deref(), Some("id, region"));
    let diagnostic = change.diagnostic("[null,\"items\"]", "refused");
    assert!(
        diagnostic
            .message
            .contains("the primary key changed from id to id, region"),
        "{}",
        diagnostic.message
    );
    assert!(diagnostic.message.contains("Nothing was written"));
    assert!(diagnostic.action.contains("runnel state reset"));
    // Where the key decides nothing that is stored, it is not a change.
    assert!(compare_definitions(&old, &new, false).is_empty());
}

#[test]
fn a_cursor_change_names_the_old_and_the_new_field_and_kind() {
    let old = definition(&[&["id"]], Some("updated_at"), Some("datetime"));
    let new = definition(&[&["id"]], Some("seq"), Some("incrementing"));
    let changes = compare_definitions(&old, &new, false);
    let change = only(&changes);
    assert_eq!(change.field, CURSOR_FIELD);
    assert_eq!(change.old_type.as_deref(), Some("updated_at (datetime)"));
    assert_eq!(change.new_type.as_deref(), Some("seq (incrementing)"));
    let diagnostic = change.diagnostic("s", "refused");
    assert!(
        diagnostic
            .message
            .contains("the cursor changed from updated_at (datetime) to seq (incrementing)"),
        "{}",
        diagnostic.message
    );
}

#[test]
fn r14_a_streaming_position_field_is_part_of_the_cursor_definition() {
    let named = definition(&[], Some("seq"), Some("sync_token"));
    let other = definition(&[], Some("other_seq"), Some("sync_token"));
    let changes = compare_definitions(&named, &other, false);
    let change = only(&changes);
    assert_eq!(change.old_type.as_deref(), Some("seq (sync_token)"));
    assert_eq!(change.new_type.as_deref(), Some("other_seq (sync_token)"));
    // A definition recorded before the field was named has the kind alone: it still loads and
    // it is not a change when the same kind of cursor now names its field.
    let recorded_before = definition(&[], None, Some("sync_token"));
    assert!(compare_definitions(&recorded_before, &named, false).is_empty());
    let json = r#"{"primary_key":[],"cursor_field":null,"cursor_kind":"sync_token"}"#;
    assert_eq!(
        serde_json::from_str::<StreamDefinition>(json).unwrap(),
        recorded_before
    );
}

#[test]
fn an_equal_definition_is_no_change() {
    let same = definition(&[&["id"]], Some("updated_at"), Some("datetime"));
    assert!(compare_definitions(&same, &same.clone(), true).is_empty());
}

#[test]
fn an_integer_that_becomes_a_number_does_not_claim_to_lose_nothing() {
    let old = shape(json!({"id": {"type": "integer"}}), &["id"]);
    let new = shape(json!({"id": {"type": "number"}}), &["id"]);
    let changes = classify(&old, &new);
    let change = only(&changes);
    assert_eq!(change.class, DriftClass::Widening);
    for outcome in ["refused", "applied"] {
        let diagnostic = change.diagnostic("orders", outcome);
        assert!(
            diagnostic.message.contains("2^53"),
            "{}",
            diagnostic.message
        );
        assert!(
            !diagnostic.message.contains("loses nothing"),
            "{}",
            diagnostic.message
        );
    }
    // A widening that is exact still says so.
    let old = shape(
        json!({"day": {"type": "string", "format": "date"}}),
        &["day"],
    );
    let new = shape(
        json!({"day": {"type": "string", "format": "date-time"}}),
        &["day"],
    );
    let changes = classify(&old, &new);
    let message = only(&changes).diagnostic("orders", "refused").message;
    assert!(message.contains("loses nothing"), "{message}");
}

#[test]
fn the_default_policy_of_a_destination_is_the_nearest_one_it_honours() {
    // A destination that lists every value keeps the engine default.
    let everything = json!({
        "additive": ["apply", "refuse"], "removal": ["keep", "refuse"], "widening": ["refuse", "apply"]
    });
    assert_eq!(DriftPolicy::within(&everything), DriftPolicy::default());
    // A destination that only refuses a removal does not keep the column by default.
    let refuses = json!({
        "additive": ["apply", "refuse"], "removal": ["refuse"], "widening": ["refuse"]
    });
    let policy = DriftPolicy::within(&refuses);
    assert_eq!(policy.removal, RemovalPolicy::Refuse);
    assert_eq!(policy.additive, AdditivePolicy::Apply);
    // A destination that lists nothing for a class refuses it.
    let additive_only = json!({"additive": ["apply"], "removal": [], "widening": []});
    let policy = DriftPolicy::within(&additive_only);
    assert_eq!(policy.removal, RemovalPolicy::Refuse);
    assert_eq!(policy.widening, WideningPolicy::Refuse);
    assert_eq!(policy.additive, AdditivePolicy::Apply);
}

#[test]
fn undeclared_is_ignored_by_default_and_read_over_the_pipeline_policy() {
    assert_eq!(
        DriftPolicy::default().undeclared,
        UndeclaredPolicy::Ignore,
        "a pipeline that says nothing behaves as before the key existed"
    );
    let pipeline =
        DriftPolicy::overlay(DriftPolicy::default(), &json!({"undeclared": "warn"})).unwrap();
    assert_eq!(pipeline.undeclared, UndeclaredPolicy::Warn);
    // A key the stream leaves out takes the pipeline's value, and the three classes are untouched.
    let stream = DriftPolicy::overlay(pipeline, &json!({"widening": "apply"})).unwrap();
    assert_eq!(stream.undeclared, UndeclaredPolicy::Warn);
    let strict = DriftPolicy::overlay(pipeline, &json!({"undeclared": "refuse"})).unwrap();
    assert_eq!(strict.undeclared, UndeclaredPolicy::Refuse);
    assert_eq!(strict.additive, DriftPolicy::default().additive);
    for value in UNDECLARED_VALUES {
        assert!(
            DriftPolicy::overlay(DriftPolicy::default(), &json!({"undeclared": value})).is_ok()
        );
    }
    for value in [json!({"undeclared": "apply"}), json!({"undeclared": true})] {
        assert!(
            DriftPolicy::overlay(DriftPolicy::default(), &value).is_err(),
            "{value}"
        );
    }
}

#[test]
fn undeclared_is_no_class_of_change() {
    assert_eq!(DriftClass::ALL.len(), 4);
    let refusing = DriftPolicy {
        undeclared: UndeclaredPolicy::Refuse,
        ..DriftPolicy::default()
    };
    assert!(refusing.applies(DriftClass::Additive));
    assert!(!refusing.applies(DriftClass::Breaking));
}

#[test]
fn undeclared_fields_keep_names_only_bounded_and_point_at_the_first_one() {
    let mut fields = UndeclaredFields::default();
    assert!(fields.is_empty());
    assert!(
        fields
            .diagnostic("orders", UndeclaredPolicy::Refuse)
            .is_none()
    );
    fields.observe(7, ["zeta", "alpha"]);
    fields.observe(9, ["alpha"]);
    fields.observe(10, []);
    assert!(!fields.is_empty());
    assert_eq!(fields.first(), Some((7, "zeta")));
    assert_eq!(fields.names().collect::<Vec<_>>(), ["alpha", "zeta"]);
    // `ignore` reports nothing; `warn` reports and `refuse` reports as refused.
    assert!(
        fields
            .diagnostic("orders", UndeclaredPolicy::Ignore)
            .is_none()
    );
    let warning = fields.diagnostic("orders", UndeclaredPolicy::Warn).unwrap();
    assert_eq!(warning.code, CODE_UNDECLARED);
    assert_eq!(warning.outcome, "reported");
    assert_eq!(warning.field, "alpha, zeta");
    assert!(warning.action.is_empty());
    let refusal = fields
        .diagnostic("orders", UndeclaredPolicy::Refuse)
        .unwrap();
    assert_eq!(refusal.outcome, "refused");
    assert!(!refusal.action.is_empty());
    assert!(refusal.message.contains("cursor did not move"));
}

#[test]
fn undeclared_names_are_capped_and_clipped() {
    let mut fields = UndeclaredFields::default();
    let long = "é".repeat(200);
    fields.observe(0, [long.as_str()]);
    let clipped = fields.names().next().unwrap();
    assert!(clipped.len() <= UNDECLARED_NAME_BYTES);
    assert!(long.starts_with(clipped), "cut on a character boundary");
    let names: Vec<String> = (0..UNDECLARED_NAMES_LISTED + 5)
        .map(|index| format!("field_{index:03}"))
        .collect();
    fields.observe(1, names.iter().map(String::as_str));
    assert_eq!(fields.names().count(), UNDECLARED_NAMES_LISTED);
    let warning = fields.diagnostic("orders", UndeclaredPolicy::Warn).unwrap();
    assert!(warning.message.contains("more occurrences of other names"));
}

#[test]
fn a_reported_undeclared_field_is_noted_for_the_tool_that_started_the_run() {
    let _ = take_undeclared();
    let _ = take_refused();
    let mut fields = UndeclaredFields::default();
    fields.observe(0, ["extra"]);
    assert!(!note_undeclared(
        "orders",
        UndeclaredPolicy::Ignore,
        &fields
    ));
    assert!(take_undeclared().is_empty());
    assert!(!note_undeclared("orders", UndeclaredPolicy::Warn, &fields));
    let reported = take_undeclared();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].outcome, "reported");
    assert!(take_refused().is_empty());
    assert!(note_undeclared("orders", UndeclaredPolicy::Refuse, &fields));
    assert_eq!(take_undeclared()[0].outcome, "refused");
    let refused = take_refused();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].code, CODE_UNDECLARED);
}
