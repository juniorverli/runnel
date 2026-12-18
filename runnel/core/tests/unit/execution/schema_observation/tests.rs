use super::*;
#[test]
fn source_schema_observations_reject_invalid_persisted_counters() {
    for value in [
        serde_json::json!({"examined":1,"matching":2,"mismatching":0}),
        serde_json::json!({"examined":0,"matching":usize::MAX,"mismatching":1}),
    ] {
        assert!(serde_json::from_value::<SourceSchemaObservation>(value).is_err());
    }
    let value = SourceSchemaObservation {
        examined: 3,
        matching: 2,
        mismatching: 1,
    };
    assert_eq!(
        serde_json::from_value::<SourceSchemaObservation>(serde_json::to_value(value).unwrap())
            .unwrap(),
        value
    );
}

#[test]
fn a_validation_lists_the_twenty_fields_with_most_nulled_values_and_counts_the_rest() {
    let mut nulled = NulledValues::default();
    for number in 0..25_usize {
        // field 00 has 1 value, field 24 has 25: the five fields with fewest go to the rest.
        for _ in 0..=number {
            nulled.note_row(&[format!("field_{number:02}")]);
        }
    }
    let validation = SchemaValidation::of(
        Some(SourceSchemaObservation {
            examined: 10,
            matching: 7,
            mismatching: 3,
        }),
        Some(&nulled),
    );
    assert_eq!(validation.nulled_by_field.len(), MAX_NULLED_FIELDS_LISTED);
    assert!(!validation.nulled_by_field.contains_key("field_00"));
    assert_eq!(validation.nulled_by_field["field_24"], 25);
    assert_eq!(validation.nulled_in_other_fields, 1 + 2 + 3 + 4 + 5);
    assert_eq!(validation.nulled_values(), (1..=25).sum::<usize>());
    assert_eq!(validation.rows_with_nulled_values, (1..=25).sum::<usize>());
    assert_eq!(validation.invalid_records(), 325);
}

#[test]
fn a_row_counts_once_whatever_the_number_of_its_nulled_values() {
    let mut nulled = NulledValues::default();
    nulled.note_row(&[]);
    assert!(nulled.is_empty());
    nulled.note_row(&["a".to_owned(), "b".to_owned()]);
    nulled.note_row(&["a".to_owned()]);
    assert_eq!(nulled.rows, 2);
    assert_eq!(nulled.by_field["a"], 2);
    assert_eq!(nulled.by_field["b"], 1);
    let mut total = NulledValues::default();
    total.merge(&nulled);
    total.merge(&nulled);
    assert_eq!((total.rows, total.by_field["a"]), (4, 4));
}

#[test]
fn the_invalid_records_never_count_one_record_twice_and_a_snapshot_gives_its_difference() {
    let first = SchemaValidation::of(
        Some(SourceSchemaObservation {
            examined: 10,
            matching: 8,
            mismatching: 2,
        }),
        Some(&{
            let mut nulled = NulledValues::default();
            nulled.note_row(&["amount".to_owned()]);
            nulled.note_row(&["amount".to_owned()]);
            nulled
        }),
    );
    // Two records do not match and two had a value written as null: when they are the same two
    // records (a type the schema rejects), the larger number is the answer.
    assert_eq!(first.invalid_records(), 2);
    let second = SchemaValidation::of(
        Some(SourceSchemaObservation {
            examined: 25,
            matching: 20,
            mismatching: 5,
        }),
        None,
    );
    let unit = second.since(&first);
    assert_eq!(
        (unit.examined, unit.matching, unit.mismatching),
        (15, 12, 3)
    );
    assert_eq!(unit.rows_with_nulled_values, 0);
    assert_eq!(unit.nulled_values(), 0, "a snapshot never goes below zero");
}

#[test]
fn the_slot_keeps_the_latest_snapshot_and_forgets_it_when_a_run_begins() {
    let slot = SchemaValidationSlot::default();
    let copy = slot.clone();
    assert!(slot.last().is_empty());
    slot.publish(BTreeMap::from([(
        0,
        SchemaValidation::of(
            Some(SourceSchemaObservation {
                examined: 1,
                matching: 1,
                mismatching: 0,
            }),
            None,
        ),
    )]));
    assert_eq!(copy.last()[&0].examined, 1, "the clones of a plan share it");
    copy.begin();
    assert!(slot.last().is_empty());
}
