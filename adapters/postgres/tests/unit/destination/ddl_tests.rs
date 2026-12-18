use super::*;
use runnel_core::output_contract::CONTROL_COLUMNS;

fn column(name: &str, kind: ColumnKind, not_null: bool) -> Column {
    Column {
        name: name.to_owned(),
        kind,
        not_null,
    }
}

/// A table that has every column of `columns` as the schema declares it, with the payload and
/// the control columns.
fn table_of(columns: &[Column]) -> Existing {
    let mut existing = Existing::new();
    for column in columns {
        existing.insert(
            column.name.clone(),
            ExistingColumn {
                type_name: column.kind.sql(),
                not_null: column.not_null,
            },
        );
    }
    existing.insert(
        PAYLOAD_COLUMN.to_owned(),
        ExistingColumn {
            type_name: ColumnKind::Jsonb.sql(),
            not_null: false,
        },
    );
    for control in &CONTROL_COLUMNS {
        existing.insert(
            control.name.to_owned(),
            ExistingColumn {
                type_name: ColumnKind::of_contract(control).sql(),
                not_null: false,
            },
        );
    }
    existing
}

fn change(class: DriftClass, field: &str) -> Change {
    Change {
        class,
        field: field.to_owned(),
        old_type: None,
        new_type: None,
    }
}

#[test]
fn an_unchanged_table_needs_nothing() {
    let columns = [column("id", ColumnKind::BigInt, true)];
    assert_eq!(
        plan_evolution(table_of(&columns), &columns, &[]),
        Ok(Vec::new())
    );
}

#[test]
fn a_table_without_a_contract_column_is_refused() {
    let columns = [column("id", ColumnKind::BigInt, true)];
    for lacking in std::iter::once(PAYLOAD_COLUMN).chain(CONTROL_COLUMNS.iter().map(|c| c.name)) {
        let mut existing = table_of(&columns);
        existing.remove(lacking);
        assert_eq!(
            plan_evolution(existing, &columns, &[]),
            Err("schema_type_conflict"),
            "{lacking}"
        );
    }
}

#[test]
fn a_new_field_is_added_nullable() {
    let before = [column("id", ColumnKind::BigInt, true)];
    let after = [
        column("id", ColumnKind::BigInt, true),
        column("note", ColumnKind::Text, true),
    ];
    let steps = plan_evolution(table_of(&before), &after, &[]).unwrap();
    assert_eq!(
        steps,
        vec![Step::AddColumn(column("note", ColumnKind::Text, false))]
    );
}

#[test]
fn a_retyped_column_is_refused_unless_the_policy_approved_a_widening() {
    let before = [column("amount", ColumnKind::BigInt, false)];
    let after = [column("amount", ColumnKind::Numeric, false)];
    assert_eq!(
        plan_evolution(table_of(&before), &after, &[]),
        Err("schema_type_conflict")
    );
    // An approval of another field, or of another class, does not widen this one.
    for changes in [
        vec![change(DriftClass::Widening, "other")],
        vec![change(DriftClass::Removal, "amount")],
        vec![change(DriftClass::Breaking, "amount")],
    ] {
        assert_eq!(
            plan_evolution(table_of(&before), &after, &changes),
            Err("schema_type_conflict")
        );
    }
    let steps = plan_evolution(
        table_of(&before),
        &after,
        &[change(DriftClass::Widening, "amount")],
    )
    .unwrap();
    assert_eq!(
        steps,
        vec![Step::AlterType {
            name: "amount".to_owned(),
            kind: ColumnKind::Numeric
        }]
    );
}

#[test]
fn a_removed_nullable_column_stays_and_needs_nothing() {
    let before = [
        column("id", ColumnKind::BigInt, true),
        column("note", ColumnKind::Text, false),
    ];
    let after = [column("id", ColumnKind::BigInt, true)];
    assert_eq!(
        plan_evolution(table_of(&before), &after, &[]),
        Ok(Vec::new())
    );
}

#[test]
fn a_removed_not_null_column_is_relaxed_only_when_the_policy_approved_the_removal() {
    let before = [
        column("id", ColumnKind::BigInt, true),
        column("note", ColumnKind::Text, true),
    ];
    let after = [column("id", ColumnKind::BigInt, true)];
    assert_eq!(
        plan_evolution(table_of(&before), &after, &[]),
        Err("schema_column_unfillable")
    );
    let steps = plan_evolution(
        table_of(&before),
        &after,
        &[change(DriftClass::Removal, "note")],
    )
    .unwrap();
    assert_eq!(steps, vec![Step::DropNotNull("note".to_owned())]);
}

#[test]
fn a_relaxed_requirement_drops_not_null() {
    let before = [column("id", ColumnKind::BigInt, true)];
    let after = [column("id", ColumnKind::BigInt, false)];
    assert_eq!(
        plan_evolution(table_of(&before), &after, &[]),
        Ok(vec![Step::DropNotNull("id".to_owned())])
    );
}
