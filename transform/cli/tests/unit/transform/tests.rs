//! Offline tests of the transform stage over PokeAPI-shaped records: a nested `abilities` array for
//! the UNNEST example and a nested `types` array for the JSON-function example.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use super::{LIMITS, TargetKind, run_outputs_with_limits};

/// The Iceberg stage: the destination tables carry field IDs, which these tests check.
fn run_outputs(
    outputs: &BTreeMap<String, String>,
    inputs: &BTreeMap<String, Vec<RecordBatch>>,
    targets: &BTreeMap<String, SchemaRef>,
) -> Result<BTreeMap<String, Vec<RecordBatch>>, Diagnostic> {
    super::run_outputs(outputs, inputs, targets, TargetKind::Iceberg)
}

use runnel_core::Diagnostic;
use runnel_transform::{Limits, TransformError};

/// Relation names that both products take: a lower-case identifier of letters, digits and underscores.
const ACCEPTED_NAMES: &[&str] = &["a", "_", "__", "_9", "survey_readings", "a1b2", "x_1_y"];
/// Names that neither product takes.
const REFUSED_NAMES: &[&str] = &[
    "", "A", "Surveys", "1a", "-", "a-b", "a b", "a.b", "a/b", " a", "a\n", "é",
];

/// Whether Runnel Transform takes `name` as an input relation. Only its request check refuses a name, so a name that
/// passes it runs the query, which reads no relation and completes.
fn transform_takes_relation(name: &str) -> bool {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let inputs = BTreeMap::from([(name.to_owned(), vec![RecordBatch::new_empty(schema)])]);
    match runnel_transform::run(&inputs, &[("out", "SELECT 1 AS v")], &LIMITS) {
        Ok(_) => true,
        Err(TransformError::InvalidRequest { message })
            if message.contains("lower-case identifier") =>
        {
            false
        }
        Err(error) => panic!("runnel-transform refused {name:?} for another reason: {error:?}"),
    }
}

/// Whether the core takes `name` as a stream name. A stream name becomes the relation that a transform's SQL
/// reads, so the core checks it as an identifier. Only the stream-name diagnostic refuses the name.
fn core_takes_stream_name(name: &str) -> bool {
    let block = serde_json::json!({"outputs": {"out": {"sql": "out.sql", "primary_key": ["v"]}}});
    let pipeline = serde_json::json!({"streams": [{"name": name}]});
    match runnel_core::transform::parse(&block, &pipeline) {
        Ok(_) => true,
        Err(diagnostics) => !diagnostics
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-TRANSFORM-INPUT-NAME-INVALID"),
    }
}

/// Runnel Transform and the core's check of a transform stage agree on relation names: both take a lower-case identifier. The core
/// also caps a name at 64 bytes, so every name the core takes, Runnel Transform takes too.
#[test]
fn transform_and_the_core_agree_on_relation_names() {
    for name in ACCEPTED_NAMES {
        assert!(
            transform_takes_relation(name) && core_takes_stream_name(name),
            "{name:?} is a relation name for both products"
        );
    }
    for name in REFUSED_NAMES {
        assert!(
            !transform_takes_relation(name) && !core_takes_stream_name(name),
            "{name:?} is not a relation name for either product"
        );
    }
    let longest = "a".repeat(64);
    assert!(
        transform_takes_relation(&longest) && core_takes_stream_name(&longest),
        "64 bytes is the core's limit, and Runnel Transform takes it"
    );
    let too_long = "a".repeat(65);
    assert!(
        transform_takes_relation(&too_long) && !core_takes_stream_name(&too_long),
        "the core refuses 65 bytes, and Runnel Transform has no length limit"
    );
}

const ABILITIES_SQL: &str = include_str!("../../fixtures/transform/pokemon_abilities.sql");
const PRIMARY_TYPE_SQL: &str = include_str!("../../fixtures/transform/pokemon_primary_type.sql");

/// Raw rows of the `pokemon` stream: the runnel metadata, the top-level fields, and the raw JSON.
fn raw(rows: &[(&str, i64, &str, &str)]) -> BTreeMap<String, Vec<RecordBatch>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_runnel_raw_id", DataType::Utf8, false),
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("_runnel_record_json", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("raw batch");
    BTreeMap::from([("pokemon".to_owned(), vec![batch])])
}

/// Bulbasaur has two abilities, Ivysaur an empty list, Smeargle a null list and no types.
fn pokemon() -> BTreeMap<String, Vec<RecordBatch>> {
    raw(&[
        (
            "raw-1",
            1,
            "bulbasaur",
            r#"{"id":1,"name":"bulbasaur","abilities":[{"ability":{"name":"overgrow","url":"https://pokeapi.co/api/v2/ability/65/"},"is_hidden":false,"slot":1},{"ability":{"name":"chlorophyll","url":"https://pokeapi.co/api/v2/ability/34/"},"is_hidden":true,"slot":3}],"types":[{"slot":1,"type":{"name":"grass","url":"https://pokeapi.co/api/v2/type/12/"}},{"slot":2,"type":{"name":"poison","url":"https://pokeapi.co/api/v2/type/4/"}}]}"#,
        ),
        (
            "raw-2",
            2,
            "ivysaur",
            r#"{"id":2,"name":"ivysaur","abilities":[],"types":[{"slot":1,"type":{"name":"grass","url":"https://pokeapi.co/api/v2/type/12/"}}]}"#,
        ),
        (
            "raw-3",
            3,
            "smeargle",
            r#"{"id":3,"name":"smeargle","abilities":null,"types":[]}"#,
        ),
    ])
}

fn target(fields: &[(&str, DataType, bool, Option<i64>)]) -> SchemaRef {
    Arc::new(Schema::new(
        fields
            .iter()
            .map(|(name, data_type, nullable, id)| {
                let field = Field::new(*name, data_type.clone(), *nullable);
                match id {
                    Some(id) => field.with_metadata(HashMap::from([(
                        "PARQUET:field_id".to_owned(),
                        id.to_string(),
                    )])),
                    None => field,
                }
            })
            .collect::<Vec<_>>(),
    ))
}

/// The destination table of `pokemon_abilities`, with the Iceberg field IDs.
fn abilities_target() -> SchemaRef {
    target(&[
        ("pokemon_id", DataType::Int64, true, Some(1)),
        ("pokemon_name", DataType::Utf8, true, Some(2)),
        ("ability_name", DataType::Utf8, true, Some(3)),
        ("is_hidden", DataType::Boolean, true, Some(4)),
        ("source_raw_id", DataType::Utf8, true, Some(5)),
    ])
}

/// The destination table of `pokemon_primary_type`.
fn primary_type_target() -> SchemaRef {
    target(&[
        ("pokemon_id", DataType::Int64, true, Some(1)),
        ("primary_type", DataType::Utf8, true, Some(2)),
        ("source_raw_id", DataType::Utf8, true, Some(3)),
    ])
}

fn both_outputs() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("pokemon_abilities".to_owned(), ABILITIES_SQL.to_owned()),
        (
            "pokemon_primary_type".to_owned(),
            PRIMARY_TYPE_SQL.to_owned(),
        ),
    ])
}

fn both_targets() -> BTreeMap<String, SchemaRef> {
    BTreeMap::from([
        ("pokemon_abilities".to_owned(), abilities_target()),
        ("pokemon_primary_type".to_owned(), primary_type_target()),
    ])
}

fn one(
    table: &str,
    sql: &str,
    schema: SchemaRef,
) -> (BTreeMap<String, String>, BTreeMap<String, SchemaRef>) {
    (
        BTreeMap::from([(table.to_owned(), sql.to_owned())]),
        BTreeMap::from([(table.to_owned(), schema)]),
    )
}

fn code_of(
    result: Result<BTreeMap<String, Vec<RecordBatch>>, Diagnostic>,
) -> (&'static str, String) {
    let diagnostic = result.expect_err("the run must be refused");
    (diagnostic.code, diagnostic.path)
}

fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let column = batch.column_by_name(name).expect("column");
    let values = column.as_any().downcast_ref::<StringArray>().expect("utf8");
    values.iter().map(|v| v.map(str::to_owned)).collect()
}

#[test]
fn unnest_gives_one_row_per_ability_in_the_target_order() {
    let outputs = run_outputs(&both_outputs(), &pokemon(), &both_targets()).expect("success");
    let batches = &outputs["pokemon_abilities"];
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(
        batch.num_rows(),
        2,
        "Bulbasaur's two abilities, nothing for the empty or null lists"
    );
    let names: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(
        names,
        [
            "pokemon_id",
            "pokemon_name",
            "ability_name",
            "is_hidden",
            "source_raw_id"
        ]
    );
    assert_eq!(
        strings(batch, "ability_name"),
        [Some("overgrow".into()), Some("chlorophyll".into())]
    );
    assert_eq!(
        strings(batch, "source_raw_id"),
        [Some("raw-1".into()), Some("raw-1".into())]
    );
    let hidden = batch
        .column_by_name("is_hidden")
        .and_then(|c| c.as_any().downcast_ref::<BooleanArray>())
        .expect("boolean");
    assert_eq!((hidden.value(0), hidden.value(1)), (false, true));
    assert_eq!(
        batch
            .schema()
            .field(0)
            .metadata()
            .get("PARQUET:field_id")
            .map(String::as_str),
        Some("1"),
        "the output keeps the destination field IDs"
    );
}

#[test]
fn json_functions_read_the_first_type_by_path_and_give_null_when_absent() {
    let outputs = run_outputs(&both_outputs(), &pokemon(), &both_targets()).expect("success");
    let batch = &outputs["pokemon_primary_type"][0];
    assert_eq!(
        batch.num_rows(),
        3,
        "one row per Pokemon, even without types"
    );
    assert_eq!(
        strings(batch, "primary_type"),
        [Some("grass".into()), Some("grass".into()), None]
    );
}

#[test]
fn a_sql_error_is_refused_and_names_its_output() {
    let (sql, targets) = one(
        "pokemon_abilities",
        "SELECT nope FROM pokemon",
        abilities_target(),
    );
    let (code, path) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(code, "RNL-TRANSFORM-SQL-INVALID");
    assert_eq!(path, "/transform/outputs/pokemon_abilities/sql");
}

#[test]
fn a_read_of_a_relation_that_is_no_input_stream_is_refused() {
    let (sql, targets) = one(
        "pokemon_abilities",
        "SELECT \"id\" AS pokemon_id FROM pokemon_raw",
        target(&[("pokemon_id", DataType::Int64, true, Some(1))]),
    );
    let (code, _) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(code, "RNL-TRANSFORM-INPUT-INVALID");
}

#[test]
fn a_column_of_another_type_is_a_schema_mismatch() {
    let (sql, targets) = one(
        "pokemon_primary_type",
        PRIMARY_TYPE_SQL,
        target(&[
            ("pokemon_id", DataType::Utf8, true, Some(1)),
            ("primary_type", DataType::Utf8, true, Some(2)),
            ("source_raw_id", DataType::Utf8, true, Some(3)),
        ]),
    );
    let (code, path) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(code, "RNL-TRANSFORM-SCHEMA-MISMATCH");
    assert_eq!(path, "/transform/outputs/pokemon_primary_type");
}

#[test]
fn a_column_the_output_lacks_and_one_it_does_not_declare_are_schema_mismatches() {
    let missing = target(&[
        ("pokemon_id", DataType::Int64, true, Some(1)),
        ("primary_type", DataType::Utf8, true, Some(2)),
        ("source_raw_id", DataType::Utf8, true, Some(3)),
        ("weight", DataType::Int64, true, Some(4)),
    ]);
    let (sql, targets) = one("pokemon_primary_type", PRIMARY_TYPE_SQL, missing);
    let (code, _) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(code, "RNL-TRANSFORM-SCHEMA-MISMATCH");

    let extra = target(&[
        ("pokemon_id", DataType::Int64, true, Some(1)),
        ("source_raw_id", DataType::Utf8, true, Some(3)),
    ]);
    let (sql, targets) = one("pokemon_primary_type", PRIMARY_TYPE_SQL, extra);
    let (code, _) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(code, "RNL-TRANSFORM-SCHEMA-MISMATCH");
}

#[test]
fn a_non_null_column_that_the_output_leaves_nullable_is_a_schema_mismatch() {
    // `primary_type` is null for Smeargle, so the output is nullable; the table requires a value.
    let strict = target(&[
        ("pokemon_id", DataType::Int64, true, Some(1)),
        ("primary_type", DataType::Utf8, false, Some(2)),
        ("source_raw_id", DataType::Utf8, true, Some(3)),
    ]);
    let (sql, targets) = one("pokemon_primary_type", PRIMARY_TYPE_SQL, strict);
    let (code, _) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(code, "RNL-TRANSFORM-SCHEMA-MISMATCH");
}

#[test]
fn a_runnel_column_in_the_output_is_refused() {
    let sql = "SELECT \"id\" AS pokemon_id, _runnel_raw_id AS _runnel_raw_id FROM pokemon";
    let (sql, targets) = one(
        "pokemon_primary_type",
        sql,
        target(&[
            ("pokemon_id", DataType::Int64, true, Some(1)),
            ("_runnel_raw_id", DataType::Utf8, true, Some(2)),
        ]),
    );
    let (code, _) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(code, "RNL-TRANSFORM-RESERVED-COLUMN");
}

#[test]
fn the_destination_field_ids_are_checked_before_any_sql_runs() {
    // The SQL is invalid too; the target is checked first, so the field-ID code wins.
    let invalid_sql = "SELECT nope FROM pokemon";
    let cases = [
        (
            "no field ID",
            target(&[("pokemon_id", DataType::Int64, true, None)]),
        ),
        (
            "a duplicate field ID",
            target(&[
                ("pokemon_id", DataType::Int64, true, Some(1)),
                ("primary_type", DataType::Utf8, true, Some(1)),
            ]),
        ),
        (
            "a field ID in the runnel reserved range",
            target(&[("pokemon_id", DataType::Int64, true, Some(1_000_000_000))]),
        ),
        (
            "a non-positive field ID",
            target(&[("pokemon_id", DataType::Int64, true, Some(0))]),
        ),
    ];
    for (case, schema) in cases {
        let (sql, targets) = one("pokemon_primary_type", invalid_sql, schema);
        let (code, _) = code_of(run_outputs(&sql, &pokemon(), &targets));
        assert_eq!(code, "RNL-TRANSFORM-FIELD-ID-INVALID", "{case}");
    }
    let (sql, targets) = one(
        "pokemon_primary_type",
        invalid_sql,
        target(&[("_runnel_metadata_json", DataType::Utf8, true, Some(7))]),
    );
    let (code, _) = code_of(run_outputs(&sql, &pokemon(), &targets));
    assert_eq!(
        code, "RNL-TRANSFORM-RESERVED-COLUMN",
        "a runnel column in the table"
    );
}

#[test]
fn an_output_without_a_destination_schema_is_refused() {
    let sql = BTreeMap::from([("pokemon_abilities".to_owned(), ABILITIES_SQL.to_owned())]);
    let (code, path) = code_of(run_outputs(&sql, &pokemon(), &BTreeMap::new()));
    assert_eq!(code, "RNL-TRANSFORM-TARGET-MISSING");
    assert_eq!(path, "/transform/outputs/pokemon_abilities");
}

#[test]
fn empty_input_gives_empty_outputs_with_the_destination_schema() {
    let empty = raw(&[]);
    let outputs = run_outputs(&both_outputs(), &empty, &both_targets()).expect("success");
    for (table, target) in both_targets() {
        let batches = &outputs[&table];
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            0,
            "{table}"
        );
        let fields: Vec<_> = batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let expected: Vec<_> = target.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(fields, expected, "{table}");
    }
}

#[test]
fn one_refused_output_leaves_no_output_at_all() {
    let mut targets = both_targets();
    targets.insert("pokemon_primary_type".to_owned(), abilities_target());
    let result = run_outputs(&both_outputs(), &pokemon(), &targets);
    let (code, path) = code_of(result);
    assert_eq!(code, "RNL-TRANSFORM-SCHEMA-MISMATCH");
    assert_eq!(path, "/transform/outputs/pokemon_primary_type");
}

#[test]
fn the_row_limit_stops_the_run_without_output() {
    let limits = Limits {
        max_memory_bytes: 1 << 30,
        max_input_rows: 1,
        max_input_bytes: 1 << 30,
    };
    let result = run_outputs_with_limits(
        &both_outputs(),
        &pokemon(),
        &both_targets(),
        TargetKind::Iceberg,
        &limits,
        None,
    );
    let (code, _) = code_of(result);
    assert_eq!(code, "RNL-TRANSFORM-LIMIT-EXCEEDED");
}

#[test]
fn a_limit_refusal_names_the_limit_and_its_value_on_standard_error() {
    super::capture_details();
    let limits = Limits {
        max_memory_bytes: 1 << 30,
        max_input_rows: 1_000,
        max_input_bytes: 16,
    };
    let result = run_outputs_with_limits(
        &both_outputs(),
        &pokemon(),
        &both_targets(),
        TargetKind::Iceberg,
        &limits,
        None,
    );
    let (code, _) = code_of(result);
    assert_eq!(code, "RNL-TRANSFORM-LIMIT-EXCEEDED");
    let details = super::take_details().join("\n");
    assert!(
        details.starts_with(
            "transform input: limit max_input_bytes is 16 bytes of input tables, and the run reached "
        ),
        "{details}"
    );
}

#[test]
fn an_object_destination_checks_no_field_id() {
    // The same targets without field IDs: an object table is checked by name, type and nullability.
    let no_ids = target(&[
        ("pokemon_id", DataType::Int64, true, None),
        ("primary_type", DataType::Utf8, true, None),
        ("source_raw_id", DataType::Utf8, true, None),
    ]);
    let (sql, targets) = one("pokemon_primary_type", PRIMARY_TYPE_SQL, no_ids.clone());
    let outputs = super::run_outputs(&sql, &pokemon(), &targets, TargetKind::Object)
        .expect("an object table needs no field ID");
    assert_eq!(outputs["pokemon_primary_type"][0].num_rows(), 3);
    // Iceberg keeps the check on the same target.
    let (code, _) = code_of(super::run_outputs(
        &sql,
        &pokemon(),
        &targets,
        TargetKind::Iceberg,
    ));
    assert_eq!(code, "RNL-TRANSFORM-FIELD-ID-INVALID");
    // Names, types and nullability are still checked for an object table.
    let wrong = target(&[
        ("pokemon_id", DataType::Utf8, true, None),
        ("primary_type", DataType::Utf8, true, None),
        ("source_raw_id", DataType::Utf8, true, None),
    ]);
    let (sql, targets) = one("pokemon_primary_type", PRIMARY_TYPE_SQL, wrong);
    let (code, _) = code_of(super::run_outputs(
        &sql,
        &pokemon(),
        &targets,
        TargetKind::Object,
    ));
    assert_eq!(code, "RNL-TRANSFORM-SCHEMA-MISMATCH");
}

/// A relation with an integer, a text and a decimal column, for the type-spelling tests.
fn typed_inputs() -> BTreeMap<String, Vec<RecordBatch>> {
    use arrow::array::{Decimal128Array, Int64Array};
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("price", DataType::Decimal128(10, 2), true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            Arc::new(
                Decimal128Array::from(vec![Some(150), Some(250)])
                    .with_precision_and_scale(10, 2)
                    .expect("decimal"),
            ),
        ],
    )
    .expect("typed batch");
    BTreeMap::from([("items".to_owned(), vec![batch])])
}

fn run_typed(sql: &str, column: &str, declared: DataType) -> Result<(), &'static str> {
    let (sql, targets) = one("t", sql, target(&[(column, declared, true, None)]));
    super::run_outputs(&sql, &typed_inputs(), &targets, TargetKind::Object)
        .map(|_| ())
        .map_err(|diagnostic| diagnostic.code)
}

#[test]
fn a_cast_to_varchar_matches_a_declared_text_column() {
    assert_eq!(
        run_typed(
            "SELECT CAST(id AS VARCHAR) AS c FROM items",
            "c",
            DataType::Utf8
        ),
        Ok(())
    );
}

#[test]
fn string_functions_match_a_declared_text_column_without_a_cast() {
    for sql in [
        "SELECT substr(label, 1, 1) AS c FROM items",
        "SELECT trim(label) AS c FROM items",
        "SELECT lower(label) AS c FROM items",
        "SELECT CASE WHEN id > 1 THEN label ELSE 'one' END AS c FROM items",
    ] {
        assert_eq!(run_typed(sql, "c", DataType::Utf8), Ok(()), "{sql}");
    }
}

#[test]
fn a_decimal_sum_needs_a_cast_to_match_the_declared_precision() {
    let declared = DataType::Decimal128(10, 2);
    // The sum widens the precision, so the bare sum is refused with the schema code.
    assert_eq!(
        run_typed("SELECT SUM(price) AS c FROM items", "c", declared.clone()),
        Err("RNL-TRANSFORM-SCHEMA-MISMATCH")
    );
    assert_eq!(
        run_typed(
            "SELECT CAST(SUM(price) AS DECIMAL(10, 2)) AS c FROM items",
            "c",
            declared
        ),
        Ok(())
    );
}

#[test]
fn a_timestamp_needs_arrow_cast_to_match_the_stored_type() {
    let stored = DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into()));
    assert_eq!(
        run_typed(
            "SELECT CAST(id AS TIMESTAMP) AS c FROM items",
            "c",
            stored.clone()
        ),
        Err("RNL-TRANSFORM-SCHEMA-MISMATCH")
    );
    assert_eq!(
        run_typed(
            "SELECT arrow_cast(id, 'Timestamp(Microsecond, Some(\"UTC\"))') AS c FROM items",
            "c",
            stored
        ),
        Ok(())
    );
}

#[test]
fn file_metadata_columns_can_pass_through_a_transform() {
    use runnel_core::mapping::file_columns::FILE_COLUMNS;

    for column in FILE_COLUMNS {
        let (sql, targets) = one(
            "survey_memos",
            &format!("SELECT 'fixture' AS {column} FROM pokemon"),
            target(&[(column, DataType::Utf8, false, Some(1))]),
        );
        run_outputs(&sql, &pokemon(), &targets).expect("file metadata is carried to Runnel Enrich");
    }
    for column in [
        "_runnel_file_unknown",
        "_runnel_extracted_at",
        "_runnel_scope_id",
    ] {
        let (sql, targets) = one(
            "survey_memos",
            &format!("SELECT 'fixture' AS {column} FROM pokemon"),
            target(&[(column, DataType::Utf8, false, Some(1))]),
        );
        assert_eq!(
            code_of(run_outputs(&sql, &pokemon(), &targets)).0,
            "RNL-TRANSFORM-RESERVED-COLUMN"
        );
    }
}

/// A cancelled flag stops the stage before its query returns any output, with the cancelled stop.
#[test]
fn a_cancelled_flag_stops_the_stage_with_the_cancelled_stop() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let inputs = BTreeMap::from([(
        "raw".to_owned(),
        vec![RecordBatch::new_empty(schema.clone())],
    )]);
    let outputs = BTreeMap::from([("out".to_owned(), "SELECT v FROM raw".to_owned())]);
    let targets = BTreeMap::from([("out".to_owned(), schema)]);
    let cancel = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let stopped = super::run_outputs_cancellable(
        &outputs,
        &inputs,
        &targets,
        TargetKind::Object,
        &LIMITS,
        None,
        cancel,
    );
    assert!(matches!(stopped, Err(super::Stop::Cancelled)));
}
