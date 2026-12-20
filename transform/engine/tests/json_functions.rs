//! JSON function contracts used by Runnel Transform transforms.

mod common;

use common::{RawRow, batch_of, inputs_of, row, rows, run_one};

#[test]
fn bool_requires_a_json_boolean_in_column_values() {
    let values = [
        Some(r#"{"a":[{"v":true}]}"#),
        Some(r#"{"a":[{"v":false}]}"#),
        Some(r#"{"a":[{"v":"true"}]}"#),
        Some(r#"{"a":[{"v":"false"}]}"#),
        Some(r#"{"a":[{"v":1}]}"#),
        Some(r#"{"a":[{"v":0}]}"#),
        Some(r#"{"a":[{"v":null}]}"#),
        Some(r#"{"a":[{"v":{}}]}"#),
        Some(r#"{"a":[{"v":[]}]}"#),
        Some(r#"{"a":[{}]}"#),
        Some("invalid"),
        Some(r#"{"a":[{"v":true}],"bad":}"#),
        Some(r#"{"a":[{"v":true}]} trailing"#),
        None,
    ];
    let input: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(i, value)| RawRow {
            payload: value.map(str::to_owned),
            raw_id: format!("{i:02}"),
            ..Default::default()
        })
        .collect();
    let result = run_one(
        "out",
        "SELECT _runnel_raw_id, json_get_bool(_runnel_record_json, 'a', 0, 'v') AS v FROM raw",
        &inputs_of(batch_of(&input)),
    )
    .unwrap();
    let expected: Vec<_> = (0..values.len())
        .map(|i| {
            row(&[
                &format!("{i:02}"),
                match i {
                    0 => "true",
                    1 => "false",
                    _ => "NULL",
                },
            ])
        })
        .collect();
    assert_eq!(rows(&result), expected);
}

#[test]
fn bool_requires_a_json_boolean_in_scalar_values() {
    let input = inputs_of(batch_of(&[RawRow::default()]));
    let result = run_one("out", r#"SELECT json_get_bool('{"a":[true,false,"true","false"]}', 'a', 0) AS a, json_get_bool('{"a":[true,false,"true","false"]}', 'a', 1) AS b, json_get_bool('{"a":[true,false,"true","false"]}', 'a', 2) AS c, json_get_bool('{"a":[true,false,"true","false"]}', 'a', 3) AS d FROM raw"#, &input).unwrap();
    assert_eq!(rows(&result), vec![row(&["true", "false", "NULL", "NULL"])]);
}

#[test]
fn string_and_array_functions_only_accept_their_json_types() {
    let values = [
        Some(r#"{"v":"hello"}"#),
        Some(r#"{"v":[1,"x",true,null]}"#),
        Some(r#"{"v":true}"#),
        Some(r#"{"v":1}"#),
        Some(r#"{"v":null}"#),
        Some(r#"{"v":{}}"#),
        Some("{}"),
        Some("invalid"),
        None,
    ];
    let input: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(i, value)| RawRow {
            payload: value.map(str::to_owned),
            raw_id: format!("{i:02}"),
            ..Default::default()
        })
        .collect();
    let result = run_one("out", "SELECT _runnel_raw_id, json_get_str(_runnel_record_json, 'v') AS s, json_get_array(_runnel_record_json, 'v') AS a FROM raw", &inputs_of(batch_of(&input))).unwrap();
    let actual = rows(&result);
    assert_eq!(actual[0], row(&["00", "hello", "NULL"]));
    assert_eq!(actual[1], row(&["01", "NULL", "[1, \"x\", true, null]"]));
    for (i, actual_row) in actual.iter().enumerate().skip(2) {
        assert_eq!(*actual_row, row(&[&format!("{i:02}"), "NULL", "NULL"]));
    }
}

#[test]
fn scalar_json_with_column_paths_and_whitespace() {
    let input = [Some("a"), Some("b"), Some("missing"), None]
        .iter()
        .enumerate()
        .map(|(i, path)| RawRow {
            payload: path.map(str::to_owned),
            raw_id: format!("{i:02}"),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let result = run_one("out", r#"SELECT _runnel_raw_id, json_get_bool('  {"a":true,"b":"true"}  ', _runnel_record_json) AS v FROM raw"#, &inputs_of(batch_of(&input))).unwrap();
    assert_eq!(
        rows(&result),
        vec![
            row(&["00", "true"]),
            row(&["01", "NULL"]),
            row(&["02", "NULL"]),
            row(&["03", "NULL"])
        ]
    );
}
