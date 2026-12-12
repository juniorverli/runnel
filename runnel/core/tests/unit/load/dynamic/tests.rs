use super::*;

#[test]
fn a_numeric_field_path_segment_indexes_a_list_without_extending_it() {
    let mut stream = serde_json::json!({
        "transformations":[{"type":"AddFields","fields":[{"path":["a"],"value":""}]}]
    });
    let path = |text: &str| text.split('/').map(str::to_owned).collect::<Vec<_>>();
    set_dynamic_path(
        &mut stream,
        &path("transformations/0/fields/0/value"),
        "set".into(),
        false,
        "",
    )
    .unwrap();
    assert_eq!(stream["transformations"][0]["fields"][0]["value"], "set");
    // Replacing a list element by its index.
    set_dynamic_path(
        &mut stream,
        &path("transformations/0/fields/0"),
        1.into(),
        false,
        "",
    )
    .unwrap();
    assert_eq!(stream["transformations"][0]["fields"][0], 1);
    // A missing index is not created, and fails when the mapping must create it.
    let before = stream.clone();
    set_dynamic_path(
        &mut stream,
        &path("transformations/3/x"),
        1.into(),
        false,
        "",
    )
    .unwrap();
    assert_eq!(stream, before);
    assert!(
        set_dynamic_path(
            &mut stream,
            &path("transformations/3/x"),
            1.into(),
            true,
            ""
        )
        .is_err()
    );
    assert!(
        set_dynamic_path(
            &mut stream,
            &path("transformations/x/y"),
            1.into(),
            true,
            ""
        )
        .is_err()
    );
}
