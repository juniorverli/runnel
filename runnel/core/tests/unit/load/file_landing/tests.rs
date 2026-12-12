use super::*;
use serde_json::json;

fn files() -> Value {
    json!({
        "allowed_origins": ["https://media.example.com"],
        "content_types": ["audio/ogg"],
        "max_file_bytes": 1_048_576,
        "max_run_bytes": 4_194_304,
        "max_files_per_run": 10,
    })
}

fn declared(namespace: &str, filename: &str) -> Value {
    json!({
        "type": "DeclarativeStream",
        "name": "memo_files",
        "namespace": namespace,
        "file_uploader": {
            "type": "FileUploader",
            "requester": {"type": "HttpRequester", "url_base": "{{ download_target }}", "http_method": "GET"},
            "download_target_extractor": {"type": "DpathExtractor", "field_path": ["uri"]},
            "filename_extractor": filename
        }
    })
}

fn selection(namespace: &str) -> Value {
    json!({"name": "memo_files", "namespace": namespace, "files": files()})
}

#[test]
fn two_streams_of_one_name_in_different_namespaces_keep_their_own_file_policy() {
    let source = json!({"streams": [
        declared("north", "north/{{ record.id }}.opus"),
        declared("south", "south/{{ record.id }}.opus")
    ]});
    let connection = json!({"streams": [selection("north"), selection("south")]});
    let found = file_selections(&source, &connection).unwrap();
    let templates = found
        .values()
        .map(|(_, uploader)| uploader.filename_template.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        templates,
        [
            "north/{{ record.id }}.opus".to_owned(),
            "south/{{ record.id }}.opus".to_owned()
        ]
    );
}

#[test]
fn streams_of_one_name_share_the_output_schema_so_they_land_files_alike() {
    let source = json!({"streams": [
        declared("north", "north/{{ record.id }}.opus"),
        declared("south", "south/{{ record.id }}.opus")
    ]});
    // One of the two lands files, the other does not: both would take the file columns.
    let connection = json!({"streams": [
        selection("north"),
        {"name": "memo_files", "namespace": "south"}
    ]});
    let found = file_selections(&source, &connection).unwrap();
    assert_eq!(found.len(), 1);
    let refused = file_output_forms(&found, &connection).unwrap_err();
    assert_eq!(refused.0[0].code, "RNL-FILES-CONFIG-INVALID");

    // Both land files in the same form: one output schema serves them.
    let both = json!({"streams": [selection("north"), selection("south")]});
    let found = file_selections(&source, &both).unwrap();
    assert_eq!(
        file_output_forms(&found, &both).unwrap(),
        BTreeMap::from([("memo_files".to_owned(), false)])
    );
}
