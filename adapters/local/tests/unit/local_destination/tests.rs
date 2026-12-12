use super::*;

fn document() -> Value {
    json!({"type": "local", "path": "/var/lib/runnel/raw", "prefix": "surveys",
        "format": "parquet", "write_mode": "append", "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}})
}

fn codes(document: &Value) -> Vec<(&'static str, String)> {
    LocalDestinationContract
        .validate(document, &[])
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

#[test]
fn a_valid_document_validates_and_loads_with_the_directory_as_its_namespace() {
    assert!(
        LocalDestinationContract
            .validate(&document(), &[])
            .is_empty()
    );
    let plan = LocalDestinationContract
        .load(&document())
        .unwrap()
        .object_configuration()
        .unwrap();
    assert_eq!(plan.config.bucket, "/var/lib/runnel/raw");
    assert_eq!(plan.config.prefix, "surveys");
    assert_eq!(
        LocalDestinationContract.object_uri("/var/lib/runnel/raw", "calls/part.parquet"),
        Some("file:///var/lib/runnel/raw/calls/part.parquet".into())
    );
}

#[test]
fn a_missing_path_is_refused_with_its_own_code() {
    let mut missing = document();
    missing.as_object_mut().unwrap().remove("path");
    assert_eq!(
        codes(&missing),
        [("RNL-DESTINATION-PATH-REQUIRED", "/path".to_owned())]
    );
    let mut empty = document();
    empty["path"] = json!("  ");
    assert_eq!(
        codes(&empty),
        [("RNL-DESTINATION-PATH-REQUIRED", "/path".to_owned())]
    );
    let mut not_text = document();
    not_text["path"] = json!(7);
    assert_eq!(codes(&not_text)[0].0, "RNL-DESTINATION-PATH-REQUIRED");
}

#[test]
fn a_relative_path_is_refused_with_its_own_code() {
    for path in ["data/raw", "./raw", "../raw", "~/raw", "file:///tmp/x"] {
        let mut relative = document();
        relative["path"] = json!(path);
        assert_eq!(
            codes(&relative),
            [("RNL-DESTINATION-PATH-RELATIVE", "/path".to_owned())],
            "{path}"
        );
    }
}

#[test]
fn an_absolute_path_written_two_ways_is_refused() {
    for path in ["/a/../b", "/a/./b", "/a//b", "/a/", "/", "/a\\b", "/a\nb"] {
        let mut invalid = document();
        invalid["path"] = json!(path);
        assert_eq!(
            codes(&invalid),
            [("RNL-DESTINATION-PATH-INVALID", "/path".to_owned())],
            "{path:?}"
        );
        assert!(!LocalDestinationContract.valid_data_storage(path));
    }
}

#[test]
fn the_gcs_and_iceberg_fields_are_not_local_fields() {
    let allowed = LocalDestinationContract.allowed_fields();
    assert!(allowed.contains(&"path") && allowed.contains(&"format"));
    for field in ["bucket", "table", "iceberg", "events"] {
        assert!(!allowed.contains(&field), "{field}");
    }
}

#[test]
fn the_specification_asks_for_a_path_and_no_bucket() {
    let spec = LocalDestinationContract.specification().unwrap();
    let schema = &spec["connection_specification"];
    assert_eq!(
        schema["required"],
        json!(["type", "path", "format", "write_mode", "schema"])
    );
    assert!(schema["properties"].get("bucket").is_none());
    assert!(schema["properties"].get("iceberg").is_none());
    assert_eq!(schema["properties"]["path"]["type"], "string");
    assert_eq!(schema["properties"]["type"]["const"], "local");
    let validator = jsonschema::validator_for(schema).unwrap();
    assert!(validator.is_valid(&document()));
    let mut bucket = document();
    bucket.as_object_mut().unwrap().remove("path");
    bucket["bucket"] = json!("example-bucket");
    assert!(!validator.is_valid(&bucket));
}

#[test]
fn registration_is_idempotent_and_the_manifest_uri_is_a_file_uri() {
    register_local().unwrap();
    register_local().unwrap();
    assert_eq!(
        runnel_core::destinations::object_uri("local", "/data/raw", "runs/c/r.json"),
        Some("file:///data/raw/runs/c/r.json".into())
    );
    assert_eq!(
        local_run_manifest_uri("/data/raw", "conn", "run-1"),
        format!(
            "file:///data/raw/{}",
            runnel_core::commit::run_manifest_path("conn", "run-1")
        )
    );
}

#[test]
fn a_relative_path_is_bound_to_the_document_and_parent_traversal_is_refused() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .canonicalize()
        .unwrap();
    let path = directory.join("destination.yaml");
    let mut resolved = json!({"type": "local", "path": "data/raw"});
    LocalDestinationContract
        .resolve_document(&path, &mut resolved)
        .unwrap();
    assert_eq!(
        resolved["path"],
        directory.join("data/raw").to_str().unwrap()
    );
    for invalid in [
        "../data",
        "data/../other",
        "./../data",
        "data//other",
        "~/data",
    ] {
        let mut document = json!({"type": "local", "path": invalid});
        assert!(
            LocalDestinationContract
                .resolve_document(&path, &mut document)
                .is_err(),
            "{invalid}"
        );
    }
}
