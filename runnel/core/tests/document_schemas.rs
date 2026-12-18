//! The JSON Schemas under `schemas/` accept every Runnel document in the repository, reject the
//! documents the loader rejects, and carry the field lists of the loader's constants.
mod common;

use runnel_core::ValidationFailure;
use runnel_core::documents::{
    DESTINATION_BLOCK_FIELDS, OUTPUT_FIELDS, OUTPUT_TABLE_SCHEMAS_FIELD, PIPELINE_DOCUMENT_FIELDS,
    PIPELINE_OWNED_DESTINATION_FIELDS, SOURCE_BLOCK_FIELDS, STREAM_OUTPUT_FIELDS,
};
use runnel_core::execution::{
    DEFAULT_SOFT_STOP, PIPELINE_LIMIT_FIELDS, SOFT_STOP_FIELD, SOFT_STOP_RANGE,
};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The schema of one document kind (`pipeline` or `serve`), read as JSON.
fn schema_file(name: &str) -> Value {
    let path = repo_root()
        .join("schemas")
        .join(format!("runnel-{name}.schema.json"));
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// A validator compiled from the schema of one document kind.
fn validator(kind: &str) -> jsonschema::Validator {
    common::compile_schema(&schema_file(kind))
}

fn load_yaml(path: &Path) -> Value {
    let text =
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_saphyr::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// Every file under `dir` with the given extension, found recursively.
fn walk(dir: &Path, extension: &str, found: &mut Vec<PathBuf>) {
    let entries =
        std::fs::read_dir(dir).unwrap_or_else(|error| panic!("{}: {error}", dir.display()));
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            // A `transform/` or `transform-*/` folder is a Runnel Transform project; `runnel-transform-cli` tests validate it.
            if path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name == "transform" || name.starts_with("transform-"))
            {
                continue;
            }
            walk(&path, extension, found);
        } else if path.extension().is_some_and(|ext| ext == extension) {
            found.push(path);
        }
    }
}

/// The Pipeline documents of the fixture bundles.
fn fixture_pipelines() -> Vec<PathBuf> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut found = Vec::new();
    for bundle in ["pokeapi", "raw-files", "partition-retry"] {
        walk(&dir.join(bundle).join("pipelines"), "yaml", &mut found);
    }
    found.sort();
    found
}

/// The YAML files under `examples/` that declare a `kind`; none when the directory is absent.
fn kinded_example_files() -> Vec<PathBuf> {
    let examples = repo_root().join("examples");
    if !examples.is_dir() {
        return Vec::new();
    }
    let mut found = Vec::new();
    walk(&examples, "yaml", &mut found);
    found.retain(|path| load_yaml(path).get("kind").is_some());
    found.sort();
    found
}

fn kind_of(value: &Value) -> &str {
    let kind = value
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("a document declares no kind: {value}"));
    assert!(
        matches!(kind, "pipeline" | "serve"),
        "unknown document kind {kind}"
    );
    kind
}

fn assert_valid(validator: &jsonschema::Validator, kind: &str, path: &Path, value: &Value) {
    let errors: Vec<String> = validator
        .iter_errors(value)
        .map(|error| error.to_string())
        .collect();
    assert!(
        errors.is_empty(),
        "{} fails the {kind} schema: {errors:?}",
        path.display()
    );
}

#[test]
fn schemas_compile() {
    for name in ["pipeline", "serve"] {
        let schema = schema_file(name);
        assert_eq!(
            schema["$schema"], "https://json-schema.org/draft/2020-12/schema",
            "{name} schema dialect"
        );
        assert!(schema.get("$id").is_none(), "{name} must not declare $id");
        assert!(
            schema["title"]
                .as_str()
                .is_some_and(|title| !title.is_empty()),
            "{name} needs a title"
        );
        assert!(
            schema["description"]
                .as_str()
                .is_some_and(|description| !description.is_empty()),
            "{name} needs a description"
        );
        // validator_for checks the schema against the 2020-12 meta-schema before compiling it.
        validator(name);
    }
    assert!(repo_root().join("schemas/README.md").is_file());
    // Source and Destination documents no longer exist, so neither does a schema of one.
    for retired in ["source", "destination"] {
        let path = repo_root().join(format!("schemas/runnel-{retired}.schema.json"));
        assert!(!path.exists(), "{} is retired", path.display());
    }
}

#[test]
fn repository_documents_validate() {
    let three = fixture_pipelines();
    assert!(
        three.len() >= 4,
        "found {} fixture pipelines, expected at least 4",
        three.len()
    );
    let examples = kinded_example_files();
    for path in three.iter().chain(examples.iter()) {
        let value = load_yaml(path);
        let kind = kind_of(&value);
        assert_valid(&validator(kind), kind, path, &value);
    }
}

fn pipeline_document() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "pipeline",
        "id": "pokeapi-example",
        "source": {"manifest": "pokeapi", "config": {"page_size": 200}},
        "destination": {"manifest": "gcs", "config": {"bucket": "example", "format": "parquet"}},
        "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}],
        "output": {
            "prefix": "pokeapi/",
            "write_mode": "overwrite"
        }
    })
}

/// The Pipeline with one field of its `source` or `destination` block set to `value`.
fn with_block_field(block: &str, key: &str, value: Value) -> Value {
    let mut document = pipeline_document();
    document[block][key] = value;
    document
}

/// `document` with one top-level field set to `value`.
fn with_field(mut document: Value, key: &str, value: Value) -> Value {
    document[key] = value;
    document
}

/// `document` without one top-level field.
fn without_field(mut document: Value, key: &str) -> Value {
    document
        .as_object_mut()
        .expect("a document is an object")
        .remove(key);
    document
}

#[test]
fn invalid_documents_are_rejected() {
    // Each base document is valid, so a rejection below comes from the one change made to it.
    for (kind, document) in [
        ("pipeline", pipeline_document()),
        (
            "pipeline",
            without_field(pipeline_document(), "destination"),
        ),
        (
            "pipeline",
            with_field(pipeline_document(), "interval_seconds", json!(30)),
        ),
    ] {
        assert_valid(&validator(kind), kind, Path::new("<base>"), &document);
    }

    let pipeline_with = |key: &str, value: Value| with_field(pipeline_document(), key, value);
    let cases = [
        (
            "wrong api_version",
            "pipeline",
            pipeline_with("api_version", json!("runnel/v2")),
        ),
        (
            "missing kind",
            "pipeline",
            without_field(pipeline_document(), "kind"),
        ),
        (
            "kind of a retired document",
            "pipeline",
            pipeline_with("kind", json!("destination")),
        ),
        (
            "source manifest id with an uppercase letter",
            "pipeline",
            with_block_field("source", "manifest", json!("PokeAPI")),
        ),
        (
            "a linked Source document",
            "pipeline",
            pipeline_with("source", json!("source.yaml")),
        ),
        (
            "a linked Destination document",
            "pipeline",
            pipeline_with("destination", json!("destination.yaml")),
        ),
        (
            "destination carrying write_mode",
            "pipeline",
            with_block_field(
                "destination",
                "config",
                json!({"bucket": "example", "format": "parquet", "write_mode": "append"}),
            ),
        ),
        (
            "pipeline carrying config",
            "pipeline",
            pipeline_with("config", json!({"page_size": 200})),
        ),
        (
            "pipeline output with a non-owned key (bucket)",
            "pipeline",
            with_field(
                pipeline_document(),
                "output",
                json!({"write_mode": "overwrite", "bucket": "example"}),
            ),
        ),
        (
            "empty streams",
            "pipeline",
            pipeline_with("streams", json!([])),
        ),
        (
            "limits.max_pages of 0",
            "pipeline",
            pipeline_with("limits", json!({"max_pages": 0})),
        ),
        (
            "limits.max_pages of 10001",
            "pipeline",
            pipeline_with("limits", json!({"max_pages": 10001})),
        ),
        (
            "sync_mode weekly",
            "pipeline",
            pipeline_with(
                "streams",
                json!([{"name": "pokemon", "sync_mode": "weekly"}]),
            ),
        ),
        (
            "schedule every day",
            "pipeline",
            pipeline_with("schedule", json!("every day")),
        ),
        (
            "interval_seconds below minimum",
            "pipeline",
            pipeline_with("interval_seconds", json!(0)),
        ),
        (
            "pipeline carrying the retired field_mappings",
            "pipeline",
            pipeline_with("field_mappings", json!([])),
        ),
        (
            "source block carrying streams",
            "pipeline",
            with_block_field("source", "streams", json!([])),
        ),
    ];
    for (name, kind, document) in cases {
        let rejections = validator(kind).iter_errors(&document).count();
        assert!(
            rejections > 0,
            "case `{name}` must be rejected by the {kind} schema"
        );
    }
}

/// The field names of a JSON object, as a set.
fn names(object: &Value) -> BTreeSet<&str> {
    object
        .as_object()
        .expect("a JSON object")
        .keys()
        .map(String::as_str)
        .collect()
}

#[test]
fn schema_fields_match_the_loader_constants() {
    let pipeline = schema_file("pipeline");
    assert_eq!(
        names(&pipeline["properties"]),
        PIPELINE_DOCUMENT_FIELDS.iter().copied().collect(),
        "Pipeline top-level fields"
    );
    assert_eq!(
        names(&pipeline["properties"]["output"]["properties"]),
        OUTPUT_FIELDS
            .iter()
            .chain(&[OUTPUT_TABLE_SCHEMAS_FIELD])
            .copied()
            .collect(),
        "Pipeline output fields"
    );
    let stream = names(&pipeline["properties"]["streams"]["items"]["properties"]);
    for field in STREAM_OUTPUT_FIELDS {
        assert!(stream.contains(field), "a stream item declares {field}");
    }

    let limits = &pipeline["properties"]["limits"]["properties"];
    assert_eq!(
        names(limits),
        PIPELINE_LIMIT_FIELDS
            .iter()
            .map(|(field, _, _)| *field)
            .chain([SOFT_STOP_FIELD])
            .collect(),
        "limits fields"
    );
    let soft_stop = &limits[SOFT_STOP_FIELD];
    assert_eq!(soft_stop["minimum"].as_f64(), Some(SOFT_STOP_RANGE.0));
    assert_eq!(soft_stop["maximum"].as_f64(), Some(SOFT_STOP_RANGE.1));
    assert_eq!(soft_stop["default"].as_f64(), Some(DEFAULT_SOFT_STOP));
    for (field, low, high) in PIPELINE_LIMIT_FIELDS {
        assert_eq!(limits[*field]["minimum"], json!(low), "{field} minimum");
        assert_eq!(limits[*field]["maximum"], json!(high), "{field} maximum");
    }

    assert_eq!(
        names(&pipeline["properties"]["source"]["properties"]),
        SOURCE_BLOCK_FIELDS.iter().copied().collect(),
        "source block fields"
    );
    let destination = &pipeline["properties"]["destination"]["properties"];
    assert_eq!(
        names(destination),
        DESTINATION_BLOCK_FIELDS.iter().copied().collect(),
        "destination block fields"
    );
    for values in ["config", "secrets"] {
        let forbidden: BTreeSet<&str> = destination[values]["propertyNames"]["not"]["enum"]
            .as_array()
            .expect("the destination block lists the forbidden names")
            .iter()
            .map(|name| name.as_str().expect("a forbidden name is a string"))
            .collect();
        assert_eq!(
            forbidden,
            PIPELINE_OWNED_DESTINATION_FIELDS.iter().copied().collect(),
            "destination.{values} forbids the pipeline-owned fields"
        );
    }
}

const SOURCE: &str = "source:\n  manifest: pokeapi\n  config:\n    page_size: 200\n";
const DESTINATION: &str =
    "destination:\n  manifest: gcs\n  config:\n    bucket: example\n    format: parquet\n";
const HEAD: &str = "api_version: runnel/v1\nkind: pipeline\nid: pokeapi-example\n";
const TAIL: &str = "streams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  schema:\n    type: object\n";

/// Write one bundle under the target directory, with the shipped manifest; returns its Pipeline
/// document, whose `source` and `destination` blocks are the ones given and which ends with `extra`.
fn stage(tag: &str, source: &str, destination: &str, extra: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("document-schemas")
        .join(tag);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("manifests/pokeapi")).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::copy(
        repo_root().join("sources/pokeapi/manifest.yaml"),
        dir.join("manifests/pokeapi/manifest.yaml"),
    )
    .unwrap();
    let pipeline = dir.join("pipelines/pipeline.yaml");
    std::fs::write(
        &pipeline,
        format!("{HEAD}{source}{destination}{TAIL}{extra}"),
    )
    .unwrap();
    pipeline
}

#[test]
fn schema_and_loader_agree_on_placement_errors() {
    common::register_objects();
    // Each case: the staged bundle, the loader's code and the path the loader reports in the
    // Pipeline document.
    let cases = [
        (
            "destination-write-mode",
            stage(
                "destination-write-mode",
                SOURCE,
                &format!("{DESTINATION}    write_mode: append\n"),
                "",
            ),
            "RNL-DOCUMENT-FIELD-MISPLACED",
            "/destination/config/write_mode",
        ),
        (
            "pipeline-config",
            stage(
                "pipeline-config",
                SOURCE,
                DESTINATION,
                "config:\n  page_size: 200\n",
            ),
            "RNL-DOCUMENT-UNKNOWN-FIELD",
            "/config",
        ),
        (
            "pipeline-output-bucket",
            stage(
                "pipeline-output-bucket",
                SOURCE,
                DESTINATION,
                "  bucket: example\n",
            ),
            "RNL-DOCUMENT-FIELD-MISPLACED",
            "/output/bucket",
        ),
        (
            "pipeline-field-mappings",
            stage(
                "pipeline-field-mappings",
                SOURCE,
                DESTINATION,
                "field_mappings: []\n",
            ),
            "RNL-DOCUMENT-UNKNOWN-FIELD",
            "/field_mappings",
        ),
        (
            "linked-source",
            stage("linked-source", "source: source.yaml\n", DESTINATION, ""),
            "RNL-DOCUMENT-KIND-RETIRED",
            "/source",
        ),
    ];
    for (tag, pipeline, code, path) in cases {
        let document = "pipeline";
        let mutated = load_yaml(&pipeline);
        let kind = kind_of(&mutated);
        assert!(
            validator(kind).iter_errors(&mutated).next().is_some(),
            "{tag}: the {kind} schema must reject the document"
        );
        match runnel_core::load_pipeline(&pipeline, runnel_core::LoadScope::All, None) {
            Ok(_) => panic!("{tag}: the loader accepts a set the schema rejects"),
            Err(ValidationFailure(diagnostics)) => assert!(
                diagnostics
                    .iter()
                    .any(|d| d.code == code && d.document == document && d.path == path),
                "{tag}: expected {code} at {document} {path}, got {diagnostics:?}"
            ),
        }
    }
}

fn files_schema() -> Value {
    schema_file("pipeline")["properties"]["streams"]["items"]["properties"]["files"].clone()
}

fn files_block() -> Value {
    json!({
        "allowed_origins": ["https://media.example.com"],
        "content_types": ["audio/ogg"],
        "max_file_bytes": 1024,
        "max_run_bytes": 4096,
        "max_files_per_run": 10
    })
}

fn pipeline_with_files(files: Value) -> Value {
    let mut document = pipeline_document();
    document["streams"][0]["files"] = files;
    document
}

#[test]
fn the_raw_files_fixture_and_a_minimal_files_block_validate() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/raw-files/pipelines/survey-memos-example/pipeline.yaml");
    assert_valid(&validator("pipeline"), "pipeline", &path, &load_yaml(&path));
    assert_valid(
        &validator("pipeline"),
        "pipeline",
        Path::new("<minimal files>"),
        &pipeline_with_files(files_block()),
    );
}

#[test]
fn the_files_schema_carries_the_loader_constants() {
    use runnel_core::files::{
        FILES_BLOCK_FIELDS, FILES_TIMEOUT_FIELDS, MAX_ALLOWED_ORIGINS, MAX_CONCURRENCY,
        MAX_CONTENT_TYPES, MAX_FILE_BYTES_LIMIT, MAX_FILES_PER_RUN_LIMIT, MAX_RUN_BYTES_LIMIT,
        MAX_TIMEOUT_SECONDS, MAX_UPLOAD_CHUNK_BYTES, UPLOAD_CHUNK_QUANTUM_BYTES,
    };
    let files = files_schema();
    let properties = &files["properties"];
    assert_eq!(
        names(properties),
        FILES_BLOCK_FIELDS.iter().copied().collect(),
        "files fields"
    );
    assert_eq!(
        names(&properties["timeouts"]["properties"]),
        FILES_TIMEOUT_FIELDS.iter().copied().collect(),
        "files.timeouts fields"
    );
    assert_eq!(files["additionalProperties"], json!(false));
    let required: BTreeSet<&str> = files["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| field.as_str().unwrap())
        .collect();
    assert_eq!(
        required,
        BTreeSet::from([
            "allowed_origins",
            "content_types",
            "max_file_bytes",
            "max_run_bytes",
            "max_files_per_run"
        ])
    );
    assert_eq!(
        properties["allowed_origins"]["maxItems"],
        json!(MAX_ALLOWED_ORIGINS)
    );
    assert_eq!(
        properties["content_types"]["maxItems"],
        json!(MAX_CONTENT_TYPES)
    );
    for (field, maximum) in [
        ("max_file_bytes", MAX_FILE_BYTES_LIMIT),
        ("max_run_bytes", MAX_RUN_BYTES_LIMIT),
        ("max_files_per_run", MAX_FILES_PER_RUN_LIMIT),
        ("concurrency", MAX_CONCURRENCY),
        ("upload_chunk_bytes", MAX_UPLOAD_CHUNK_BYTES),
    ] {
        assert_eq!(
            properties[field]["maximum"],
            json!(maximum),
            "{field} maximum"
        );
    }
    assert_eq!(
        properties["upload_chunk_bytes"]["minimum"],
        json!(UPLOAD_CHUNK_QUANTUM_BYTES)
    );
    assert_eq!(
        properties["upload_chunk_bytes"]["multipleOf"],
        json!(UPLOAD_CHUNK_QUANTUM_BYTES)
    );
    for field in FILES_TIMEOUT_FIELDS {
        assert_eq!(
            properties["timeouts"]["properties"][*field]["maximum"],
            json!(MAX_TIMEOUT_SECONDS),
            "{field} maximum"
        );
    }
}

#[test]
fn invalid_files_blocks_are_rejected_by_the_schema() {
    let with = |key: &str, value: Value| {
        let mut files = files_block();
        files[key] = value;
        pipeline_with_files(files)
    };
    let without = |key: &str| {
        let mut files = files_block();
        files.as_object_mut().unwrap().remove(key);
        pipeline_with_files(files)
    };
    let cases = [
        ("origins missing", without("allowed_origins")),
        ("content types missing", without("content_types")),
        ("max_file_bytes missing", without("max_file_bytes")),
        ("max_run_bytes missing", without("max_run_bytes")),
        ("max_files_per_run missing", without("max_files_per_run")),
        ("empty origins", with("allowed_origins", json!([]))),
        (
            "http origin",
            with("allowed_origins", json!(["http://media.example.com"])),
        ),
        (
            "17 origins",
            with(
                "allowed_origins",
                json!(
                    (0..17)
                        .map(|i| format!("https://h{i}.example.com"))
                        .collect::<Vec<_>>()
                ),
            ),
        ),
        (
            "wildcard content type",
            with("content_types", json!(["audio/*"])),
        ),
        (
            "uppercase content type",
            with("content_types", json!(["Audio/Ogg"])),
        ),
        (
            "content type with parameters",
            with("content_types", json!(["audio/ogg; codecs=opus"])),
        ),
        ("zero max_file_bytes", with("max_file_bytes", json!(0))),
        ("concurrency 17", with("concurrency", json!(17))),
        (
            "chunk not a multiple of 256 KiB",
            with("upload_chunk_bytes", json!(300_000)),
        ),
        (
            "chunk below 256 KiB",
            with("upload_chunk_bytes", json!(131_072)),
        ),
        ("timeout zero", with("timeouts", json!({"idle_seconds": 0}))),
        (
            "unknown timeout",
            with("timeouts", json!({"total_seconds": 5})),
        ),
        ("unknown files field", with("follow_redirects", json!(true))),
        ("files as a list", pipeline_with_files(json!([]))),
    ];
    for (name, document) in cases {
        assert!(
            validator("pipeline").iter_errors(&document).count() > 0,
            "case `{name}` must be rejected by the pipeline schema"
        );
    }
}

/// A serve project the loader accepts, by the rules of `runnel validate --serve-project`.
fn serve_document() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "serve",
        "limits": {"max_concurrent_runs": 3, "memory_bytes": 1_073_741_824u64, "shutdown_seconds": 9},
        "classes": {"backfill": {"max_concurrent_runs": 1}},
        "pipelines": [
            {"pipeline": "frequent/pipeline.yaml"},
            {"pipeline": "dimensions/pipeline.yaml", "class": "backfill", "sha256": "ab".repeat(32)}
        ]
    })
}

#[test]
fn the_serve_schema_accepts_a_serve_project_and_rejects_what_the_reader_rejects() {
    let serve = validator("serve");
    assert_valid(
        &serve,
        "serve",
        Path::new("serve_document"),
        &serve_document(),
    );
    let rejected = [
        with_field(serve_document(), "kind", json!("pipeline")),
        with_field(serve_document(), "schedule", json!("* * * * *")),
        without_field(serve_document(), "limits"),
        with_field(serve_document(), "pipelines", json!([])),
        with_field(
            serve_document(),
            "limits",
            json!({"max_concurrent_runs": 0}),
        ),
        with_field(
            serve_document(),
            "limits",
            json!({"max_concurrent_runs": 2, "shutdown_seconds": 3601}),
        ),
        with_field(
            serve_document(),
            "classes",
            json!({"Backfill": {"max_concurrent_runs": 1}}),
        ),
        with_field(
            serve_document(),
            "pipelines",
            json!([{"pipeline": "a.yaml", "every": 30}]),
        ),
        with_field(
            serve_document(),
            "pipelines",
            json!([{"pipeline": "a.yaml", "sha256": "abc"}]),
        ),
    ];
    for document in rejected {
        assert!(
            !serve.is_valid(&document),
            "the serve schema accepted {document}"
        );
    }
}

#[test]
fn pipeline_schema_takes_blocks_and_the_fields_of_each_stream() {
    let validator = validator("pipeline");
    let mut pipeline = pipeline_document();
    assert!(validator.is_valid(&pipeline));
    // What a stream is written with belongs to its item of `streams`.
    pipeline["streams"][0]["schema"] = json!({"type": "object"});
    pipeline["streams"][0]["write_mode"] = json!("append");
    pipeline["streams"][0]["date_partitioning"] = json!(null);
    assert!(validator.is_valid(&pipeline));
    // A manifest is named by id: neither a retired `official:` name nor a path is one.
    for retired in ["official:pokeapi", "manifests/pokeapi/manifest.yaml"] {
        let mut named = pipeline.clone();
        named["source"]["manifest"] = json!(retired);
        assert!(!validator.is_valid(&named), "{retired}");
    }
    // The per-stream maps are no field of a document, with or without stages: the schema of a
    // stage's output table is in `outputs.<table>.schema` of the stage.
    let mut tables = pipeline.clone();
    tables["output"]["stream_schemas"] = json!({"pokemon_derived": {"type": "object"}});
    assert!(!validator.is_valid(&tables));
    tables["transform"] = json!({"pokemon-derived": {
        "inputs": [{"stream": "pokemon"}],
        "outputs": {"pokemon_derived": {
            "sql": "pokemon.sql",
            "primary_key": ["name"],
            "schema": {"type": "object"}
        }}
    }});
    assert!(
        !validator.is_valid(&tables),
        "the schema accepted output.stream_schemas next to a stage"
    );
    tables["output"]
        .as_object_mut()
        .unwrap()
        .remove("stream_schemas");
    assert!(
        validator.is_valid(&tables),
        "{:?}",
        validator
            .iter_errors(&tables)
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
    );
    let mut overrides = pipeline.clone();
    overrides["output"]["stream_overrides"] = json!({});
    assert!(!validator.is_valid(&overrides));
    for removed in ["pipeline_id", "manifest_policy"] {
        let mut old = pipeline.clone();
        old[removed] = json!("strict");
        assert!(!validator.is_valid(&old), "{removed}");
    }
    let mut window = pipeline.clone();
    window["commit_granularity"] = json!("window");
    assert!(validator.is_valid(&window));
    window["commit_granularity"] = json!("checkpoint");
    assert!(!validator.is_valid(&window));
}

fn pipeline_with_quality(quality: Value) -> Value {
    let mut document = pipeline_document();
    document["streams"][0]["quality"] = quality;
    document
}

/// The schema and the loader's parser agree on the `quality` block, and the schema carries the
/// limits of the loader's constants.
#[test]
fn the_quality_schema_agrees_with_the_loader() {
    let pipeline = validator("pipeline");
    let accepted = [
        json!({"min_records": {"count": 1}}),
        json!({"min_records": {"count": 1000000000000_u64, "on_fail": "warn"}}),
        json!({"not_null": {"fields": ["id", "/customer/id"], "on_fail": "fail"}}),
        json!({"freshness": {"field": "updated_at", "max_age": "PT6H"}}),
        json!({"valid_records": {}}),
        json!({"valid_records": {"max_invalid_ratio": 0}}),
        json!({"valid_records": {"max_invalid_ratio": 0.01, "on_fail": "warn"}}),
        json!({"valid_records": {"max_invalid_ratio": 1}}),
        json!({
            "min_records": {"count": 10},
            "not_null": {"fields": ["id"]},
            "freshness": {"field": "/a/b", "max_age": "P1D", "on_fail": "warn"},
            "valid_records": {"max_invalid_ratio": 0.5},
        }),
    ];
    for block in accepted {
        let document = pipeline_with_quality(block.clone());
        assert!(pipeline.is_valid(&document), "the schema refuses {block}");
        assert!(
            runnel_core::quality::QualityConfig::parse(&block, "/streams/0/quality").is_ok(),
            "the loader refuses {block}"
        );
    }
    let rejected = [
        json!({}),
        json!({"unknown": {}}),
        json!({"min_records": {"count": 0}}),
        json!({"min_records": {"count": 1000000000001_u64}}),
        json!({"min_records": {"count": 1, "on_fail": "ignore"}}),
        json!({"not_null": {"fields": []}}),
        json!({"not_null": {"fields": ["id", "id"]}}),
        json!({"freshness": {"field": "t"}}),
        json!({"freshness": {"max_age": "PT1H"}}),
        json!({"valid_records": {"max_invalid_ratio": -0.1}}),
        json!({"valid_records": {"max_invalid_ratio": 1.5}}),
        json!({"valid_records": {"max_invalid_ratio": "0.1"}}),
        json!({"valid_records": {"on_fail": "ignore"}}),
        json!({"valid_records": {"ratio": 0.1}}),
    ];
    for block in rejected {
        let document = pipeline_with_quality(block.clone());
        assert!(!pipeline.is_valid(&document), "the schema accepts {block}");
        assert!(
            runnel_core::quality::QualityConfig::parse(&block, "/streams/0/quality").is_err(),
            "the loader accepts {block}"
        );
    }
    let schema = schema_file("pipeline");
    let quality = &schema["properties"]["streams"]["items"]["properties"]["quality"]["properties"];
    assert_eq!(
        names(quality),
        runnel_core::quality::QUALITY_CHECKS
            .iter()
            .copied()
            .collect(),
        "the checks of the schema are the loader's"
    );
    assert_eq!(
        quality["min_records"]["properties"]["count"]["maximum"],
        json!(runnel_core::quality::MAX_MIN_RECORDS)
    );
    assert_eq!(
        quality["not_null"]["properties"]["fields"]["maxItems"],
        json!(runnel_core::quality::MAX_NOT_NULL_FIELDS)
    );
}

/// The manifest schema takes the same block on a stream, as the default of every Pipeline.
#[test]
fn the_manifest_schema_takes_quality_on_a_stream() {
    let text = std::fs::read_to_string(repo_root().join("schemas/runnel-manifest.schema.json"))
        .expect("the manifest schema");
    let schema: Value = serde_json::from_str(&text).expect("the manifest schema is JSON");
    let manifest = common::compile_schema(&schema);
    let document = |quality: Value| {
        json!({
            "api_version": "runnel/v1",
            "kind": "manifest",
            "id": "example",
            "version": "1.0.0",
            "base_url": "https://api.example.com",
            "streams": [{"name": "items", "path": "/items", "quality": quality}],
        })
    };
    assert!(manifest.is_valid(&document(json!({"min_records": {"count": 5}}))));
    assert!(!manifest.is_valid(&document(json!({"min_records": {"count": 0}}))));
    assert!(!manifest.is_valid(&document(json!({"other": {}}))));
    assert!(manifest.is_valid(&document(json!({"valid_records": {}}))));
    assert!(!manifest.is_valid(&document(
        json!({"valid_records": {"max_invalid_ratio": 2}})
    )));
}
