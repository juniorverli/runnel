//! `load_pipeline_with_family`: a Pipeline built in memory loads with the document of its
//! registered source family, and the blocks merge into the values the loader reads.

use crate::Diagnostic;
use crate::commit::SourceSyncMode;
use crate::destinations::{self, DestinationRegistration, ObjectDestinationContract};
use crate::execution::{ExecutionError, ExecutionOutcome};
use crate::sources::{
    SelectedSourceStream, SourceAdapter, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition,
};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{Arc, Once};

const ADAPTER: &str = "memory-test-family";
const DESTINATION: &str = "memory-test-destination";
static REGISTER: Once = Once::new();

/// A source family that reads no file and no network: its records come from the caller.
struct MemoryFamily;

impl SourceAdapter for MemoryFamily {
    fn source_type(&self) -> &'static str {
        ADAPTER
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }
        }))
    }

    fn compile_source_document(
        &self,
        _source: &Value,
        pipeline: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        let streams: Vec<SourceStreamDefinition> = pipeline
            .get("streams")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|stream| SourceStreamDefinition {
                name: stream["name"].as_str().unwrap_or_default().to_owned(),
                namespace: None,
                json_schema: None,
                supported_sync_modes: vec![SourceSyncMode::FullRefresh],
                primary_key: vec![vec!["id".to_owned()]],
                cursor_field: None,
                cursor_kind: None,
                partitioned_cursor_state: false,
            })
            .collect();
        let selected_streams = (0..streams.len())
            .map(|source_index| SelectedSourceStream {
                source_index,
                sync_mode: SourceSyncMode::FullRefresh,
            })
            .collect();
        Ok(SourceDocumentPlan {
            streams,
            selected_streams,
            adapter_plan: json!({}),
        })
    }

    fn execute(&self, _context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        Ok(ExecutionOutcome::new())
    }
}

fn register() {
    REGISTER.call_once(|| {
        destinations::register(DestinationRegistration {
            destination_type: DESTINATION,
            contract: Arc::new(ObjectDestinationContract::new(DESTINATION)),
            flags: Default::default(),
            terminal_records: None,
        })
        .expect("the test destination registers");
        crate::sources::register(Arc::new(MemoryFamily)).expect("the test family registers");
    });
}

/// The document of the memory family, as bytes. These are the bytes the family's document had when
/// it was a Source document of the retired three-document form: this test pins the digest they
/// load to, so they stay as they were written. The loader reads them as the family's own document.
fn family_document() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "api_version": "runnel/v1", "kind": "source", "id": "memory-source", "type": ADAPTER
    }))
    .expect("family bytes")
}

/// A Pipeline whose source is the memory family and whose destination is the test destination.
fn pipeline_document() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "pipeline",
        "id": "memory-pipeline",
        "source": {"manifest": ADAPTER},
        "destination": {"manifest": DESTINATION, "config": {"bucket": "memory", "format": "parquet"}},
        "streams": [{"name": "surveys", "sync_mode": "full_refresh"}],
        "output": {
            "prefix": "out",
            "write_mode": "overwrite",
            "schema": {
                "type": "object",
                "properties": {"id": {"type": "integer"}},
                "required": ["id"]
            }
        }
    })
}

fn load(pipeline: &Value, source_type: &str) -> Result<(String, String), Vec<&'static str>> {
    super::load_pipeline_with_family(
        &serde_json::to_vec(pipeline).expect("bytes"),
        Path::new("pipeline.json"),
        &family_document(),
        Path::new("family.json"),
        source_type,
    )
    .map(|loaded| (loaded.source_type, loaded.pipeline_id))
    .map_err(|failure| failure.0.iter().map(|d| d.code).collect())
}

#[test]
fn a_registered_in_memory_adapter_loads_from_bytes_alone() {
    register();
    let (adapter, pipeline_id) = load(&pipeline_document(), ADAPTER).expect("the Pipeline loads");
    assert_eq!(adapter, ADAPTER);
    assert_eq!(pipeline_id, "memory-pipeline");
}

#[test]
fn the_built_in_adapter_is_refused_by_the_bytes_entry() {
    register();
    let codes = load(&pipeline_document(), "api").expect_err("the built-in adapter refuses");
    assert_eq!(codes, ["RNL-MANIFEST-LOADING-UNSUPPORTED"]);
}

/// A Pipeline without a `destination` block compiles nothing a destination writes.
#[test]
fn a_pipeline_in_memory_without_a_destination_is_refused() {
    register();
    let mut pipeline = pipeline_document();
    pipeline.as_object_mut().unwrap().remove("destination");
    let codes = load(&pipeline, ADAPTER).expect_err("a destination is required");
    assert_eq!(codes, ["RNL-PIPELINE-DESTINATION-REQUIRED"]);
}

/// `official:` named a manifest shipped in the image. It is no manifest id: a Pipeline names a
/// manifest of its bundle.
#[test]
fn an_official_manifest_name_is_not_an_id() {
    for retired in ["official:pokeapi", "official:", "local.yaml"] {
        let mut pipeline = pipeline_document();
        pipeline["source"]["manifest"] = json!(retired);
        let errors = crate::documents::check_pipeline_blocks(&pipeline).unwrap_err();
        let found: Vec<(&str, &str)> = errors
            .iter()
            .map(|error| (error.code, error.path.as_str()))
            .collect();
        assert_eq!(found, [("RNL-DOCUMENT-ID-INVALID", "/source/manifest")]);
    }
}

#[test]
fn embedded_documents_are_refused_as_retired_kinds() {
    register();
    let directory = std::env::temp_dir().join(format!(
        "runnel-inline-documents-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(directory.join("pipelines")).unwrap();
    std::fs::create_dir_all(directory.join("manifests").join(ADAPTER)).unwrap();
    std::fs::write(
        directory
            .join("manifests")
            .join(ADAPTER)
            .join("manifest.yaml"),
        format!("kind: {ADAPTER}\n"),
    )
    .unwrap();
    let pipeline = pipeline_document();
    let written_path = directory.join("pipelines/written.yaml");
    std::fs::write(&written_path, serde_json::to_vec(&pipeline).unwrap()).unwrap();
    crate::load_pipeline(&written_path, crate::LoadScope::All, None).unwrap();
    let inline_path = directory.join("pipelines/inline.yaml");
    for field in ["source", "destination"] {
        let mut inline = pipeline.clone();
        inline[field] = if field == "source" {
            serde_json::from_slice(&family_document()).unwrap()
        } else {
            json!({
                "api_version": "runnel/v1", "kind": "destination", "id": "memory-destination",
                "type": DESTINATION, "bucket": "memory", "format": "parquet"
            })
        };
        std::fs::write(&inline_path, serde_json::to_vec(&inline).unwrap()).unwrap();
        let errors = crate::load_pipeline(&inline_path, crate::LoadScope::All, None)
            .err()
            .expect("an embedded document is not a block")
            .0;
        // An embedded Source or Destination document is the retired kind, written where the block
        // goes: refused with what to do instead.
        let found: Vec<(&str, String)> = errors
            .iter()
            .map(|error| (error.code, error.path.clone()))
            .collect();
        assert_eq!(
            found,
            [("RNL-DOCUMENT-KIND-RETIRED", format!("/{field}/kind"))],
            "{errors:?}"
        );
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn prefixes_belong_to_the_output_block_alone() {
    register();
    let mut pipeline = pipeline_document();
    pipeline["output"]["table_prefix"] = json!("new_table");
    pipeline["output"]["raw_path"] = json!("surveys");

    crate::documents::check_pipeline_blocks(&pipeline).unwrap();
    let composed = crate::documents::merge_pipeline_blocks(&pipeline, DESTINATION);
    assert_eq!(composed.destination["prefix"], "out");
    assert_eq!(composed.destination["table_prefix"], "new_table");
    assert_eq!(composed.destination["raw_path"], "surveys");

    for field in ["prefix", "table_prefix", "raw_path"] {
        let mut invalid = pipeline.clone();
        invalid["output"][field] = json!(42);
        let errors = crate::documents::check_pipeline_blocks(&invalid).unwrap_err();
        assert!(
            errors
                .iter()
                .any(|error| error.code == "RNL-DOCUMENT-OUTPUT-PREFIX-INVALID"
                    && error.path == format!("/output/{field}"))
        );
        let mut misplaced = pipeline.clone();
        misplaced["destination"]["config"][field] = json!("legacy");
        let errors = crate::documents::check_pipeline_blocks(&misplaced).unwrap_err();
        assert!(
            errors
                .iter()
                .any(|error| error.code == "RNL-DOCUMENT-FIELD-MISPLACED"
                    && error.document == "pipeline"
                    && error.path == format!("/destination/config/{field}"))
        );
    }
}

#[test]
fn what_a_stream_is_written_with_moves_to_the_merged_destination() {
    register();
    let mut pipeline = pipeline_document();
    let schema = json!({"type": "object", "properties": {"name": {"type": "string"}}});
    pipeline["streams"][0]["schema"] = schema.clone();
    pipeline["streams"][0]["write_mode"] = json!("append");
    pipeline["streams"][0]["date_partitioning"] = json!(null);

    crate::documents::check_pipeline_blocks(&pipeline).unwrap();
    let composed = crate::documents::merge_pipeline_blocks(&pipeline, DESTINATION);
    assert_eq!(composed.destination["stream_schemas"]["surveys"], schema);
    assert_eq!(
        composed.destination["stream_overrides"]["surveys"],
        json!({"write_mode": "append", "date_partitioning": null})
    );
    assert_eq!(
        composed.pipeline["streams"],
        json!([{"name": "surveys", "sync_mode": "full_refresh"}])
    );

    // The per-stream maps are no field of a document: only a transform or enrich pipeline
    // names its output tables in `output.stream_schemas`.
    for field in ["stream_schemas", "stream_overrides"] {
        let mut old = pipeline.clone();
        old["output"][field] = json!({"surveys": {}});
        let errors = crate::documents::check_pipeline_blocks(&old).unwrap_err();
        assert!(
            errors
                .iter()
                .any(|error| error.code == "RNL-DOCUMENT-FIELD-MISPLACED"
                    && error.path == format!("/output/{field}")),
            "{field}"
        );
    }
    let mut derived = pipeline.clone();
    derived["transform"] = json!({"outputs": {}});
    derived["output"]["stream_schemas"] = json!({"surveys_derived": schema});
    crate::documents::check_pipeline_blocks(&derived).unwrap();
    let composed = crate::documents::merge_pipeline_blocks(&derived, DESTINATION);
    assert_eq!(
        composed.destination["stream_schemas"]["surveys_derived"],
        schema
    );
}

/// The manifest's `kind` selects the source type: the HTTP manifest reads as the built-in source, a
/// registered family's kind as that family. A document in the Airbyte declarative format is
/// refused in every build: it is input to the importer only.
#[test]
fn the_manifest_kind_selects_the_source_type() {
    register();
    let path = Path::new("manifests/x/manifest.yaml");
    let type_of = |text: &str| super::source_type_of_manifest(text.as_bytes(), path);
    assert_eq!(
        type_of("api_version: runnel/v1\nkind: manifest\n").unwrap(),
        "api"
    );
    // The format the importer reads is not a manifest the loader runs. A build without the importer
    // says the type is not compiled; a build with it refuses the document as invalid.
    #[cfg(feature = "airbyte-import")]
    assert_eq!(
        type_of("type: DeclarativeSource\n").unwrap_err().0[0].code,
        "RNL-MANIFEST-INVALID"
    );
    #[cfg(not(feature = "airbyte-import"))]
    assert_eq!(
        type_of("type: DeclarativeSource\n").unwrap_err().0[0].code,
        "RNL-TYPE-NOT-COMPILED"
    );
    assert_eq!(type_of(&format!("kind: {ADAPTER}\n")).unwrap(), ADAPTER);
    let refused = type_of("kind: no-such-family\n").unwrap_err();
    assert_eq!(refused.0[0].code, "RNL-SOURCE-TYPE-UNSUPPORTED");
    assert_eq!(refused.0[0].path, "/source/manifest");
}

/// What of a load carries a family's identity: the semantic digest of its document, the digest of
/// its cursor definitions, and the cursor identity of each selected stream. The family document is
/// given as the manifest of a Pipeline with blocks is: its bytes reach the loader as they are,
/// whatever top-level fields they hold.
fn family_identity(manifest: &[u8]) -> String {
    let loaded = super::load_pipeline_with_family(
        &serde_json::to_vec(&pipeline_document()).expect("bytes"),
        Path::new("pipelines/memory.json"),
        manifest,
        Path::new("manifests/memory/manifest.yaml"),
        ADAPTER,
    )
    .unwrap_or_else(|failure| panic!("the documents load: {:?}", failure.0));
    let cursor = loaded.plan.cursor_identity_of(0);
    format!(
        "{}\n{}\n{cursor:?}",
        loaded.report.source_semantic_sha256, loaded.report.cursor_definition_sha256
    )
}

/// A family document that gains a `config_schema` keeps the digest it has without one, so
/// every checkpoint written before the schema was added is still accepted.
#[test]
fn u4_t7_the_family_identity_leaves_config_schema_out() {
    register();
    let source = family_document();
    let without = family_identity(&source);

    let mut document: Value = serde_json::from_slice(&source).expect("the source document");
    document["config_schema"] = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {"batch_size": {"type": "integer", "minimum": 1}}
    });
    let with = family_identity(&serde_json::to_vec(&document).expect("bytes"));
    assert_eq!(with, without);

    // Equal to the digest the document had before `config_schema` existed.
    assert_eq!(
        without.lines().next(),
        Some("2e06811126a0d819ad4bf5c924418c4ceb7547ccef18037def5bdc0eeaca0da2"),
        "the digest of the document without config_schema is the one it had before the key existed"
    );
}

/// The Pipeline built in memory, with the family document attached, loads to the merged
/// values its blocks spell: the adapter the destination block names, the source's values in the
/// pipeline and the destination's values, the output block and the adapter type in the destination.
#[test]
fn a_pipeline_in_memory_with_its_family_loads_to_the_merged_values() {
    register();
    let blocks = pipeline_document();
    let new = super::load_pipeline_with_family(
        &serde_json::to_vec(&blocks).expect("bytes"),
        Path::new("derived-pipeline.json"),
        &family_document(),
        Path::new("derived-source.json"),
        ADAPTER,
    )
    .unwrap_or_else(|failure| panic!("the Pipeline loads: {:?}", failure.0));

    assert_eq!(new.source_type, ADAPTER);
    assert_eq!(new.destination_type, DESTINATION);
    let merged = crate::documents::merge_pipeline_blocks(&blocks, DESTINATION);
    assert_eq!(
        serde_json::from_slice::<Value>(&new.pipeline_bytes).unwrap(),
        json!({
            "id": "memory-pipeline",
            "streams": [{"name": "surveys", "sync_mode": "full_refresh"}]
        })
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&new.pipeline_bytes).unwrap(),
        merged.pipeline
    );
    let destination: Value = serde_json::from_slice(&new.destination_bytes).unwrap();
    for (field, value) in [
        ("type", json!(DESTINATION)),
        ("bucket", json!("memory")),
        ("format", json!("parquet")),
        ("prefix", json!("out")),
        ("write_mode", json!("overwrite")),
    ] {
        assert_eq!(destination[field], value, "{field}");
    }

    // A type that no adapter registered is refused, and so is the built-in HTTP type.
    for refused in ["no-such-family", "api"] {
        assert!(load(&blocks, refused).is_err(), "{refused}");
    }
}
