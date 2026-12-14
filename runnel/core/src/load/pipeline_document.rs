//! Loads a Pipeline document. Its `source` and `destination` blocks name a source manifest and a
//! destination manifest by id and carry the values that fill them. The loader merges the blocks into
//! the pipeline and destination values the validation and compilation steps read, so every
//! check and digest applies to one shape and no state identity depends on the form of the document.
//!
//! A source manifest id resolves to `<bundle>/manifests/<id>/manifest.yaml` only, where the bundle is
//! the parent of the nearest directory named `pipelines` above the Pipeline file. A destination
//! manifest id resolves to the catalog compiled into the binary only.
//!
//! The retired three-document form (a `kind: source` or `kind: destination` document, or a
//! Pipeline that links one by file name) is refused with `RNL-DOCUMENT-KIND-RETIRED`.
use super::*;
use crate::destinations::{DynClock, DynHttp, DynSecrets};
use crate::documents::{
    check_pipeline_blocks, destination_secret_names, merge_pipeline_blocks, retired_document_kind,
    retired_form_diagnostic,
};
use crate::sources::SourceType;

/// How much of the source a load compiles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoadScope {
    /// Every stream the manifest declares: what `validate` checks.
    All,
    /// The streams the pipeline selects and the streams they depend on: what a run executes.
    Selected,
}

/// The ports a load uses to resolve HTTP dynamic streams, and the limits that bound it.
pub struct LoadPorts<'a> {
    pub http: &'a mut dyn execution::HttpPort,
    pub secrets: &'a mut dyn execution::SecretPort,
    pub clock: &'a mut dyn execution::Clock,
    pub limits: &'a execution::Limits,
}

/// Load a Pipeline document, with the manifests its `source` and `destination` blocks name, as
/// one configuration. This is the one entry for a pipeline.
///
/// Without `ports` the load is offline: a source with HTTP dynamic streams is validated and
/// compiled up to the resolver, and its plan says it still needs resolution. With `ports` the
/// transport resolves those streams, after the complete offline preflight.
pub fn load_pipeline(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load_with(path, scope, ports, None)
}

/// [`load_pipeline`] with the pipeline's stream selection narrowed to the one stream `stream`
/// names (`name`, or `namespace/name`), as `repair` needs: a repair is one stream's run, and its plan
/// selects that stream alone. The stream keeps its selection entry as written, so its cursor and
/// output identities are those of the full pipeline. A selection that does not hold the stream is
/// left as it is: the caller's own check refuses it with the stream named.
pub fn load_pipeline_stream(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
    stream: &str,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let selected_only = scope == LoadScope::Selected;
    let mut merged = read_pipeline(path, None)?;
    require_destination(&merged)?;
    let identity = Identity::of(&merged);
    let written =
        written::Written::of(&merged.pipeline).with_blocks(merged.destination_secrets.clone());
    narrow_to_stream(&mut merged, stream)?;
    load_merged(merged, selected_only, ports)
        .map(|loaded| identity.apply(loaded))
        .map_err(|failure| written.locate(failure))
}

/// Keep the one selection entry that names `label` in the merged pipeline, when there is one.
fn narrow_to_stream(merged: &mut Merged, label: &str) -> Result<(), ValidationFailure> {
    let wanted = crate::commit::stream_key_of_label(label);
    let Some(selections) = merged
        .pipeline
        .get_mut("streams")
        .and_then(Value::as_array_mut)
    else {
        return Ok(());
    };
    let kept = selections
        .iter()
        .filter(|selection| {
            let name = selection.get("name").and_then(Value::as_str);
            let namespace = selection.get("namespace").and_then(Value::as_str);
            name.is_some_and(|name| crate::commit::stream_key(namespace, name) == wanted)
        })
        .cloned()
        .collect::<Vec<_>>();
    if kept.is_empty() {
        return Ok(());
    }
    *selections = kept;
    merged.pipeline_bytes = canonical(&merged.pipeline)?;
    Ok(())
}

/// [`load_pipeline`] for commands that only read or validate the source (`validate`, `read`,
/// `discover`, `check`, `dry-run`, `pipeline create`): a Pipeline without a `destination`
/// block loads its source side alone, with an empty `destination_type`.
pub fn load_pipeline_for_source(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let selected_only = scope == LoadScope::Selected;
    let merged = read_pipeline(path, None)?;
    let identity = Identity::of(&merged);
    let written =
        written::Written::of(&merged.pipeline).with_blocks(merged.destination_secrets.clone());
    let loaded = if merged.has_destination {
        load_merged(merged, selected_only, ports)
    } else {
        load_source_only(merged, selected_only, ports)
    };
    loaded
        .map(|loaded| identity.apply(loaded))
        .map_err(|failure| written.locate(failure))
}

/// [`load_pipeline`], reading the stage `stage` of the Pipeline as the Pipeline when it has
/// one: the Pipeline a companion reads over a `view` or `files` source (see [`load_stage`]).
fn load_with(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
    stage: Option<(crate::transform::Tool, &str)>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let selected_only = scope == LoadScope::Selected;
    let merged = read_pipeline(path, stage)?;
    require_destination(&merged)?;
    let identity = Identity::of(&merged);
    let written =
        written::Written::of(&merged.pipeline).with_blocks(merged.destination_secrets.clone());
    load_merged(merged, selected_only, ports)
        .map(|loaded| identity.apply(loaded))
        .map_err(|failure| written.locate(failure))
}

/// Loads the merged values. Its diagnostics name them, not the documents as written.
fn load_merged(
    merged: Merged,
    selected_only: bool,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    if merged.source_type != SourceType::API.as_str() {
        load_registered(merged)
    } else if let Some(ports) = ports {
        http_dynamic::load_merged_documents_with_ports(
            merged.source_bytes,
            &merged.source_path,
            merged.pipeline_bytes,
            &merged.pipeline_path,
            merged.destination_bytes,
            &merged.destination_path,
            &mut DynHttp(ports.http),
            &mut DynSecrets(ports.secrets),
            &mut DynClock(ports.clock),
            ports.limits,
            selected_only,
        )
    } else {
        load_merged_documents(
            merged.source_bytes,
            &merged.source_path,
            merged.pipeline_bytes,
            &merged.pipeline_path,
            merged.destination_bytes,
            &merged.destination_path,
            selected_only,
        )
    }
}

/// Loads a Pipeline that carries no `destination` block: compiles the source side only.
fn load_source_only(
    merged: Merged,
    selected_only: bool,
    ports: Option<LoadPorts<'_>>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    if merged.source_type != SourceType::API.as_str() {
        return load_registered(merged);
    }
    let source_sha256 = sha256(&merged.source_bytes);
    let source_doc = parse_document(&merged.source_bytes, "source", &merged.source_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let source_semantic_sha256 =
        semantic_sha256(&source_doc).map_err(|error| ValidationFailure(vec![error]))?;
    let pipeline_semantic_sha256 =
        semantic_sha256(&merged.pipeline).map_err(|error| ValidationFailure(vec![error]))?;
    let loaded = match ports {
        Some(ports) if selected_only => load_source_read_with_ports(
            &merged.source_path,
            merged.pipeline.clone(),
            &mut DynHttp(ports.http),
            &mut DynSecrets(ports.secrets),
            &mut DynClock(ports.clock),
            ports.limits,
        )?,
        Some(ports) => load_source_execution_with_ports(
            &merged.source_path,
            merged.pipeline.clone(),
            &mut DynHttp(ports.http),
            &mut DynSecrets(ports.secrets),
            &mut DynClock(ports.clock),
            ports.limits,
        )?,
        None => load_source_execution(&merged.source_path, merged.pipeline.clone())?,
    };
    let selected_streams = loaded.plan.selected_stream_keys().len();
    let selections = merged
        .pipeline
        .get("streams")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let cursor_definition_sha256 = cursor_identity(&source_doc, &selections)
        .and_then(|digest| crate::validation::bind_source_identity(&merged.pipeline, digest))
        .unwrap_or_default();
    let mut plan = loaded.plan;
    let report = ValidationReport {
        manifest_policy: loaded.manifest_policy,
        applied_overlay: loaded.applied_overlay,
        source_type: merged.source_type.clone(),
        dynamic_source_origin: false,
        source_sha256: source_sha256.clone(),
        source_semantic_sha256: source_semantic_sha256.clone(),
        pipeline_sha256: merged.pipeline_sha256.clone(),
        pipeline_semantic_sha256: pipeline_semantic_sha256.clone(),
        destination_sha256: String::new(),
        destination_semantic_sha256: String::new(),
        cursor_definition_sha256,
        selected_streams,
        ignored_streams: loaded.ignored_streams,
    };
    plan.set_manifest_inputs(commit::ManifestInputs {
        schema_version: commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256,
        source_semantic_sha256,
        pipeline_sha256: merged.pipeline_sha256.clone(),
        pipeline_semantic_sha256,
        destination_sha256: String::new(),
        destination_semantic_sha256: String::new(),
        source_type: Some(merged.source_type.clone()),
        destination_type: String::new(),
        destination_bucket: String::new(),
        selected_streams,
        selected_stream_names: plan.selected_stream_keys().to_vec(),
        runtime_execution_id: None,
    });
    Ok(ValidatedConfiguration {
        report,
        plan,
        pipeline_id: loaded.pipeline_id,
        source_bytes: merged.source_bytes,
        pipeline_bytes: merged.pipeline_bytes,
        destination_bytes: Vec::new(),
        output_identity: mapping::OutputIdentity {
            schema: String::new(),
            format: String::new(),
        },
        destination_type: String::new(),
        commit_granularity: CommitGranularity::from_pipeline(&merged.pipeline),
        source_type: merged.source_type,
        external_destination: None,
        object_destination: None,
        resolver_secret_pins: loaded.resolver_secret_pins,
        resolver_report: loaded.resolver_report,
        resolver_elapsed: loaded.resolver_elapsed,
        pipeline_dir: None,
        normalized_config: Value::Null,
    })
}

/// A Pipeline without a `destination` block is read, discovered, checked and sampled; a load
/// that compiles what the destination writes needs the block.
fn require_destination(merged: &Merged) -> Result<(), ValidationFailure> {
    if merged.has_destination {
        return Ok(());
    }
    Err(ValidationFailure(vec![diagnostic(
        "RNL-PIPELINE-DESTINATION-REQUIRED",
        "pipeline",
        "/destination",
        "This command writes to or reads from a destination, and the Pipeline has no destination block. Add one with runnel pipeline create --destination; read, discover, check and dry-run need none.",
    )]))
}

/// A Pipeline document with its blocks merged.
struct Merged {
    source_type: String,
    /// Whether the Pipeline has a `destination` block. Without one the destination values below
    /// are empty and only the source side is read.
    has_destination: bool,
    destination_type: String,
    /// The manifest the `source` block names, unchanged.
    source_path: PathBuf,
    source_bytes: Vec<u8>,
    /// The merged values, canonical JSON, under a `.json` path for the parser.
    pipeline_path: PathBuf,
    pipeline_bytes: Vec<u8>,
    destination_path: PathBuf,
    destination_bytes: Vec<u8>,
    pipeline: Value,
    /// The digest of the Pipeline document's bytes as written, and that of the merged
    /// destination's bytes: a Pipeline has no Destination document to digest.
    pipeline_sha256: String,
    destination_sha256: String,
    /// The names the Pipeline writes under `destination.secrets`: where a diagnostic of the
    /// merged destination belongs in the document as written.
    destination_secrets: Vec<String>,
}

/// The document digests and adapter identity a load reports.
struct Identity {
    source_type: String,
    pipeline_sha256: String,
    destination_sha256: String,
}

impl Identity {
    fn of(composed: &Merged) -> Self {
        Self {
            source_type: composed.source_type.clone(),
            pipeline_sha256: composed.pipeline_sha256.clone(),
            destination_sha256: composed.destination_sha256.clone(),
        }
    }

    /// Report the Pipeline and Destination document bytes, not the merged bytes.
    fn apply(self, mut loaded: ValidatedConfiguration) -> ValidatedConfiguration {
        loaded.source_type = self.source_type.clone();
        loaded.report.source_type = self.source_type.clone();
        loaded.plan.set_source_type(self.source_type);
        loaded.report.pipeline_sha256 = self.pipeline_sha256.clone();
        loaded.report.destination_sha256 = self.destination_sha256.clone();
        let mut inputs = loaded.plan.manifest_inputs().clone();
        inputs.pipeline_sha256 = self.pipeline_sha256;
        inputs.destination_sha256 = self.destination_sha256;
        loaded.plan.set_manifest_inputs(inputs);
        loaded
    }
}

/// Whether a stage reads the source itself, as it is: a `view` or `files` source describes data at
/// rest. Any other source extracts, and a stage reads the Pipeline's committed view.
fn reads_in_place(source_type: &str) -> bool {
    matches!(source_type, "view" | "files")
}

/// The first stage a Pipeline writes in a map of stages: a Runnel Transform one, else a Runnel Enrich one.
fn first_stage(pipeline: &Value) -> Option<(crate::transform::Tool, String)> {
    crate::transform::Tool::ALL.into_iter().find_map(|tool| {
        crate::transform::stages(pipeline, tool)
            .into_iter()
            .find_map(|entry| Some((tool, entry.id?.to_owned())))
    })
}

/// The most Pipeline files of a bundle the checks across files read.
const MAX_BUNDLE_PIPELINES: usize = 1024;

/// The other Pipeline files of the bundle of `path`, each with its path from the bundle: every
/// `pipelines/<name>.yaml` and `pipelines/<name>/pipeline.yaml`. A file that does not parse
/// is left to its own load.
fn bundle_pipelines(path: &Path) -> Vec<(String, Value)> {
    let Some(bundle) = bundle_root(path) else {
        return Vec::new();
    };
    let own = std::fs::canonicalize(path).ok();
    let mut files = Vec::new();
    for entry in std::fs::read_dir(bundle.join("pipelines"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let candidate = entry.path();
        let file = if candidate.is_dir() {
            candidate.join("pipeline.yaml")
        } else {
            candidate
        };
        let is_yaml = file
            .extension()
            .is_some_and(|extension| extension == "yaml" || extension == "yml");
        if is_yaml && file.is_file() && std::fs::canonicalize(&file).ok() != own {
            files.push(file);
        }
    }
    files.sort();
    files.truncate(MAX_BUNDLE_PIPELINES);
    files
        .into_iter()
        .filter_map(|file| {
            let (_, value) = read_document(&file, "pipeline").ok()?;
            (value.get("kind").and_then(Value::as_str) == Some("pipeline")).then(|| {
                let shown = file.strip_prefix(&bundle).unwrap_or(&file);
                (shown.display().to_string(), value)
            })
        })
        .collect()
}

fn read_pipeline(
    path: &Path,
    stage: Option<(crate::transform::Tool, &str)>,
) -> Result<Merged, ValidationFailure> {
    let (pipeline_document, pipeline) = read_document(path, "pipeline")?;
    if retired_document_kind(&pipeline).is_some() {
        return Err(ValidationFailure(vec![retired_form_diagnostic("/kind")]));
    }
    // A mapping of another kind, or of none, is not read as a Pipeline: the kind is the one
    // thing to say about it.
    if pipeline.is_object() && pipeline.get("kind").and_then(Value::as_str) != Some("pipeline") {
        return Err(ValidationFailure(vec![Diagnostic {
            code: "RNL-DOCUMENT-KIND-INVALID",
            document: "pipeline",
            path: "/kind".to_owned(),
            message: "Document kind is missing, unknown, or not the expected kind.",
            http_error: None,
        }]));
    }
    // The stages of a Pipeline are checked as written, and the extraction is read without them:
    // editing a stage must not change what identifies the extraction.
    let written = pipeline.clone();
    let read = |extraction: Value| read_pipeline_blocks(path, &pipeline_document, extraction);
    let merged = match stage {
        Some((tool, id)) => {
            read(crate::transform::in_place(&written, tool, id).map_err(ValidationFailure)?)?
        }
        None => {
            let mut extraction = pipeline;
            crate::transform::strip_mapped(&mut extraction);
            let merged = read(extraction)?;
            // A `view` or `files` source extracts nothing: its Pipeline is the companion of its
            // stages. It is read as its first stage, so that what is checked is something a tool
            // runs, and `runnel run` refuses it as it refuses the old block.
            match first_stage(&written).filter(|_| reads_in_place(&merged.source_type)) {
                Some((tool, id)) => read(
                    crate::transform::in_place(&written, tool, &id).map_err(ValidationFailure)?,
                )?,
                None => merged,
            }
        }
    };
    let mut errors = Vec::new();
    crate::transform::check_stages(&written, Some(&merged.source_type), &mut errors);
    if first_stage(&written).is_some() {
        let view = (merged.source_type == "view")
            .then(|| parse_document(&merged.source_bytes, "source", &merged.source_path).ok())
            .flatten();
        crate::transform::check_bundle(
            &written,
            view.as_ref().and_then(|view| view.get("origin")),
            &bundle_pipelines(path),
            &mut errors,
        );
    }
    if errors.is_empty() {
        Ok(merged)
    } else {
        Err(ValidationFailure(errors))
    }
}

/// The source side of a Pipeline document, for a command that reads the source and annotates its
/// manifest: the manifest file the Pipeline names, and the merged pipeline the source loader
/// takes (the selection with the source's `config`, `secrets` and `network`). The document goes
/// through the same reading as [`load_pipeline`], so its values are checked against both
/// `config_schema`s before anything is contacted.
pub fn read_pipeline_source(path: &Path) -> Result<(PathBuf, Value), ValidationFailure> {
    let merged = read_pipeline(path, None)?;
    Ok((merged.source_path, merged.pipeline))
}

/// A Pipeline with `source` and `destination` blocks: both manifests are resolved by id, and the
/// blocks are merged into the pipeline and destination values.
fn read_pipeline_blocks(
    path: &Path,
    pipeline_document: &[u8],
    pipeline: Value,
) -> Result<Merged, ValidationFailure> {
    let ids = check_pipeline_blocks(&pipeline).map_err(ValidationFailure)?;
    // The blocks are read through the one resolver the MCP server confines paths with, so the load
    // and the confinement follow the same bundle and catalog rules.
    let resolved = resolve_pipeline_blocks(path, &pipeline);
    let manifest = existing_source_manifest(
        resolved
            .as_ref()
            .and_then(|blocks| blocks.source_manifest_path.clone()),
    )
    .map_err(|d| ValidationFailure(vec![d]))?;
    let source_bytes = read_config_file(&manifest, "source")?;
    let source_type = source_type_of_manifest(&source_bytes, &manifest)?;
    let destination = match &ids.destination {
        Some(id) => Some(destination_manifest(id).map_err(|d| ValidationFailure(vec![d]))?),
        None => None,
    };
    check_block_values(
        &pipeline,
        &ids,
        &source_bytes,
        &manifest,
        destination.as_ref().map(|(schema, _)| schema),
    )?;
    let destination_type = destination.map(|(_, connector)| {
        resolved
            .and_then(|blocks| blocks.destination_type)
            .unwrap_or(connector)
    });
    merged_from_blocks(
        path,
        pipeline_document,
        pipeline,
        source_type,
        manifest,
        source_bytes,
        destination_type,
    )
}

/// The merged values of a Pipeline with blocks, once both manifests are in hand.
fn merged_from_blocks(
    path: &Path,
    pipeline_document: &[u8],
    pipeline: Value,
    source_type: String,
    source_path: PathBuf,
    source_bytes: Vec<u8>,
    destination_type: Option<String>,
) -> Result<Merged, ValidationFailure> {
    let has_destination = destination_type.is_some();
    let destination_type = destination_type.unwrap_or_default();
    let merged = merge_pipeline_blocks(&pipeline, &destination_type);
    let destination_bytes = canonical(&merged.destination)?;
    // The destination's own document does not exist: its relative `path` of a local destination
    // binds to the Pipeline's directory.
    let directory = path.parent().unwrap_or_else(|| Path::new("."));
    Ok(Merged {
        source_type,
        has_destination,
        destination_type,
        source_path,
        source_bytes,
        pipeline_path: path.with_extension("json"),
        pipeline_bytes: canonical(&merged.pipeline)?,
        destination_path: directory.join("destination.json"),
        destination_sha256: if has_destination {
            sha256(&destination_bytes)
        } else {
            String::new()
        },
        destination_bytes,
        pipeline: merged.pipeline,
        pipeline_sha256: sha256(pipeline_document),
        destination_secrets: destination_secret_names(&pipeline),
    })
}

/// Load a Pipeline with blocks that is built in memory, with the document of its source family
/// attached: no file is read and no manifest is resolved by id. The destination block names the
/// adapter that writes it, by type, as the destination manifest of a bundle does.
///
/// This is the entry of a tool that derives tables from another Pipeline's rows (Runnel Transform, Runnel Enrich):
/// each output table is one Pipeline built as a value, and the family document is the one the
/// source adapter compiles. The values are those of the Pipeline; no `config_schema` is read,
/// because the Pipeline that holds them was checked when it was loaded.
pub fn load_pipeline_with_family(
    pipeline: &[u8],
    pipeline_path: &Path,
    family: &[u8],
    family_path: &Path,
    source_type: &str,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let value = parse_document(pipeline, "pipeline", pipeline_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let ids = check_pipeline_blocks(&value).map_err(ValidationFailure)?;
    if !sources::supports(source_type) || source_type == SourceType::API.as_str() {
        return Err(ValidationFailure(vec![diagnostic(
            "RNL-MANIFEST-LOADING-UNSUPPORTED",
            "pipeline",
            "/source/manifest",
            "Only a registered source type loads from a Pipeline in memory.",
        )]));
    }
    let merged = merged_from_blocks(
        pipeline_path,
        pipeline,
        value,
        source_type.to_owned(),
        family_path.to_path_buf(),
        family.to_vec(),
        ids.destination,
    )?;
    require_destination(&merged)?;
    let written =
        written::Written::of(&merged.pipeline).with_blocks(merged.destination_secrets.clone());
    load_registered(merged).map_err(|failure| written.locate(failure))
}

/// Load the Pipeline a companion reads: the stage `wanted` (the only stage of the tool when none
/// is named) of the Pipeline document at `path`.
///
/// A Pipeline that holds the old single block is the companion itself, and loads as
/// [`load_pipeline`] loads it. A Pipeline that holds a map of stages loads as the extraction
/// loads, and the stage is rebuilt from it: the stage's id replaces the Pipeline's, and the
/// Pipeline a stage reads is its own committed view (a `view` source over the id, the store and the
/// prefix of the Pipeline), or the source itself when that is a `view` or `files` source. The
/// loaded configuration is equal to the one the separate companion Pipeline gave, so the state a
/// companion keeps (its pointer, its outputs, its runs) is the same.
pub fn load_stage(
    path: &Path,
    tool: crate::transform::Tool,
    wanted: Option<&str>,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let (_, raw) = read_document(path, "pipeline")?;
    let entries = crate::transform::stages(&raw, tool);
    crate::transform::note_stage(tool, None);
    let not_found = |code: &'static str| {
        ValidationFailure(vec![diagnostic(
            code,
            "pipeline",
            format!("/{}", tool.key()),
            if code == "RNL-STAGE-REQUIRED" {
                "The Pipeline holds several stages of this tool: name one with --stage."
            } else {
                "The Pipeline holds no such stage."
            },
        )])
    };
    // A Pipeline without a block is loaded as it is: the caller reports that it has no stage.
    if entries.is_empty()
        || entries
            .first()
            .is_some_and(|entry| entry.form == crate::transform::Form::Legacy)
    {
        let loaded = load_pipeline(path, LoadScope::All, None)?;
        return match wanted {
            Some(wanted) if entries.is_empty() || wanted != loaded.pipeline_id => {
                Err(not_found("RNL-STAGE-NOT-FOUND"))
            }
            _ => Ok(loaded),
        };
    }
    let entry = crate::transform::select(&raw, tool, wanted).map_err(not_found)?;
    let id = entry.id.unwrap_or_default().to_owned();
    crate::transform::note_stage(tool, Some(&id));
    let remap = |errors| ValidationFailure(crate::transform::remap_all(tool, &id, errors));
    if reads_in_place(&read_pipeline(path, None)?.source_type) {
        return load_with(path, LoadScope::All, None, Some((tool, &id)))
            .map_err(|failure| remap(failure.0));
    }
    let loaded = load_pipeline(path, LoadScope::All, None)?;
    let mut merged: Value = serde_json::from_slice(&loaded.pipeline_bytes)
        .map_err(|_| not_found("RNL-STAGE-NOT-FOUND"))?;
    for tool in crate::transform::Tool::ALL {
        if let Some(stages) = raw.get(tool.key()) {
            merged[tool.key()] = stages.clone();
        }
    }
    let destination: Value = serde_json::from_slice(&loaded.destination_bytes)
        .map_err(|_| not_found("RNL-STAGE-NOT-FOUND"))?;
    let companion = crate::transform::companion(&merged, &destination, tool, &id).map_err(remap)?;
    let destination_type = loaded.destination_type.clone();
    let mut pipeline = companion.pipeline;
    pipeline["source"] = json!({"manifest": "runnel-view"});
    let mut config = companion
        .destination
        .as_object()
        .cloned()
        .unwrap_or_default();
    for key in ["api_version", "kind", "id", "type"] {
        config.remove(key);
    }
    pipeline["destination"] = json!({"manifest": destination_type, "config": config});
    let origin = canonical(&companion.origin)?;
    let pipeline = canonical(&pipeline)?;
    load_pipeline_with_family(
        &pipeline,
        path,
        &origin,
        &path.with_file_name("origin.yaml"),
        "view",
    )
    .map_err(|failure| ValidationFailure(crate::transform::remap_all(tool, &id, failure.0)))
}

/// The value check for both blocks, and the two defects a native manifest can have in
/// its `config_schema`. It runs on every load of a Pipeline, so a hand-edited Pipeline cannot
/// pass around the check made at creation.
fn check_block_values(
    pipeline: &Value,
    ids: &crate::documents::BlockManifests,
    source_bytes: &[u8],
    source_path: &Path,
    destination: Option<&Value>,
) -> Result<(), ValidationFailure> {
    let mut found = Vec::new();
    // A native manifest and a family document both carry `config_schema`; only the manifest has
    // templates that read it.
    if let Ok(source) = parse_document(source_bytes, "source", source_path) {
        if let Some(schema) = source.get("config_schema") {
            found.extend(super::values::check_config_schema_closed(schema));
        }
        if source.get("kind").and_then(Value::as_str) == Some("manifest") {
            found.extend(super::values::check_config_keys_declared(&source));
        }
    }
    let mut blocks = vec![(super::values::ValueRole::Source, &ids.source, "source")];
    if let Some(id) = &ids.destination {
        blocks.push((super::values::ValueRole::Destination, id, "destination"));
    }
    for (role, id, block) in blocks {
        let manifest = match role {
            super::values::ValueRole::Source => {
                parse_document(source_bytes, "source", source_path).ok()
            }
            super::values::ValueRole::Destination => destination.cloned(),
        };
        let Some(schema) = manifest.as_ref().and_then(|m| m.get("config_schema")) else {
            continue;
        };
        let empty = serde_json::Map::new();
        let part = |key: &str| {
            pipeline
                .pointer(&format!("/{block}/{key}"))
                .and_then(Value::as_object)
                .unwrap_or(&empty)
        };
        // The manifest's `config_normalization` runs first, so the check sees the config a run
        // reads. A rule that cannot be applied is reported by the load that applies it.
        let normalized = match (role, manifest.as_ref()) {
            (super::values::ValueRole::Source, Some(manifest))
                if manifest.get("config_normalization").is_some() =>
            {
                match super::normalized::normalize_block(manifest, part("config"), part("secrets"))
                {
                    Some(config) => Some(config),
                    None => continue,
                }
            }
            _ => None,
        };
        found.extend(super::values::check_values(
            id,
            schema,
            role,
            normalized.as_ref().unwrap_or_else(|| part("config")),
            part("secrets"),
        ));
    }
    if found.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(found))
    }
}

/// The directory that holds `manifests/` and `pipelines/`: the parent of the nearest directory
/// named `pipelines` above the Pipeline file.
pub(super) fn bundle_root(pipeline: &Path) -> Option<PathBuf> {
    let absolute = std::path::absolute(pipeline).ok()?;
    absolute
        .parent()?
        .ancestors()
        .find(|directory| {
            directory
                .file_name()
                .is_some_and(|name| name == "pipelines")
        })?
        .parent()
        .map(Path::to_path_buf)
}

/// The resolved source manifest path and destination type of a block-form Pipeline document.
/// Shared by execution loading (`read_pipeline_blocks`) and MCP confinement so both follow the
/// exact same bundle and catalog resolution rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPipelineBlocks {
    pub source_manifest_path: Option<PathBuf>,
    pub destination_type: Option<String>,
}

/// Resolve a block-form Pipeline document's source manifest path
/// (`<bundle>/manifests/<id>/manifest.yaml`) and destination type (from the compiled destination
/// catalog). Returns `None` when neither `source` nor `destination` is an object block.
pub fn resolve_pipeline_blocks(
    pipeline_path: &Path,
    pipeline: &Value,
) -> Option<ResolvedPipelineBlocks> {
    let source_block = pipeline.get("source").and_then(Value::as_object);
    let destination_block = pipeline.get("destination").and_then(Value::as_object);
    if source_block.is_none() && destination_block.is_none() {
        return None;
    }
    let source_manifest_path = source_block
        .and_then(|block| block.get("manifest"))
        .and_then(Value::as_str)
        .and_then(|id| resolve_source_manifest_path(pipeline_path, id));
    let destination_type = destination_block
        .and_then(|block| block.get("manifest"))
        .and_then(Value::as_str)
        .map(|id| {
            destinations::catalog_entry(id)
                .map(|entry| entry.connector)
                .unwrap_or_else(|| id.to_owned())
        });
    Some(ResolvedPipelineBlocks {
        source_manifest_path,
        destination_type,
    })
}

/// `<bundle>/manifests/<id>/manifest.yaml` for a source manifest id, without checking existence.
pub(super) fn resolve_source_manifest_path(pipeline: &Path, id: &str) -> Option<PathBuf> {
    let bundle = bundle_root(pipeline)?;
    Some(bundle.join("manifests").join(id).join("manifest.yaml"))
}

/// The source manifest the resolver named, as a regular readable file.
fn existing_source_manifest(resolved: Option<PathBuf>) -> Result<PathBuf, Diagnostic> {
    let Some(manifest) = resolved else {
        return Err(diagnostic(
            "RNL-PIPELINE-BUNDLE-MISSING",
            "pipeline",
            "",
            "A Pipeline document lives in a folder named pipelines, beside the manifests folder that holds its manifest.",
        ));
    };
    let regular = std::fs::metadata(&manifest).is_ok_and(|metadata| metadata.is_file());
    if !regular || std::fs::File::open(&manifest).is_err() {
        return Err(diagnostic(
            "RNL-MANIFEST-NOT-FOUND",
            "pipeline",
            "/source/manifest",
            "No manifest has this id: expected manifests/<id>/manifest.yaml beside the pipelines folder.",
        ));
    }
    Ok(manifest)
}

/// The destination manifest compiled into this binary under `id`, with the destination type it
/// describes. A destination that a caller of the library registered under `id` without a manifest
/// in the catalog declares no `config_schema`, so its values reach its own validation as written.
fn destination_manifest(id: &str) -> Result<(Value, String), Diagnostic> {
    if let Some(entry) = destinations::catalog_entry(id) {
        return Ok((entry.manifest, entry.connector));
    }
    if destinations::registered(id).is_some() {
        return Ok((Value::Null, id.to_owned()));
    }
    Err(diagnostic(
        "RNL-MANIFEST-NOT-FOUND",
        "pipeline",
        "/destination/manifest",
        "No destination has this id: destinations are compiled into the binary.",
    ))
}

/// The source type the manifest's `kind` selects: `kind: manifest` selects the built-in HTTP source,
/// and so does a document that declares none, which a build without `airbyte-import` refuses unless
/// it is a Runnel manifest; any other kind is the document of a registered source family. A manifest
/// that does not parse is left to the loader of its type, which reports it.
fn source_type_of_manifest(bytes: &[u8], path: &Path) -> Result<String, ValidationFailure> {
    let unsupported = || {
        ValidationFailure(vec![diagnostic(
            "RNL-SOURCE-TYPE-UNSUPPORTED",
            "pipeline",
            "/source/manifest",
            "Selected source type is not registered in this build.",
        )])
    };
    let document = parse_document(bytes, "source", path).ok();
    let kind = document.as_ref().and_then(|manifest| {
        manifest
            .get("kind")
            .and_then(Value::as_str)
            .map(str::to_owned)
    });
    match kind.as_deref() {
        None | Some("manifest") => {
            // A build without `airbyte-import` reads Runnel manifests only: the refusal comes
            // before anything else of the load.
            if let Some(document) = &document {
                crate::adapters::require_runnel_manifest(document)
                    .map_err(|error| ValidationFailure(vec![error]))?;
            }
            match crate::adapters::source_not_compiled() {
                Some(message) => Err(ValidationFailure(vec![
                    crate::adapters::not_compiled_diagnostic(
                        "pipeline",
                        "/source/manifest",
                        message,
                    ),
                ])),
                None => Ok(SourceType::API.as_str().to_owned()),
            }
        }
        Some(kind) => sources::source_type_of_document_kind(kind)
            .map(str::to_owned)
            .ok_or_else(unsupported),
    }
}

/// A registered source family: its configuration is checked, then its own loader runs.
fn load_registered(composed: Merged) -> Result<ValidatedConfiguration, ValidationFailure> {
    validate_registered_configuration(&composed.source_type, &composed.pipeline)?;
    source_family::load_registered_source(
        &composed.source_path,
        &composed.source_type,
        composed.source_bytes,
        &composed.pipeline_path,
        composed.pipeline_bytes,
        &composed.destination_path,
        || Ok(composed.destination_bytes),
        &composed.destination_type,
    )
}

/// The check of a registered source's `config` against the adapter's own specification.
fn validate_registered_configuration(
    source_type: &str,
    pipeline: &Value,
) -> Result<(), ValidationFailure> {
    let config = pipeline
        .get("config")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let secret_reference_keys = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default();
    let diagnostics = sources::validate_configuration(source_type, &config, &secret_reference_keys);
    if diagnostics.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(diagnostics))
    }
}

fn read_document(
    path: &Path,
    document: &'static str,
) -> Result<(Vec<u8>, Value), ValidationFailure> {
    let bytes = read_config_file(path, document)?;
    let value =
        parse_document(&bytes, document, path).map_err(|error| ValidationFailure(vec![error]))?;
    Ok((bytes, value))
}

/// The merged document as JSON bytes for the loader. `serde_json` keeps every number
/// exactly (the canonicalizer writes numbers as `f64`, which would round an integer above 2^53),
/// and keys stay sorted because the crate does not enable `preserve_order`.
fn canonical(value: &Value) -> Result<Vec<u8>, ValidationFailure> {
    serde_json::to_vec(value).map_err(|_| {
        ValidationFailure(vec![diagnostic(
            "RNL-DOCUMENT-CANONICALIZATION",
            "configuration",
            "",
            "Document cannot be represented as canonical JSON.",
        )])
    })
}

#[cfg(test)]
#[path = "../../tests/unit/load/pipeline_document/tests.rs"]
mod tests;
