//! The guard: what a call must pass before a child starts. One rule for every tool, from the
//! class of its effect:
//!
//! - a tool with an effect is refused unless the server was started with `--allow-effects`;
//! - a tool that deletes or resets takes `confirm`, `<pipeline id>:<effect>[:<stream>]`, and the
//!   server refuses the call after `--max-destructive-calls` of them;
//! - `--allow-pipeline` and `--allow-destination-location` bound the Pipelines a tool may
//!   load and the places it may write;
//! - every path the call names is resolved once, here, and the same files are compared again
//!   just before the child starts, so a link that is swapped in between is noticed.
//!
//! The lists and the bound are options of the server, never arguments of a tool. A tool that
//! spends has no check of its own here: Runnel Enrich enforces its token limits for every caller.
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

use crate::confine::{ARGUMENT_INVALID, PATH_OUTSIDE, Refusal, Use, Workdir};
use crate::tools::{Arguments, Kind, Server, Tool, pointer};

pub(crate) const NOT_ALLOWED: &str = "RNL-MCP-NOT-ALLOWED";
pub(crate) const CONFIRM_REQUIRED: &str = "RNL-MCP-CONFIRM-REQUIRED";
pub(crate) const DESTRUCTIVE_LIMIT: &str = "RNL-MCP-DESTRUCTIVE-LIMIT";
pub(crate) const DOCUMENT_CHANGED: &str = "RNL-MCP-DOCUMENT-CHANGED";
pub(crate) const AUDIT_LOG_EXPOSED: &str = "RNL-MCP-AUDIT-LOG-EXPOSED";

/// What a tool does to what is committed, from the help tree's `effect`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Class {
    /// Reads and validates only: offered in read-only mode.
    Read,
    /// Writes, and keeps what was committed. The effect is named in the audit record.
    Writes(&'static str),
    /// Calls a paid model. Runnel Enrich's token limits bound it.
    Spends,
    /// Deletes, or resets state that cannot be recovered. `effect` is the word of `confirm`;
    /// `scope`, when there is one, names the argument that narrows it (the stream).
    Deletes {
        effect: &'static str,
        scope: Option<&'static str>,
    },
}

impl Class {
    pub(crate) fn has_effect(self) -> bool {
        self != Self::Read
    }

    pub(crate) fn is_destructive(self) -> bool {
        matches!(self, Self::Deletes { .. })
    }

    /// The effect as the audit record names it.
    pub(crate) fn effect(self) -> &'static str {
        match self {
            Self::Read => "none",
            Self::Writes(effect) => effect,
            Self::Spends => "spends",
            Self::Deletes { effect, .. } => effect,
        }
    }
}

/// The lists and the bound the operator started the server with.
pub(crate) struct Policy {
    /// The Pipeline documents a tool may load, resolved. Empty: any inside the working directory.
    pub(crate) pipelines: Vec<PathBuf>,
    /// The places a tool may write, as the Destination document names them. Empty: any.
    pub(crate) locations: Vec<String>,
    /// The calls of tools that delete or reset that one process allows.
    pub(crate) max_destructive: usize,
    used: AtomicUsize,
}

/// The default bound on destructive calls in one process.
pub(crate) const DEFAULT_MAX_DESTRUCTIVE: usize = 10;

impl Policy {
    pub(crate) fn new(
        pipelines: Vec<PathBuf>,
        locations: Vec<String>,
        max_destructive: usize,
    ) -> Self {
        Self {
            pipelines,
            locations,
            max_destructive,
            used: AtomicUsize::new(0),
        }
    }

    /// No list, and the default bound.
    #[cfg(test)]
    pub(crate) fn open() -> Self {
        Self::new(Vec::new(), Vec::new(), DEFAULT_MAX_DESTRUCTIVE)
    }

    /// Count one destructive call, or refuse it when the bound is spent.
    fn spend_destructive_call(&self) -> Result<(), Refusal> {
        let taken = self
            .used
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                (used < self.max_destructive).then_some(used + 1)
            });
        taken.map(|_| ()).map_err(|_| {
            Refusal::new(
                DESTRUCTIVE_LIMIT,
                "",
                format!(
                    "This server allows {} calls of tools that delete or reset, and they are used. A person can start a new server, or raise --max-destructive-calls.",
                    self.max_destructive
                ),
            )
        })
    }
}

/// A file a call named, and what it held when the guard let the call through.
struct Pinned {
    path: PathBuf,
    digest: Option<String>,
    resolved: Option<PathBuf>,
}

impl Pinned {
    fn take(path: PathBuf) -> Self {
        let digest = digest_of(&path);
        let resolved = Workdir::resolve(&path);
        Self {
            path,
            digest,
            resolved,
        }
    }
}

/// The SHA-256 of a file of at most 16 MiB, or `None` for a file that cannot be read.
fn digest_of(path: &Path) -> Option<String> {
    use std::io::Read;
    if !path.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(16 * 1024 * 1024).read_to_end(&mut bytes))
        .ok()?;
    Some(runnel_core::digest::sha256_hex(&bytes))
}

/// What the guard let through: the paths of the call as they were resolved, once.
pub(crate) struct Admitted {
    pipelines: Vec<(PathBuf, Use)>,
    paths: Vec<(&'static str, PathBuf)>,
    pins: Vec<Pinned>,
}

impl Admitted {
    /// A call that names no path.
    pub(crate) fn none() -> Self {
        Self {
            pipelines: Vec::new(),
            paths: Vec::new(),
            pins: Vec::new(),
        }
    }

    /// The Pipeline of the call. A tool that takes one is never run without it.
    pub(crate) fn pipeline(&self) -> &Path {
        self.pipelines
            .first()
            .map(|(path, _)| path.as_path())
            .unwrap_or_else(|| Path::new(""))
    }

    /// The path argument `name`, resolved.
    pub(crate) fn path(&self, name: &str) -> &Path {
        self.paths
            .iter()
            .find(|(argument, _)| *argument == name)
            .map(|(_, path)| path.as_path())
            .unwrap_or_else(|| Path::new(""))
    }

    /// Resolve the same paths again and compare them with what the guard admitted: the files, their
    /// content, and the links the Pipeline follows. A change refuses the call.
    ///
    /// This closes the gap between the guard and the first thing a tool does. It does not close the
    /// instant between this check and the moment the child opens the file by name: the child, not
    /// this server, opens it, and a descriptor cannot be handed over without changing how every
    /// command reads its documents. A call can be changed only by someone who can write in the
    /// working directory, and the tools write there only the data the destination names.
    pub(crate) fn verify(&self, workdir: &Workdir) -> Result<(), Refusal> {
        let changed = |path: &Path| {
            Refusal::new(
                DOCUMENT_CHANGED,
                "",
                format!(
                    "{} changed after the call was checked, so the call is refused.",
                    path.display()
                ),
            )
        };
        for pinned in &self.pins {
            let here = pinned.path.to_str().unwrap_or_default();
            match workdir.inside(workdir.root(), here, "") {
                Ok(resolved) if pinned.resolved.as_ref() == Some(&resolved) => {}
                _ => return Err(changed(&pinned.path)),
            }
            if digest_of(&pinned.path) != pinned.digest {
                return Err(changed(&pinned.path));
            }
        }
        for (path, usage) in &self.pipelines {
            workdir
                .pipeline(path, &pointer("pipeline"), *usage)
                .map_err(|_| changed(path))?;
        }
        Ok(())
    }
}

/// The places a Destination document names: a bucket, a directory, or a database host and schema.
/// A list entry allows a place when it equals one of these, or names a directory above it.
fn locations(workdir: &Workdir, pipeline: &Path, document: &Value) -> Option<Vec<String>> {
    let directory = pipeline.parent().unwrap_or(workdir.root());
    let destination = document
        .get("destination")
        .filter(|block| block.is_object())?;
    let fields = destination.get("config").unwrap_or(destination);
    location_values(workdir, directory, fields)
}

fn location_values(workdir: &Workdir, directory: &Path, fields: &Value) -> Option<Vec<String>> {
    let text = |name: &str| fields.get(name).and_then(Value::as_str);
    let mut places = Vec::new();
    if let Some(bucket) = text("bucket") {
        places.push(bucket.to_owned());
        places.push(format!("gs://{bucket}"));
        if let Some(prefix) = text("path") {
            places.push(format!("{bucket}/{}", prefix.trim_matches('/')));
        }
    } else if let Some(path) = text("path") {
        let from_document = workdir.inside(directory, path, "").ok()?;
        let from_root = workdir.inside(workdir.root(), path, "").ok()?;
        // A relative path may be consumed from either directory. The caller must allow both.
        places.push(from_document.display().to_string());
        if from_root != from_document {
            places.push(from_root.display().to_string());
        }
        return Some(places);
    }
    if let Some(host) = text("host") {
        let schema = text("target_schema").or_else(|| text("database"))?;
        places.push(format!("{host}/{schema}"));
        if let Some(port) = fields.get("port").and_then(Value::as_u64) {
            places.push(format!("{host}:{port}/{schema}"));
        }
    }
    (!places.is_empty()).then_some(places)
}

fn within(place: &str, entry: &str) -> bool {
    let entry = entry.trim_end_matches('/');
    place == entry
        || place
            .strip_prefix(entry)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn locations_allowed(workdir: &Workdir, entries: &[String], places: &[String]) -> bool {
    let allows = |place: &str| {
        entries.iter().any(|entry| {
            if Path::new(place).is_absolute() {
                workdir
                    .inside(workdir.root(), entry, "")
                    .is_ok_and(|normalized| within(place, normalized.to_str().unwrap_or_default()))
            } else {
                within(place, entry)
            }
        })
    };
    if places.iter().all(|place| Path::new(place).is_absolute()) {
        places.iter().all(|place| allows(place))
    } else {
        places.iter().any(|place| allows(place))
    }
}

/// Check the Pipeline of a call against the lists. Nothing is learned that the call would not
/// read anyway: the document is read here once, and a document that cannot be read is not allowed
/// when a list is set.
fn allowed(server: &Server, path: &Path, argument: &str) -> Result<(), Refusal> {
    let policy = &server.policy;
    let refuse = |what: &str| {
        Refusal::new(
            NOT_ALLOWED,
            argument,
            format!("{what} is not on a list this server was started with."),
        )
    };
    if !policy.pipelines.is_empty() && !policy.pipelines.iter().any(|entry| entry == path) {
        return Err(refuse("This Pipeline"));
    }
    if !policy.locations.is_empty() {
        let document = runnel_core::read_document_value(path, "pipeline")
            .map_err(|_| refuse("The destination of this Pipeline"))?;
        let places = locations(&server.workdir, path, &document)
            .ok_or_else(|| refuse("The destination of this Pipeline"))?;
        let on_list = locations_allowed(&server.workdir, &policy.locations, &places);
        if !on_list {
            return Err(refuse("The destination of this Pipeline"));
        }
    }
    Ok(())
}

/// The `confirm` a call must carry: the Pipeline's id, the effect, and the stream when the tool
/// has one, joined by `:`. Anything else, a boolean among it, is refused.
fn confirmed(
    pipeline: &Path,
    arguments: &Arguments<'_>,
    effect: &str,
    scope: Option<&str>,
) -> Result<(), Refusal> {
    let id = runnel_core::read_document_value(pipeline, "pipeline")
        .ok()
        .and_then(|document| {
            document
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    let mut expected = format!("{}:{effect}", id.as_deref().unwrap_or_default());
    if let Some(scope) = scope {
        expected.push(':');
        expected.push_str(arguments.text(scope).unwrap_or_default());
    }
    let given = arguments.value("confirm").and_then(Value::as_str);
    if id.is_some() && given == Some(expected.as_str()) {
        return Ok(());
    }
    Err(Refusal::new(
        CONFIRM_REQUIRED,
        &pointer("confirm"),
        format!(
            "This tool deletes or resets. Set `confirm` to the text `{}`: the id of the Pipeline, the effect{}. A boolean is never accepted.",
            if id.is_some() {
                expected.as_str()
            } else {
                "<pipeline id>:<effect>"
            },
            if scope.is_some() {
                " and the target argument"
            } else {
                ""
            },
        ),
    ))
}

/// A path argument that resolves to the audit log, by any link or spelling, is refused: the log
/// is for the operator, and a tool must not read it back or point a command at it. Start-up keeps
/// the log outside the working directory, so a path that reaches it has passed through a link.
fn not_the_audit_log(server: &Server, text: &str, argument: &str) -> Result<(), Refusal> {
    let Some(audit) = &server.audit else {
        return Ok(());
    };
    let path = Path::new(text);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        server.workdir.root().join(path)
    };
    if Workdir::resolve(&absolute).is_some_and(|resolved| resolved == audit.path()) {
        return Err(Refusal::new(
            AUDIT_LOG_EXPOSED,
            argument,
            "This path is the audit log of the server, which no tool takes as an argument.",
        ));
    }
    Ok(())
}

fn pin_output(
    workdir: &Workdir,
    base: &Path,
    relative: &Path,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let path = base.join(relative);
    let text = path.to_str().ok_or_else(|| {
        Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "A UTF-8 output path is required.",
        )
    })?;
    if workdir.inside(workdir.root(), text, argument)? != path {
        return Err(Refusal::new(
            PATH_OUTSIDE,
            argument,
            "A generated file cannot follow a symbolic link.",
        ));
    }
    if path
        .symlink_metadata()
        .is_ok_and(|metadata| !metadata.is_file() && !metadata.is_dir())
    {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The generated path is occupied by a special file.",
        ));
    }
    admitted.pins.push(Pinned::take(path));
    Ok(())
}

fn bundle(
    server: &Server,
    tool: &Tool,
    arguments: &Arguments<'_>,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let workdir = &server.workdir;
    let at = &pointer("dir");
    let dir = workdir.inside(workdir.root(), arguments.text("dir").unwrap_or("."), at)?;
    if !dir.is_dir() {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            at,
            "The bundle directory must exist.",
        ));
    }
    let listing_pipelines = tool.name == "pipeline_list";
    let (folder, leaf) = if listing_pipelines {
        ("pipelines", "pipeline.yaml")
    } else {
        ("manifests", "manifest.yaml")
    };
    let catalog = workdir.inside(&dir, folder, at)?;
    admitted.pins.push(Pinned::take(dir.join(folder)));
    if catalog.is_dir() {
        let unreadable = || {
            Refusal::new(
                ARGUMENT_INVALID,
                at,
                "The bundle catalog could not be read.",
            )
        };
        for entry in catalog.read_dir().map_err(|_| unreadable())? {
            let entry = entry.map_err(|_| unreadable())?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let relative = format!("{folder}/{name}/{leaf}");
            let path = workdir.inside(&dir, &relative, at)?;
            if path.is_file() {
                not_the_audit_log(server, path.to_str().unwrap_or_default(), at)?;
                if listing_pipelines {
                    allowed(server, &path, at)?;
                    for linked in workdir.bundle_documents(&path) {
                        admitted.pins.push(Pinned::take(linked));
                    }
                }
                admitted.pins.push(Pinned::take(dir.join(relative)));
            }
        }
    }
    if tool.name == "pipeline_create" {
        create_paths(server, arguments, admitted, &dir)?;
    }
    if tool.name == "source_pull" {
        pull_paths(server, arguments, admitted, &dir)?;
    }
    admitted.paths.push(("dir", dir));
    Ok(())
}

/// The one file `source_pull` writes, `manifests/<id>/manifest.yaml` of the bundle: its folder and
/// the file are pinned like the files of `pipeline_create`, and a link in the way is refused.
fn pull_paths(
    server: &Server,
    arguments: &Arguments<'_>,
    admitted: &mut Admitted,
    dir: &Path,
) -> Result<(), Refusal> {
    let at = &pointer("id");
    let text = arguments.text("id").unwrap_or_default();
    let id = text.split_once('@').map_or(text, |(id, _)| id);
    if !runnel_core::valid_document_id(id) {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            at,
            "Supply a manifest id, optionally followed by @ and a version.",
        ));
    }
    for relative in [
        format!("manifests/{id}"),
        format!("manifests/{id}/manifest.yaml"),
    ] {
        pin_output(&server.workdir, dir, Path::new(&relative), at, admitted)?;
    }
    Ok(())
}

fn create_paths(
    server: &Server,
    arguments: &Arguments<'_>,
    admitted: &mut Admitted,
    dir: &Path,
) -> Result<(), Refusal> {
    let workdir = &server.workdir;
    let at = &pointer("pipeline");
    let pipeline = arguments.text("pipeline").unwrap_or_default();
    let source = arguments.text("source").unwrap_or_default();
    for (name, value) in [("pipeline", pipeline), ("source", source)] {
        if !runnel_core::valid_document_id(value) {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                &pointer(name),
                "Supply a document id.",
            ));
        }
    }
    let pipeline_file = format!("pipelines/{pipeline}/pipeline.yaml");
    for relative in [
        pipeline_file.as_str(),
        &format!("manifests/{source}/manifest.yaml"),
        "product.lock",
        ".gitattributes",
        ".gitignore",
        "README.md",
        "schemas",
    ] {
        pin_output(workdir, dir, Path::new(relative), at, admitted)?;
    }
    let schemas = dir.join("schemas");
    if schemas.is_dir() {
        for entry in schemas.read_dir().map_err(|_| {
            Refusal::new(
                ARGUMENT_INVALID,
                at,
                "The schemas directory could not be read.",
            )
        })? {
            let entry = entry.map_err(|_| {
                Refusal::new(
                    ARGUMENT_INVALID,
                    at,
                    "A schema file could not be inspected.",
                )
            })?;
            if Path::new(&entry.file_name())
                .extension()
                .is_some_and(|ext| ext == "json")
            {
                pin_output(
                    workdir,
                    &schemas,
                    Path::new(&entry.file_name()),
                    at,
                    admitted,
                )?;
            }
        }
    }
    let target = dir.join(pipeline_file);
    if !server.policy.pipelines.is_empty() && !server.policy.pipelines.contains(&target) {
        return Err(Refusal::new(
            NOT_ALLOWED,
            at,
            "The new Pipeline is not on the allow-list.",
        ));
    }
    if dir.join("product.lock").exists() && arguments.value("force") != Some(&Value::Bool(true)) {
        return Err(Refusal::new(
            "RNL-PIPELINE-WRITE-REFUSED",
            at,
            "Set force to update an existing product.lock.",
        ));
    }
    let mut destination = serde_json::Map::new();
    for name in ["source_value", "destination_value"] {
        let at = &pointer(name);
        let entries = arguments
            .value(name)
            .and_then(Value::as_array)
            .into_iter()
            .flatten();
        for entry in entries.filter_map(Value::as_str) {
            let (key, value) = entry
                .split_once('=')
                .ok_or_else(|| Refusal::new(ARGUMENT_INVALID, at, "Supply NAME=VALUE entries."))?;
            let field = key.rsplit('.').next().unwrap_or_default();
            if matches!(
                field,
                "path" | "file" | "extra_ca_file" | "credentials_file"
            ) {
                workdir.inside(dir, value, at)?;
                workdir.inside(target.parent().unwrap_or(dir), value, at)?;
                workdir.inside(workdir.root(), value, at)?;
            }
            if name == "destination_value"
                && destination
                    .insert(key.to_owned(), Value::from(value))
                    .is_some()
            {
                return Err(Refusal::new(
                    ARGUMENT_INVALID,
                    at,
                    "A destination value was given twice.",
                ));
            }
        }
    }
    if !server.policy.locations.is_empty() {
        let on_list = location_values(
            workdir,
            target.parent().unwrap_or(dir),
            &Value::Object(destination),
        )
        .is_some_and(|places| locations_allowed(workdir, &server.policy.locations, &places));
        if !on_list {
            return Err(Refusal::new(
                NOT_ALLOWED,
                at,
                "The new destination must name an explicit location on the allow-list.",
            ));
        }
    }
    Ok(())
}

fn serve_project(
    server: &Server,
    path: &Path,
    argument: &str,
    admitted: &mut Admitted,
) -> Result<(), Refusal> {
    let workdir = &server.workdir;
    admitted.pins.push(Pinned::take(path.to_owned()));
    let project = runnel_core::read_document_value(path, "serve").map_err(|_| {
        Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The serve project could not be read.",
        )
    })?;
    let Some(entries) = project["pipelines"].as_array() else {
        return Ok(());
    };
    let parent = path.parent().unwrap_or(workdir.root());
    for (index, entry) in entries.iter().enumerate() {
        let Some(text) = entry["pipeline"].as_str() else {
            continue;
        };
        let at = &format!("{argument}/pipelines/{index}/pipeline");
        let resolved = workdir.inside(parent, text, at)?;
        if !resolved.is_file() {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                at,
                "The serve project must name a regular Pipeline file.",
            ));
        }
        let written = parent.join(text);
        // Runnel loads each entry using the path as written, so relative links use that parent.
        let usage = if runnel_core::read_document_value(&resolved, "pipeline")
            .is_ok_and(|document| document.get("transform").is_some())
        {
            Use::Companion
        } else {
            Use::Validate
        };
        workdir.pipeline(&written, at, usage)?;
        allowed(server, &resolved, at)?;
        admitted.pins.push(Pinned::take(written.clone()));
        admitted.pins.extend(
            workdir
                .bundle_documents(&written)
                .into_iter()
                .map(Pinned::take),
        );
        admitted.pipelines.push((written, usage));
    }
    Ok(())
}

/// Let a call through, or refuse it before anything starts.
pub(crate) fn admit(
    server: &Server,
    tool: &Tool,
    arguments: &Arguments<'_>,
    class: Class,
) -> Result<Admitted, Refusal> {
    let mut admitted = Admitted::none();
    for property in tool.properties {
        if matches!(property.kind, Kind::Bundle) {
            bundle(server, tool, arguments, &mut admitted)?;
            continue;
        }
        let Some(text) = arguments.text(property.name) else {
            continue;
        };
        let argument = pointer(property.name);
        if matches!(
            property.kind,
            Kind::Path | Kind::OutputPath | Kind::ServeProject | Kind::Pipeline(_)
        ) {
            not_the_audit_log(server, text, &argument)?;
        }
        match property.kind {
            Kind::Path => {
                let path = server.workdir.file(text, &argument)?;
                admitted.pins.push(Pinned::take(path.clone()));
                admitted.paths.push((property.name, path));
            }
            Kind::OutputPath => {
                let path = server
                    .workdir
                    .inside(server.workdir.root(), text, &argument)?;
                if path.exists() && (!path.is_file() || tool.name == "transform_develop") {
                    return Err(Refusal::new(
                        ARGUMENT_INVALID,
                        &argument,
                        "The output path is occupied.",
                    ));
                }
                if tool.name == "enrich_taxonomy_approve" {
                    let mut temporary = path.as_os_str().to_owned();
                    temporary.push(".enrich-tmp");
                    let temporary = PathBuf::from(temporary);
                    pin_output(
                        &server.workdir,
                        server.workdir.root(),
                        &temporary,
                        &argument,
                        &mut admitted,
                    )?;
                    if temporary.exists() {
                        return Err(Refusal::new(
                            ARGUMENT_INVALID,
                            &argument,
                            "The taxonomy temporary path is occupied.",
                        ));
                    }
                }
                admitted.pins.push(Pinned::take(path.clone()));
                admitted.paths.push((property.name, path));
            }
            Kind::ServeProject => {
                let path = server.workdir.file(text, &argument)?;
                serve_project(server, &path, &argument, &mut admitted)?;
                admitted.paths.push((property.name, path));
            }
            Kind::Pipeline(usage) => {
                let path = server.workdir.file(text, &argument)?;
                server.workdir.pipeline(&path, &argument, usage)?;
                allowed(server, &path, &argument)?;
                if matches!(tool.name, "enrich_plan" | "enrich_status") {
                    let document =
                        runnel_core::read_document_value(&path, "pipeline").map_err(|_| {
                            Refusal::new(
                                ARGUMENT_INVALID,
                                &argument,
                                "The Runnel Enrich Pipeline could not be read.",
                            )
                        })?;
                    crate::companion::check_enrich(&document, &argument)?;
                }
                admitted.pins.push(Pinned::take(path.clone()));
                for linked in server.workdir.bundle_documents(&path) {
                    admitted.pins.push(Pinned::take(linked));
                }
                admitted.paths.push((property.name, path.clone()));
                admitted.pipelines.push((path, usage));
            }
            Kind::Bundle
            | Kind::Boolean
            | Kind::TextList { .. }
            | Kind::Text
            | Kind::Texts { .. }
            | Kind::Integer { .. }
            | Kind::Choice(_)
            | Kind::Confirm => {}
        }
    }
    if let Class::Deletes { effect, scope } = class {
        confirmed(admitted.pipeline(), arguments, effect, scope)?;
        server.policy.spend_destructive_call()?;
    }
    if tool.name == "ops_attachments_sync" && !server.policy.locations.is_empty() {
        let bucket = arguments.text("target_bucket").unwrap_or_default();
        let prefix = arguments
            .text("target_prefix")
            .unwrap_or_default()
            .trim_matches('/');
        let target = [
            format!("{bucket}/{prefix}"),
            format!("gs://{bucket}/{prefix}"),
        ];
        if !locations_allowed(&server.workdir, &server.policy.locations, &target) {
            return Err(Refusal::new(
                NOT_ALLOWED,
                &pointer("target_bucket"),
                "The attachment target is outside the destination allow-list.",
            ));
        }
    }
    Ok(admitted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_entry_allows_the_place_it_names_and_the_places_below_it() {
        assert!(within("team-bucket", "team-bucket"));
        assert!(within("team-bucket/raw", "team-bucket"));
        assert!(within("team-bucket/raw", "team-bucket/"));
        assert!(!within("team-bucket-two", "team-bucket"));
        assert!(!within("team", "team-bucket"));
        assert!(within("db.internal/sales", "db.internal/sales"));
        assert!(!within("db.internal/sales", "db.internal/sale"));
    }

    #[test]
    fn the_bound_on_destructive_calls_is_spent_one_call_at_a_time() {
        let policy = Policy::new(Vec::new(), Vec::new(), 2);
        assert!(policy.spend_destructive_call().is_ok());
        assert!(policy.spend_destructive_call().is_ok());
        let refused = policy.spend_destructive_call().unwrap_err();
        assert_eq!(refused.code, DESTRUCTIVE_LIMIT);
        assert_eq!(
            Policy::new(Vec::new(), Vec::new(), 0)
                .spend_destructive_call()
                .unwrap_err()
                .code,
            DESTRUCTIVE_LIMIT
        );
    }

    fn sandbox(name: &str) -> (PathBuf, Workdir) {
        let dir =
            std::env::temp_dir().join(format!("runnel-mcp-guard-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work")).unwrap();
        std::fs::create_dir_all(dir.join("outside")).unwrap();
        let dir = dir.canonicalize().unwrap();
        let workdir = Workdir::open(&dir.join("work")).unwrap();
        (dir, workdir)
    }

    const MANIFEST: &str = "api_version: runnel/v1\nkind: manifest\nid: s\nversion: 1.0.0\n";

    /// A Pipeline of a bundle with its manifest, checked and pinned as a call would be.
    fn admitted_pipeline(dir: &Path, workdir: &Workdir) -> Admitted {
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        std::fs::create_dir_all(work.join("manifests/s")).unwrap();
        std::fs::write(
            work.join("pipelines/c.yaml"),
            "kind: pipeline\nid: c\nsource:\n  manifest: s\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        )
        .unwrap();
        std::fs::write(work.join("manifests/s/manifest.yaml"), MANIFEST).unwrap();
        let path = workdir.file("pipelines/c.yaml", "/pipeline").unwrap();
        let mut admitted = Admitted::none();
        admitted.pins.push(Pinned::take(path.clone()));
        for linked in workdir.bundle_documents(&path) {
            admitted.pins.push(Pinned::take(linked));
        }
        admitted.pipelines.push((path, Use::Write));
        admitted
    }

    #[test]
    fn a_pipeline_that_is_unchanged_passes_the_check_before_the_child_starts() {
        let (dir, workdir) = sandbox("same");
        let admitted = admitted_pipeline(&dir, &workdir);
        assert_eq!(
            admitted.pins.len(),
            2,
            "the Pipeline and the manifest it names"
        );
        assert!(admitted.verify(&workdir).is_ok());
    }

    #[test]
    fn a_document_edited_between_the_check_and_the_child_refuses_the_call() {
        let (dir, workdir) = sandbox("edited");
        let admitted = admitted_pipeline(&dir, &workdir);
        std::fs::write(
            dir.join("work/manifests/s/manifest.yaml"),
            MANIFEST.replace("version: 1.0.0", "version: 2.0.0"),
        )
        .unwrap();
        assert_eq!(
            admitted.verify(&workdir).unwrap_err().code,
            DOCUMENT_CHANGED
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_link_swapped_between_the_check_and_the_child_refuses_the_call() {
        let (dir, workdir) = sandbox("swapped");
        let admitted = admitted_pipeline(&dir, &workdir);
        // The manifest becomes a link to a document outside the working directory.
        let manifest = dir.join("work/manifests/s/manifest.yaml");
        std::fs::write(dir.join("outside/manifest.yaml"), MANIFEST).unwrap();
        std::fs::remove_file(&manifest).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/manifest.yaml"), &manifest).unwrap();
        assert_eq!(
            admitted.verify(&workdir).unwrap_err().code,
            DOCUMENT_CHANGED
        );

        // A directory above a document becomes a link: the same file by name, another by path.
        let (dir, workdir) = sandbox("swapped-parent");
        std::fs::create_dir_all(dir.join("work/docs")).unwrap();
        std::fs::write(dir.join("work/docs/a.yaml"), "kind: pipeline\nid: a\n").unwrap();
        let path = workdir.file("docs/a.yaml", "/pipeline").unwrap();
        let mut admitted = Admitted::none();
        admitted.pins.push(Pinned::take(path));
        std::fs::create_dir_all(dir.join("outside/docs")).unwrap();
        std::fs::write(dir.join("outside/docs/a.yaml"), "kind: pipeline\nid: a\n").unwrap();
        std::fs::rename(dir.join("work/docs"), dir.join("work/docs-moved")).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/docs"), dir.join("work/docs")).unwrap();
        assert_eq!(
            admitted.verify(&workdir).unwrap_err().code,
            DOCUMENT_CHANGED
        );
    }
}
