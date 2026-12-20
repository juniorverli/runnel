//! The working directory given at start-up, and the rule that keeps the server inside it: a path
//! a tool receives, and a document a pipeline links, must lie in that directory after symbolic
//! links are followed.
use std::path::{Component, Path, PathBuf};

use serde_json::Value;

/// A call the server refuses before it runs anything: a registered code, the JSON Pointer of the
/// argument at fault, and a message.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: &'static str,
    pub(crate) path: String,
    pub(crate) message: String,
}

impl Refusal {
    pub(crate) fn new(code: &'static str, path: &str, message: impl Into<String>) -> Self {
        Self {
            code,
            path: path.to_owned(),
            message: message.into(),
        }
    }
}

pub(crate) const PATH_OUTSIDE: &str = "RNL-MCP-PATH-OUTSIDE-WORKDIR";
pub(crate) const ARGUMENT_INVALID: &str = "RNL-MCP-ARGUMENT-INVALID";
pub(crate) const SOURCE_TYPE_REFUSED: &str = "RNL-MCP-SOURCE-TYPE-REFUSED";
pub(crate) const DESTINATION_TYPE_REFUSED: &str = "RNL-MCP-DESTINATION-TYPE-REFUSED";

/// The source types Runnel Transform and Runnel Enrich read in this build: a `view` of another pipeline, `files`
/// in Cloud Storage (`gs://` only, see [`Workdir::files`]), and the `derived` output of a run.
const COMPANION_SOURCES: [&str; 3] = ["view", "files", "derived"];
/// The destination types Runnel Transform and Runnel Enrich write in this build. Iceberg is left out: its catalog is
/// a host the document names, and no tool here reaches one.
const COMPANION_DESTINATIONS: [&str; 2] = ["gcs", "local"];
/// The destination types `status` reads: the commit pointer of a run is kept in Cloud Storage, or
/// in the control bucket of a BigQuery destination.
const STATUS_DESTINATIONS: [&str; 3] = ["gcs", "bigquery", "duckdb"];

/// What a tool does with the pipeline it was given.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Use {
    /// Checks the documents offline.
    Validate,
    /// Reads from the source.
    Read,
    /// Reads from the source and writes to the destination.
    Write,
    /// Reads or checks the destination without reading from the source.
    Destination,
    /// Reads the commit pointer of a run: the destination must be `gcs` or `bigquery`, and no
    /// source is read.
    Status,
    /// Runs Runnel Transform or Runnel Enrich: reads a source of a type they read here, writes to a destination of a
    /// type they write here, and reads the local files the document names.
    Companion,
}

/// The keys whose string value names a file a companion tool reads: a `path` (the list of a
/// filter, the origin directory of a view), a `file` (instructions, a taxonomy), a `prompt`, and
/// the `sql` of an output.
const FILE_KEYS: [&str; 4] = ["path", "file", "prompt", "sql"];

/// The key of a list whose strings name files a companion tool reads: the `instructions` of an
/// Runnel Enrich operation, a list of paths that Runnel Enrich joins to the pipeline's directory and reads.
const FILE_LIST_KEY: &str = "instructions";

/// Whether `document` writes a `runnel-transform` or `enrich` key with a stage.
fn holds_stages(document: &Value) -> bool {
    use runnel_core::transform::{Tool, stages};
    Tool::ALL
        .into_iter()
        .any(|tool| !stages(document, tool).is_empty())
}

/// Every string under one of [`FILE_KEYS`], and every string of a [`FILE_LIST_KEY`] list, anywhere
/// in `value`.
fn file_names<'a>(value: &'a Value, names: &mut Vec<(&'a str, &'a str)>) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                if FILE_KEYS.contains(&key.as_str())
                    && let Some(text) = child.as_str()
                {
                    names.push((key.as_str(), text));
                }
                if key.as_str() == FILE_LIST_KEY
                    && let Some(items) = child.as_array()
                {
                    names.extend(
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .map(|name| (FILE_LIST_KEY, name)),
                    );
                }
                file_names(child, names);
            }
        }
        Value::Array(items) => {
            for item in items {
                file_names(item, names);
            }
        }
        _ => {}
    }
}

/// The names of `types` in code spans, joined as alternatives: "`gcs` or `local`".
fn quoted(types: &[&str]) -> String {
    let names: Vec<String> = types.iter().map(|name| format!("`{name}`")).collect();
    names.join(" or ")
}

/// The refusal of a companion's document that this check cannot read, so that the paths it names
/// cannot be judged. The companion would read it too; a document neither can read is not run.
fn unreadable(argument: &str, what: &str) -> Refusal {
    Refusal::new(
        ARGUMENT_INVALID,
        argument,
        format!("The {what} document cannot be read, so the paths it names cannot be checked."),
    )
}

pub(crate) struct Workdir {
    root: PathBuf,
}

/// `path` as the operating system reads it: each existing component has its symbolic links
/// followed before the next one is applied, so `link/..` is the parent of the link's target and
/// not the directory that holds the link. The components after the first one that does not exist
/// are kept by name, so the path of a file a run would create can be judged too. `None` for a
/// broken link, for `..` above the root and for `..` after a component that does not exist.
fn resolved(path: &Path) -> Option<PathBuf> {
    let mut current = PathBuf::new();
    let mut missing = false;
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => current.push(component),
            Component::CurDir => {}
            Component::ParentDir => {
                if missing || !current.pop() {
                    return None;
                }
            }
            Component::Normal(name) => {
                current.push(name);
                if !missing {
                    if std::fs::symlink_metadata(&current).is_ok() {
                        current = current.canonicalize().ok()?;
                    } else {
                        missing = true;
                    }
                }
            }
        }
    }
    Some(current)
}

impl Workdir {
    /// `path` with every symbolic link followed, for a path that need not exist yet (the part
    /// after the first missing component is kept by name). `None` for a broken link and for `..`
    /// above the root.
    pub(crate) fn resolve(path: &Path) -> Option<PathBuf> {
        resolved(path)
    }

    /// The working directory `dir`, which must be an existing directory.
    pub(crate) fn open(dir: &Path) -> Option<Self> {
        let root = dir.canonicalize().ok()?;
        root.is_dir().then_some(Self { root })
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// The documents a Pipeline reads besides itself, resolved: the manifest its `source` block
    /// names by id. Only a file inside the working directory is listed. The guard keeps these to
    /// notice a document that changes between its check and the start of the child.
    pub(crate) fn bundle_documents(&self, pipeline: &Path) -> Vec<PathBuf> {
        let Ok(document) = runnel_core::read_document_value(pipeline, "pipeline") else {
            return Vec::new();
        };
        runnel_core::resolve_pipeline_blocks(pipeline, &document)
            .and_then(|blocks| blocks.source_manifest_path)
            .and_then(|manifest| {
                self.inside(&self.root, manifest.to_str()?, "")
                    .ok()
                    .filter(|path| path.is_file())
            })
            .into_iter()
            .collect()
    }

    /// `text`, read from `base` when it is relative, as a path inside the working directory.
    /// `argument` is the JSON Pointer the refusal names.
    pub(crate) fn inside(
        &self,
        base: &Path,
        text: &str,
        argument: &str,
    ) -> Result<PathBuf, Refusal> {
        let outside = || {
            Refusal::new(
                PATH_OUTSIDE,
                argument,
                "The path leaves the working directory the server was started with.",
            )
        };
        if text.is_empty() || text.contains('\0') {
            return Err(Refusal::new(
                ARGUMENT_INVALID,
                argument,
                "A path is a non-empty string.",
            ));
        }
        // A storage or web address is no path of the working directory.
        if text.contains("://") {
            return Err(outside());
        }
        let path = resolved(&base.join(text)).ok_or_else(outside)?;
        if path.starts_with(&self.root) {
            Ok(path)
        } else {
            Err(outside())
        }
    }

    /// A path argument that must name an existing file inside the working directory.
    pub(crate) fn file(&self, text: &str, argument: &str) -> Result<PathBuf, Refusal> {
        let path = self.inside(&self.root, text, argument)?;
        if path.is_file() {
            Ok(path)
        } else {
            Err(Refusal::new(
                ARGUMENT_INVALID,
                argument,
                "No file with this name is in the working directory.",
            ))
        }
    }

    /// Follow what the Pipeline document at `pipeline` reads and refuse a path that leaves the
    /// working directory: the manifest its `source` block names, the files the blocks name, and,
    /// for a tool that writes, the `path` of the destination block. A tool that reads from the source
    /// also refuses a source type other than `api`, because the other types read a database, a
    /// spreadsheet or files the working directory does not hold.
    ///
    /// A document that does not parse is left to `runnel`, which reads it with the same parser
    /// and reports the diagnostic.
    pub(crate) fn pipeline(
        &self,
        pipeline: &Path,
        argument: &str,
        usage: Use,
    ) -> Result<(), Refusal> {
        let document = match runnel_core::read_document_value(pipeline, "pipeline") {
            Ok(document) => document,
            // A companion reads the document itself, so a document this check cannot read is refused.
            Err(_) if usage == Use::Companion => return Err(unreadable(argument, "pipeline")),
            Err(_) => return Ok(()),
        };
        let directory = pipeline.parent().unwrap_or(&self.root);
        let link =
            |document: &Value, field: &str, base: &Path| -> Result<Option<PathBuf>, Refusal> {
                match document.get(field).and_then(Value::as_str) {
                    Some(text) => {
                        self.inside(base, text, argument)?;
                        // The child resolves further links relative to the written path.
                        Ok(Some(base.join(text)))
                    }
                    None => Ok(None),
                }
            };
        if usage == Use::Companion {
            self.files(&document, directory, argument, false)?;
        }
        if let Some(blocks) = runnel_core::resolve_pipeline_blocks(pipeline, &document) {
            if let Some(source_block) = document.get("source").filter(|value| value.is_object()) {
                self.extra_ca_file(source_block, directory, argument)?;
                if let Some(manifest_path) = &blocks.source_manifest_path {
                    let manifest_text = manifest_path
                        .to_str()
                        .ok_or_else(|| unreadable(argument, "manifest"))?;
                    let checked = self.inside(&self.root, manifest_text, argument)?;
                    if checked.metadata().is_ok_and(|metadata| !metadata.is_file()) {
                        return Err(unreadable(argument, "manifest"));
                    }
                    if let Ok(manifest_doc) = runnel_core::read_document_value(&checked, "manifest")
                    {
                        // The manifest's `kind` selects the source type; the `view` type reads
                        // `kind: runnel-view`.
                        let source_type = match manifest_doc.get("kind").and_then(Value::as_str) {
                            None | Some("manifest") => "api",
                            Some(runnel_core::product::document::VIEW_KIND) => "view",
                            Some(kind) => kind,
                        };
                        match usage {
                            Use::Read | Use::Write if source_type != "api" => {
                                return Err(Refusal::new(
                                    SOURCE_TYPE_REFUSED,
                                    argument,
                                    format!(
                                        "The source type is `{source_type}`. This server reads only from a source of type `api`."
                                    ),
                                ));
                            }
                            // A Pipeline that holds stages is read by a companion through
                            // its own committed view, at its destination: the source is not read.
                            Use::Companion
                                if !COMPANION_SOURCES.contains(&source_type)
                                    && !holds_stages(&document) =>
                            {
                                return Err(Refusal::new(
                                    SOURCE_TYPE_REFUSED,
                                    argument,
                                    format!(
                                        "The source type is `{source_type}`. Runnel Transform and Runnel Enrich run here only on a source of type {}.",
                                        quoted(&COMPANION_SOURCES)
                                    ),
                                ));
                            }
                            _ => {}
                        }
                        if usage == Use::Companion {
                            let manifest_base = checked.parent().unwrap_or(&self.root);
                            // Only a `files` or a `view` manifest names files a companion reads.
                            // The `path` of an `api` stream is a URL path of the API, which a
                            // Pipeline that holds stages never reads from here.
                            if COMPANION_SOURCES.contains(&source_type) {
                                self.files(
                                    &manifest_doc,
                                    manifest_base,
                                    argument,
                                    source_type == "files",
                                )?;
                            }
                            if let Some(origin) =
                                manifest_doc.pointer("/origin/path").and_then(Value::as_str)
                            {
                                let root = self.inside(&self.root, origin, argument)?;
                                self.local_store(&root, argument)?;
                            }
                        }
                    } else if usage == Use::Companion {
                        return Err(unreadable(argument, "manifest"));
                    }
                }
            }
            if let Some(destination_block) = document
                .get("destination")
                .filter(|value| value.is_object())
            {
                let destination_type = blocks.destination_type.as_deref().unwrap_or_default();
                let allowed: Option<&[&str]> = match usage {
                    Use::Companion => Some(&COMPANION_DESTINATIONS),
                    Use::Status => Some(&STATUS_DESTINATIONS),
                    Use::Validate | Use::Read | Use::Write | Use::Destination => None,
                };
                if let Some(types) = allowed
                    && !types.contains(&destination_type)
                {
                    return Err(Refusal::new(
                        DESTINATION_TYPE_REFUSED,
                        argument,
                        format!(
                            "The destination type is `{destination_type}`. This tool takes only a destination of type {}.",
                            quoted(types)
                        ),
                    ));
                }
                if matches!(usage, Use::Write | Use::Companion | Use::Destination)
                    || (usage == Use::Status && destination_type == "duckdb")
                {
                    for section in ["config", "secrets"] {
                        if let Some(map) = destination_block.get(section) {
                            link(map, "path", directory)?;
                            link(map, "path", &self.root)?;
                            if matches!(usage, Use::Companion | Use::Write | Use::Destination)
                                && destination_type == "local"
                                && let Some(path) = map.get("path").and_then(Value::as_str)
                            {
                                let root = self.inside(directory, path, argument)?;
                                self.local_store(&root, argument)?;
                                self.local_store(
                                    &self.inside(&self.root, path, argument)?,
                                    argument,
                                )?;
                            }
                        }
                    }
                }
            }
        }
        // A Pipeline without blocks is not a form `runnel` loads: it refuses the document with
        // its own diagnostic, so nothing of it is read or written.
        Ok(())
    }

    /// The local adapter opens these store internals underneath the directory named in a document.
    fn local_store(&self, root: &Path, argument: &str) -> Result<(), Refusal> {
        let invalid = || {
            Refusal::new(
                PATH_OUTSIDE,
                argument,
                "A local store contains a link or an unreadable internal path.",
            )
        };
        let objects = root.join("objects");
        for (path, directory) in [
            (objects.clone(), true),
            (root.join("lock"), false),
            (root.join("generation"), false),
            (root.join(".runnel-unsynced"), false),
        ] {
            match path.symlink_metadata() {
                Ok(metadata)
                    if (directory && metadata.is_dir()) || (!directory && metadata.is_file()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(invalid()),
            }
        }
        let entries = match objects.read_dir() {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(_) => return Err(invalid()),
        };
        for entry in entries {
            let entry = entry.map_err(|_| invalid())?;
            if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
                return Err(invalid());
            }
        }
        Ok(())
    }

    /// The `extra_ca_file` of a Source's `network` block names a file that `runnel` reads for the
    /// trust roots of its requests. It is judged as the path of a companion's file: from the
    /// document's directory and from the working directory, which is where `runnel` runs.
    fn extra_ca_file(
        &self,
        document: &Value,
        directory: &Path,
        argument: &str,
    ) -> Result<(), Refusal> {
        if let Some(text) = document
            .pointer("/network/extra_ca_file")
            .and_then(Value::as_str)
        {
            self.inside(directory, text, argument)?;
            self.inside(&self.root, text, argument)?;
        }
        Ok(())
    }

    /// Every file a companion tool reads from `document` (see [`FILE_KEYS`]) must be inside the
    /// working directory, judged from `directory` (the directory of the document, where a
    /// companion resolves the name) and from the working directory. A `gs://` address is not a
    /// local file: the files source reads it from Cloud Storage, and any other address is refused.
    fn files(
        &self,
        document: &Value,
        directory: &Path,
        argument: &str,
        files_source: bool,
    ) -> Result<(), Refusal> {
        let mut names = Vec::new();
        file_names(document, &mut names);
        for (key, name) in names {
            if !(files_source && key == "path" && name.starts_with("gs://")) {
                self.inside(directory, name, argument)?;
                self.inside(&self.root, name, argument)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    /// A new directory with a `work` directory and an `outside` directory in it.
    fn sandbox(name: &str) -> (PathBuf, Workdir) {
        let dir = std::env::temp_dir().join(format!(
            "runnel-mcp-confine-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work/nested")).unwrap();
        std::fs::create_dir_all(dir.join("outside")).unwrap();
        let dir = dir.canonicalize().unwrap();
        let workdir = Workdir::open(&dir.join("work")).unwrap();
        (dir, workdir)
    }

    fn code(result: Result<impl std::fmt::Debug, Refusal>) -> &'static str {
        result.unwrap_err().code
    }

    #[test]
    fn a_path_inside_is_accepted_relative_or_absolute() {
        let (dir, workdir) = sandbox("inside");
        std::fs::write(dir.join("work/nested/pipeline.yaml"), "id: a\n").unwrap();
        let expected = dir.join("work/nested/pipeline.yaml");
        assert_eq!(
            workdir.file("nested/pipeline.yaml", "/p").unwrap(),
            expected
        );
        assert_eq!(
            workdir
                .file("nested/../nested/./pipeline.yaml", "/p")
                .unwrap(),
            expected
        );
        assert_eq!(
            workdir.file(expected.to_str().unwrap(), "/p").unwrap(),
            expected
        );
        assert_eq!(
            code(workdir.file("nested/missing.yaml", "/p")),
            ARGUMENT_INVALID
        );
        assert_eq!(code(workdir.file("", "/p")), ARGUMENT_INVALID);
    }

    #[test]
    fn a_path_outside_is_refused_by_name_by_parent_and_by_address() {
        let (dir, workdir) = sandbox("outside");
        std::fs::write(dir.join("outside/secret.yaml"), "id: a\n").unwrap();
        let absolute = dir.join("outside/secret.yaml");
        for text in [
            "../outside/secret.yaml",
            "nested/../../outside/secret.yaml",
            "../../../../../../../../etc/hosts",
            absolute.to_str().unwrap(),
            "gs://bucket/pipeline.yaml",
            "../outside/not-there.yaml",
        ] {
            assert_eq!(code(workdir.file(text, "/p")), PATH_OUTSIDE, "{text}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_that_leaves_the_directory_is_refused() {
        let (dir, workdir) = sandbox("symlink");
        std::fs::write(dir.join("outside/secret.yaml"), "id: a\n").unwrap();
        std::os::unix::fs::symlink(dir.join("outside"), dir.join("work/door")).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/secret.yaml"), dir.join("work/file.yaml"))
            .unwrap();
        assert_eq!(code(workdir.file("door/secret.yaml", "/p")), PATH_OUTSIDE);
        assert_eq!(code(workdir.file("file.yaml", "/p")), PATH_OUTSIDE);
        assert_eq!(code(workdir.file("door/new.yaml", "/p")), PATH_OUTSIDE);
        // `door/..` is the parent of the link's target, which a reading by name would miss.
        std::fs::create_dir_all(dir.join("outside/sub")).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/sub"), dir.join("work/deep")).unwrap();
        assert_eq!(
            code(workdir.file("deep/../secret.yaml", "/p")),
            PATH_OUTSIDE
        );
        assert_eq!(code(workdir.file("new/../file.yaml", "/p")), PATH_OUTSIDE);
    }

    /// Writes a bundle in the working directory and returns its Pipeline: `manifest` under
    /// `manifests/m/manifest.yaml`, and `pipelines/pipeline.yaml` whose `source` block names
    /// it and holds the lines of `source`, whose `destination` block is `destination`, and which
    /// ends with `rest`.
    fn bundle(dir: &Path, rest: &str, source: &str, manifest: &str, destination: &str) -> PathBuf {
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("manifests/m")).unwrap();
        std::fs::create_dir_all(work.join("pipelines")).unwrap();
        std::fs::write(work.join("manifests/m/manifest.yaml"), manifest).unwrap();
        let pipeline = work.join("pipelines/pipeline.yaml");
        std::fs::write(
            &pipeline,
            format!(
                "kind: pipeline\nsource:\n  manifest: m\n{source}destination:\n{destination}{rest}"
            ),
        )
        .unwrap();
        pipeline
    }

    /// A manifest of an `api` source.
    const API: &str = "kind: manifest\n";
    /// A manifest of a `files` source, a type Runnel Transform and Runnel Enrich read, with no streams of its own.
    const FILES: &str = "kind: files\n";
    /// The destination block of a local directory inside the working directory.
    const LOCAL: &str = "  manifest: local\n  config:\n    path: data\n";

    fn view(origin: &Path) -> String {
        format!(
            "kind: runnel-view\norigin:\n  pipeline_id: a\n  path: {}\n  format: parquet\nstreams:\n  - name: items\n",
            origin.display()
        )
    }

    #[test]
    fn a_bundle_inside_is_accepted_for_every_use() {
        let (dir, workdir) = sandbox("bundle");
        let pipeline = bundle(&dir, "", "", API, LOCAL);
        for usage in [Use::Validate, Use::Read, Use::Write] {
            assert_eq!(workdir.pipeline(&pipeline, "/c", usage), Ok(()));
        }
    }

    #[test]
    fn a_destination_path_outside_is_refused_only_for_a_tool_that_writes() {
        let (dir, workdir) = sandbox("destination");
        let outside = format!(
            "  manifest: local\n  config:\n    path: {}\n",
            dir.join("outside/data").display()
        );
        for destination in [
            outside.as_str(),
            "  manifest: local\n  config:\n    path: ../../outside/data\n",
        ] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(workdir.pipeline(&path, "/c", Use::Read), Ok(()));
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Write)),
                PATH_OUTSIDE,
                "{destination}"
            );
        }
    }

    #[test]
    fn a_source_of_another_type_is_validated_but_not_read() {
        let (dir, workdir) = sandbox("type");
        let path = bundle(&dir, "", "", FILES, LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Read)),
            SOURCE_TYPE_REFUSED
        );
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Write)),
            SOURCE_TYPE_REFUSED
        );
    }

    /// The end of a Pipeline document whose `enrich` stage names `skip` as the file of its skip
    /// list.
    fn enrich_skip(skip: &str) -> String {
        format!("enrich:\n  memos:\n    input: {{stream: memo}}\n    skip:\n      path: {skip}\n")
    }

    #[test]
    fn a_file_of_a_companion_document_must_be_inside_the_working_directory() {
        let (dir, workdir) = sandbox("companion-skip");
        std::fs::create_dir_all(dir.join("work/pipelines")).unwrap();
        std::fs::write(dir.join("work/pipelines/keys.csv"), "id\n1\n").unwrap();
        std::fs::write(dir.join("outside/keys.csv"), "id\n1\n").unwrap();
        let inside = bundle(&dir, &enrich_skip("keys.csv"), "", FILES, LOCAL);
        assert_eq!(workdir.pipeline(&inside, "/c", Use::Companion), Ok(()));
        let absolute = dir.join("outside/keys.csv");
        for skip in [
            "../../outside/keys.csv",
            "nested/../../../outside/keys.csv",
            absolute.to_str().unwrap(),
        ] {
            let path = bundle(&dir, &enrich_skip(skip), "", FILES, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{skip}"
            );
        }
    }

    /// The end of a Pipeline document whose enrich operation names `files` as its instruction
    /// files.
    fn enrich_instructions(files: &str) -> String {
        format!(
            "enrich:\n  memos:\n    input: {{stream: memo}}\n    outputs:\n      memo:\n        operations:\n          summary:\n            instructions: [\"{files}\"]\n"
        )
    }

    #[test]
    fn an_instruction_file_of_an_enrich_operation_must_be_inside_the_working_directory() {
        let (dir, workdir) = sandbox("companion-instructions");
        std::fs::create_dir_all(dir.join("work/pipelines")).unwrap();
        std::fs::write(dir.join("work/pipelines/notes.md"), "Be brief.\n").unwrap();
        std::fs::write(dir.join("outside/secret.md"), "secret\n").unwrap();
        let inside = bundle(&dir, &enrich_instructions("notes.md"), "", FILES, LOCAL);
        assert_eq!(workdir.pipeline(&inside, "/c", Use::Companion), Ok(()));
        // Runnel Enrich reads each name from the pipeline's directory without a check of its own, so a
        // name with `..` would read a file outside the working directory if this check let it by.
        for files in [
            "../../outside/secret.md",
            "nested/../../../outside/secret.md",
        ] {
            let path = bundle(&dir, &enrich_instructions(files), "", FILES, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{files}"
            );
        }
    }

    #[test]
    fn a_prompt_an_sql_file_or_a_view_origin_outside_is_refused_for_a_companion() {
        let (dir, workdir) = sandbox("companion-files");
        let origin = dir.join("outside/origin");
        std::fs::create_dir_all(&origin).unwrap();
        let outside_view = view(&origin);
        let prompt = "enrich:\n  s:\n    input: {stream: t}\n    outputs:\n      t:\n        operations:\n          a:\n            prompt: ../../outside/prompt.md\n";
        let sql = "transform:\n  s:\n    inputs: [{stream: t}]\n    outputs:\n      t:\n        sql: /etc/passwd.sql\n";
        for (rest, manifest) in [(prompt, FILES), (sql, FILES), ("", outside_view.as_str())] {
            let path = bundle(&dir, rest, "", manifest, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{rest}{manifest}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_manifest_that_is_not_a_regular_file_is_refused() {
        let (dir, workdir) = sandbox("nonregular");
        let path = bundle(&dir, "", "", API, LOCAL);
        let manifest = dir.join("work/manifests/m/manifest.yaml");
        std::fs::remove_file(&manifest).unwrap();
        std::fs::create_dir(&manifest).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/pipeline", Use::Status)),
            ARGUMENT_INVALID
        );
    }

    #[test]
    fn the_origin_in_a_view_manifest_is_confined_for_a_companion_only() {
        let (dir, workdir) = sandbox("companion-manifest");
        std::fs::create_dir_all(dir.join("outside/origin")).unwrap();
        let path = bundle(&dir, "", "", &view(&dir.join("outside/origin")), LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
        // Validation reads no origin, so the same documents pass it.
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        std::fs::create_dir_all(dir.join("work/origin")).unwrap();
        let path = bundle(&dir, "", "", &view(&dir.join("work/origin")), LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Companion), Ok(()));
    }

    #[test]
    fn a_companion_refuses_a_document_it_cannot_read_and_others_pass_it() {
        let (dir, workdir) = sandbox("companion-unreadable");
        let path = bundle(&dir, "", "", FILES, LOCAL);
        std::fs::write(&path, "kind: pipeline\nsource: [\n").unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            ARGUMENT_INVALID
        );
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        let path = bundle(&dir, "", "", "kind: [\n", LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            ARGUMENT_INVALID
        );
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
    }

    #[test]
    fn a_view_origin_inside_and_a_files_address_are_accepted_for_a_companion() {
        let (dir, workdir) = sandbox("companion-ok");
        std::fs::create_dir_all(dir.join("work/origin")).unwrap();
        let inside_view = view(&dir.join("work/origin"));
        let files = "kind: files\nstreams:\n  - path: gs://bucket/prefix/\n";
        for manifest in [inside_view.as_str(), files] {
            let path = bundle(&dir, "", "", manifest, LOCAL);
            assert_eq!(
                workdir.pipeline(&path, "/c", Use::Companion),
                Ok(()),
                "{manifest}"
            );
        }
        // A tool that reads only api sources still refuses the view.
        let path = bundle(&dir, "", "", &inside_view, LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Read)),
            SOURCE_TYPE_REFUSED
        );
    }

    /// Only `gs://` is a files address a companion may read here. A companion child gets the Google
    /// credential settings and no AWS or Azure variable, and a files stream of `s3://` or `az://` is
    /// read through a source `config` whose `endpoint` the document chooses: neither has the
    /// guarantee that the one fixed public endpoint of Cloud Storage gives. They stay refused as
    /// addresses outside the working directory until the owner decides how a companion gets those
    /// credentials (`docs/operations/mcp.md`, "Paths stay in the working directory").
    #[test]
    fn a_files_address_other_than_gs_is_refused_for_a_companion() {
        let (dir, workdir) = sandbox("files-schemes");
        for address in [
            "s3://bucket/prefix/",
            "az://container/prefix/",
            "file:///data/prefix/",
            "https://host.example/prefix/",
        ] {
            let files = format!("kind: files\nstreams:\n  - path: {address}\n");
            let path = bundle(&dir, "", "", &files, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                PATH_OUTSIDE,
                "{address}"
            );
        }
    }

    #[test]
    fn cloud_uris_are_refused_in_local_companion_file_fields() {
        let (dir, workdir) = sandbox("local-file-uri");
        let rest = "enrich:\n  s:\n    input: {stream: t}\n    outputs:\n      t:\n        operations:\n          summary:\n            instructions: [gs://example/instructions.md]\n";
        let path = bundle(&dir, rest, "", FILES, LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    #[cfg(unix)]
    #[test]
    fn local_companion_stores_refuse_links_in_their_internal_layout() {
        let (dir, workdir) = sandbox("local-store-internals");
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("pipelines/out")).unwrap();
        let path = bundle(
            &dir,
            "",
            "",
            FILES,
            "  manifest: local\n  config:\n    path: out\n",
        );
        let objects = work.join("pipelines/out/objects");
        std::os::unix::fs::symlink(dir.join("outside"), &objects).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );

        std::fs::remove_file(&objects).unwrap();
        std::fs::create_dir(&objects).unwrap();
        std::os::unix::fs::symlink(dir.join("outside"), objects.join("entry")).unwrap();
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_destination_outside_is_refused_for_a_companion_that_writes() {
        let (dir, workdir) = sandbox("companion-destination");
        let path = bundle(
            &dir,
            "",
            "",
            FILES,
            "  manifest: local\n  config:\n    path: ../../outside/data\n",
        );
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_stage_on_an_api_source_is_accepted_for_a_companion() {
        let (dir, workdir) = sandbox("companion-api-stage");
        let api = "kind: manifest\nstreams:\n  - name: items\n    path: /items\n";
        let stage = "transform:\n  s:\n    inputs: [{stream: items}]\n    outputs:\n      t:\n        sql: t.sql\n";
        let path = bundle(&dir, stage, "", api, LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Companion), Ok(()));
        // The same URL path is no refusal only because it is no file: the SQL still is one.
        let outside = stage.replace("t.sql", "../../outside/t.sql");
        let path = bundle(&dir, &outside, "", api, LOCAL);
        assert_eq!(
            code(workdir.pipeline(&path, "/c", Use::Companion)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn a_companion_reads_only_its_source_types_and_writes_only_its_destination_types() {
        let (dir, workdir) = sandbox("companion-types");
        for manifest in [API, "kind: postgres\n"] {
            let path = bundle(&dir, "", "", manifest, LOCAL);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                SOURCE_TYPE_REFUSED,
                "{manifest}"
            );
        }
        for destination in [
            "  manifest: iceberg\n  config:\n    catalog: https://catalog.example\n",
            "  manifest: bigquery\n",
        ] {
            let path = bundle(&dir, "", "", FILES, destination);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Companion)),
                DESTINATION_TYPE_REFUSED,
                "{destination}"
            );
        }
        let path = bundle(
            &dir,
            "",
            "",
            FILES,
            "  manifest: gcs\n  config:\n    bucket: b\n",
        );
        assert_eq!(workdir.pipeline(&path, "/c", Use::Companion), Ok(()));
    }

    #[test]
    fn status_takes_the_commit_pointer_of_a_gcs_or_bigquery_destination_only() {
        let (dir, workdir) = sandbox("status-types");
        for destination in [LOCAL, "  manifest: iceberg\n"] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(
                code(workdir.pipeline(&path, "/c", Use::Status)),
                DESTINATION_TYPE_REFUSED,
                "{destination}"
            );
        }
        for destination in [
            "  manifest: gcs\n  config:\n    bucket: b\n",
            "  manifest: bigquery\n",
            "  manifest: duckdb\n  config:\n    path: data.duckdb\n",
        ] {
            let path = bundle(&dir, "", "", API, destination);
            assert_eq!(
                workdir.pipeline(&path, "/c", Use::Status),
                Ok(()),
                "{destination}"
            );
        }
    }

    #[test]
    fn an_extra_ca_file_outside_the_working_directory_is_refused_for_every_use() {
        let (dir, workdir) = sandbox("ca-file");
        std::fs::create_dir_all(dir.join("work/pipelines")).unwrap();
        std::fs::write(dir.join("outside/ca.pem"), "x").unwrap();
        std::fs::write(dir.join("work/pipelines/ca.pem"), "x").unwrap();
        let absolute = format!(
            "  network:\n    extra_ca_file: {}\n",
            dir.join("outside/ca.pem").display()
        );
        let relative = "  network:\n    extra_ca_file: ../../outside/ca.pem\n";
        for source in [absolute.as_str(), relative] {
            // A destination every use takes, so that the refusal is the certificate's.
            let path = bundle(
                &dir,
                "",
                source,
                FILES,
                "  manifest: gcs\n  config:\n    bucket: b\n",
            );
            for usage in [
                Use::Validate,
                Use::Read,
                Use::Write,
                Use::Status,
                Use::Companion,
            ] {
                assert_eq!(
                    code(workdir.pipeline(&path, "/c", usage)),
                    PATH_OUTSIDE,
                    "{source}"
                );
            }
        }
        let inside = "  network:\n    extra_ca_file: ca.pem\n";
        let path = bundle(&dir, "", inside, API, LOCAL);
        assert_eq!(workdir.pipeline(&path, "/c", Use::Validate), Ok(()));
        assert_eq!(workdir.pipeline(&path, "/c", Use::Read), Ok(()));
    }

    fn write_block_bundle(dir: &Path, pipeline_yaml: &str) -> PathBuf {
        let work = dir.join("work");
        std::fs::create_dir_all(work.join("manifests/pokeapi")).unwrap();
        std::fs::create_dir_all(work.join("pipelines/p")).unwrap();
        std::fs::write(
            work.join("manifests/pokeapi/manifest.yaml"),
            "api_version: runnel/v1\nkind: manifest\nid: pokeapi\nversion: 0.1.0\nbase_url: https://example.invalid\nstreams: []\n",
        )
        .unwrap();
        let pipeline = work.join("pipelines/p/pipeline.yaml");
        std::fs::write(&pipeline, pipeline_yaml).unwrap();
        pipeline
    }

    #[test]
    fn block_pipeline_refuses_relative_parent_escape() {
        let (dir, workdir) = sandbox("block-relative");
        // Destination path relative `..` escape.
        let conn = write_block_bundle(
            &dir,
            "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: ../../../outside/escape\n",
        );
        assert_eq!(
            code(workdir.pipeline(&conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );
        // Source manifest relative `..` escape.
        let manifest_escape = write_block_bundle(
            &dir,
            "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: ../../outside\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        );
        assert_eq!(
            code(workdir.pipeline(&manifest_escape, "/c", Use::Validate)),
            PATH_OUTSIDE
        );
        // Source network extra_ca_file relative `..` escape.
        let ca_conn = write_block_bundle(
            &dir,
            "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\n  network:\n    extra_ca_file: ../../../outside/ca.pem\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        );
        assert_eq!(
            code(workdir.pipeline(&ca_conn, "/c", Use::Read)),
            PATH_OUTSIDE
        );
        // Destination secrets path relative `..` escape.
        let secret_path_conn = write_block_bundle(
            &dir,
            "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  secrets:\n    path: ../../../outside/escape\n",
        );
        assert_eq!(
            code(workdir.pipeline(&secret_path_conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );
    }

    #[test]
    fn block_pipeline_refuses_absolute_path_escape() {
        let (dir, workdir) = sandbox("block-absolute");
        let outside = dir.join("outside/escape");
        // Destination path absolute escape (local).
        let conn = write_block_bundle(
            &dir,
            &format!(
                "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: {}\n",
                outside.display()
            ),
        );
        assert_eq!(
            code(workdir.pipeline(&conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );
        // Source manifest absolute escape.
        let manifest_escape = write_block_bundle(
            &dir,
            &format!(
                "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: {}\ndestination:\n  manifest: local\n  config:\n    path: data\n",
                dir.join("outside").display()
            ),
        );
        assert_eq!(
            code(workdir.pipeline(&manifest_escape, "/c", Use::Validate)),
            PATH_OUTSIDE
        );
        // Destination path absolute escape (duckdb status).
        let duckdb_conn = write_block_bundle(
            &dir,
            &format!(
                "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: duckdb\n  config:\n    path: {}\n",
                dir.join("outside/state.duckdb").display()
            ),
        );
        assert_eq!(
            code(workdir.pipeline(&duckdb_conn, "/c", Use::Status)),
            PATH_OUTSIDE
        );
    }

    #[cfg(unix)]
    #[test]
    fn block_pipeline_refuses_symbolic_link_escape() {
        let (dir, workdir) = sandbox("block-symlink");
        std::fs::write(
            dir.join("outside/manifest.yaml"),
            "api_version: runnel/v1\nkind: manifest\nid: pokeapi\nversion: 0.1.0\nbase_url: https://example.invalid\nstreams: []\n",
        )
        .unwrap();
        let conn = write_block_bundle(
            &dir,
            "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: link-out/data\n",
        );
        std::os::unix::fs::symlink(dir.join("outside"), dir.join("work/pipelines/p/link-out"))
            .unwrap();
        assert_eq!(
            code(workdir.pipeline(&conn, "/c", Use::Write)),
            PATH_OUTSIDE
        );

        let manifest_path = dir.join("work/manifests/pokeapi/manifest.yaml");
        std::fs::remove_file(&manifest_path).unwrap();
        std::os::unix::fs::symlink(dir.join("outside/manifest.yaml"), &manifest_path).unwrap();
        let safe_dest_conn = dir.join("work/pipelines/p/pipeline.yaml");
        std::fs::write(
            &safe_dest_conn,
            "api_version: runnel/v1\nkind: pipeline\nid: p\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\n  config:\n    path: data\n",
        )
        .unwrap();
        assert_eq!(
            code(workdir.pipeline(&safe_dest_conn, "/c", Use::Validate)),
            PATH_OUTSIDE
        );
    }
}
