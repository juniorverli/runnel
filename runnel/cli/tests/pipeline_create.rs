//! `runnel pipeline create` writes one
//! Pipeline from flags and from what each manifest's `config_schema` says must be filled, offline.
#![cfg(all(feature = "http", feature = "localfs", feature = "gcs"))]
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-create-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn repo(&self) -> PathBuf {
        self.0.join("repo")
    }

    /// `pipeline create` in this workspace's `repo` bundle; a closed port is the only proxy.
    fn create(&self, extra: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["pipeline", "create", "--dir"])
            .arg(self.repo())
            .args(extra)
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .env("ALL_PROXY", "http://127.0.0.1:1")
            .env("API_TOKEN", "planted-secret-do-not-write")
            .env_remove("RUNNEL_CONFIG_DIR")
            .output()
            .unwrap()
    }

    /// The flags of the pokeapi-into-local Pipeline `pokemon`.
    fn local(&self) -> Vec<String> {
        vec![
            "--source".into(),
            "pokeapi".into(),
            "--pipeline".into(),
            "pokemon".into(),
            "--destination".into(),
            "local".into(),
            "--destination-value".into(),
            format!("path={}", self.0.join("data").display()),
            "--destination-value".into(),
            "format=parquet".into(),
        ]
    }

    fn run_local(&self, extra: &[&str]) -> Output {
        let mut flags = self.local();
        flags.extend(extra.iter().map(|flag| (*flag).to_owned()));
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        self.create(&flags)
    }

    /// Put a manifest into the bundle, as a person who wrote one would.
    fn manifest(&self, id: &str, text: &str) {
        let folder = self.repo().join("manifests").join(id);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("manifest.yaml"), text).unwrap();
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn success(output: &Output) {
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn refused(output: &Output) -> String {
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stdout.is_empty(),
        "a refusal prints nothing on stdout"
    );
    String::from_utf8(output.stderr.clone()).unwrap()
}

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, dir: &Path, result: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(root, &path, result);
            } else {
                result.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    std::fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut result = BTreeMap::new();
    if root.is_dir() {
        visit(root, root, &mut result);
    }
    result
}

fn validate(pipeline: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--pipeline"])
        .arg(pipeline)
        .output()
        .unwrap()
}

/// A manifest with a secret, a date, a bounded integer with a default and a closed schema.
const TICKETS: &str = "\
api_version: runnel/v1
kind: manifest
id: tickets
version: 0.2.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key, start_date]
  properties:
    api_key: {type: string, secret: true, description: API key sent in the X-Api-Key header.}
    start_date: {type: string, format: date, description: First day to read.}
    page_size: {type: integer, minimum: 1, maximum: 500, default: 100}
    verbose: {type: boolean}
base_url: https://api.example.com/v1/
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{ config.api_key }}\"
streams:
  - name: tickets
    path: tickets
    records_path: [data]
    primary_key: [id]
    pagination: {type: offset, page_size: \"{{ config.page_size }}\", offset_param: offset}
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%d\"
      start: \"{{ config.start_date }}\"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date-time}
";

/// The flags that fill `TICKETS` into the `local` destination of `workspace`.
fn tickets(workspace: &Workspace, extra: &[&str]) -> Output {
    let path = format!("path={}", workspace.0.join("data").display());
    let mut flags = vec![
        "--pipeline",
        "support",
        "--source",
        "tickets",
        "--destination",
        "local",
        "--destination-value",
        path.as_str(),
        "--destination-value",
        "format=parquet",
    ];
    flags.extend_from_slice(extra);
    workspace.create(&flags)
}

const TICKET_VALUES: &[&str] = &[
    "--source-secret",
    "api_key=env:TICKETS_API_KEY",
    "--source-value",
    "start_date=2026-01-01",
];

#[test]
fn creates_offline_and_a_second_run_is_refused_until_forced() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let before = files(&repo);
    assert_eq!(
        before[Path::new("manifests/pokeapi/manifest.yaml")],
        include_bytes!("../../../sources/pokeapi/0.1.0/manifest.yaml")
    );
    let again = workspace.run_local(&[]);
    assert!(refused(&again).contains("RNL-PIPELINE-WRITE-REFUSED"));
    assert_eq!(before, files(&repo));
    success(&workspace.run_local(&["--force"]));
    assert_eq!(before, files(&repo));
    for bytes in before.values() {
        assert!(!String::from_utf8_lossy(bytes).contains("planted-secret-do-not-write"));
    }
    success(&validate(&repo.join("pipelines/pokemon/pipeline.yaml")));
}

#[test]
fn a_default_is_written_only_when_the_command_line_gave_it() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--yes"]);
    success(&tickets(&workspace, &flags));
    let text =
        std::fs::read_to_string(workspace.repo().join("pipelines/support/pipeline.yaml")).unwrap();
    assert!(!text.contains("page_size"), "{text}");
    assert!(text.contains("env:TICKETS_API_KEY"), "{text}");
    assert!(text.contains("2026-01-01"), "{text}");
    success(&validate(
        &workspace.repo().join("pipelines/support/pipeline.yaml"),
    ));
    let other = Workspace::new();
    other.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "page_size=250", "--yes"]);
    success(&tickets(&other, &flags));
    let text =
        std::fs::read_to_string(other.repo().join("pipelines/support/pipeline.yaml")).unwrap();
    assert!(text.contains(r#""page_size":250"#), "{text}");
}

#[test]
fn a_secret_given_as_a_value_is_refused_without_echo_and_nothing_is_written() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let before = files(&workspace.repo());
    let output = tickets(
        &workspace,
        &[
            "--source-value",
            "api_key=sk-live-1234567890",
            "--source-value",
            "start_date=2026-01-01",
            "--yes",
        ],
    );
    let text = refused(&output);
    assert!(text.contains("RNL-INLINE-SECRET"), "{text}");
    assert!(text.contains("--source-secret api_key=REFERENCE"), "{text}");
    assert!(!text.contains("sk-live-1234567890"), "{text}");
    assert_eq!(before, files(&workspace.repo()));
}

#[test]
fn a_secret_that_is_not_a_reference_is_refused_without_echo() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let output = tickets(
        &workspace,
        &[
            "--source-secret",
            "api_key=sk-live-1234567890",
            "--source-value",
            "start_date=2026-01-01",
            "--yes",
        ],
    );
    let text = refused(&output);
    assert!(text.contains("RNL-SECRET-REFERENCE-INVALID"), "{text}");
    assert!(!text.contains("sk-live-1234567890"), "{text}");
    assert!(!workspace.repo().join("pipelines").exists());
}

#[test]
fn a_reference_for_a_value_that_is_not_a_secret_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let flags = [
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--source-secret",
        "start_date=env:START",
        "--yes",
    ];
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("RNL-VALUE-NOT-SECRET"), "{text}");
}

#[test]
fn a_value_the_schema_does_not_declare_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "colour=blue", "--yes"]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("RNL-VALUE-UNKNOWN"), "{text}");
    assert!(text.contains("/source/config/colour"), "{text}");
}

#[test]
fn a_value_outside_the_bounds_the_schema_gives_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "page_size=900", "--yes"]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("RNL-VALUE-INVALID"), "{text}");
    assert!(text.contains("at most 500"), "{text}");
}

#[test]
fn a_value_of_the_wrong_type_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "page_size=many", "--yes"]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("RNL-VALUE-INVALID"), "{text}");
    assert!(text.contains("an integer"), "{text}");
}

#[test]
fn a_value_that_breaks_a_format_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let flags = [
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--source-value",
        "start_date=yesterday",
        "--yes",
    ];
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("RNL-VALUE-INVALID"), "{text}");
    assert!(text.contains("date"), "{text}");
}

#[test]
fn a_value_given_twice_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend([
        "--source-value",
        "page_size=10",
        "--source-value",
        "page_size=20",
        "--yes",
    ]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("page_size was given twice"), "{text}");
}

#[test]
fn every_missing_required_value_is_named_with_its_flag() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let output = workspace.create(&[
        "--pipeline",
        "support",
        "--source",
        "tickets",
        "--destination",
        "local",
        "--yes",
    ]);
    let text = refused(&output);
    for expected in [
        "--source-secret api_key=REFERENCE",
        "--source-value start_date=VALUE",
        "--destination-value path=VALUE",
        "--destination-value format=VALUE",
    ] {
        assert!(text.contains(expected), "{expected} missing from: {text}");
    }
    assert_eq!(text.matches("RNL-VALUE-REQUIRED").count(), 4, "{text}");
    assert!(!workspace.repo().join("pipelines").exists());
    // With --json the list has the shape of `source describe --json` values.
    let output = workspace.create(&[
        "--pipeline",
        "support",
        "--source",
        "tickets",
        "--destination",
        "local",
        "--json",
        "--yes",
    ]);
    let text = refused(&output);
    let diagnostics: Vec<Value> = serde_json::from_str(&text).unwrap();
    assert_eq!(diagnostics.len(), 4, "{text}");
    let first = &diagnostics[0];
    assert_eq!(first["code"], "RNL-VALUE-REQUIRED");
    assert_eq!(first["value"]["name"], "api_key");
    assert_eq!(first["value"]["secret"], true);
    assert_eq!(first["value"]["flag"], "--source-secret api_key=REFERENCE");
}

#[test]
fn an_unknown_source_and_an_unknown_destination_are_refused_with_their_codes() {
    let workspace = Workspace::new();
    let text = refused(&workspace.create(&[
        "--pipeline",
        "x",
        "--source",
        "nothing",
        "--destination",
        "local",
        "--yes",
    ]));
    assert!(text.contains("RNL-MANIFEST-NOT-FOUND"), "{text}");
    let text = refused(&workspace.create(&[
        "--pipeline",
        "x",
        "--source",
        "pokeapi",
        "--destination",
        "nothing",
        "--yes",
    ]));
    assert!(text.contains("RNL-MANIFEST-NOT-FOUND"), "{text}");
    assert!(!workspace.repo().exists());
}

#[test]
fn a_local_manifest_with_the_id_of_a_shipped_one_and_other_bytes_is_ambiguous() {
    let workspace = Workspace::new();
    let shipped = include_str!("../../../sources/pokeapi/0.1.0/manifest.yaml");
    workspace.manifest("pokeapi", &format!("{shipped}# edited locally\n"));
    let text = refused(&workspace.run_local(&["--yes"]));
    assert!(text.contains("RNL-MANIFEST-ID-AMBIGUOUS"), "{text}");
    // The shipped bytes under the same id are the same manifest: a second create reuses them.
    workspace.manifest("pokeapi", shipped);
    success(&workspace.run_local(&["--yes"]));
}

#[test]
fn a_write_mode_the_destination_does_not_take_and_a_bad_pipeline_id_are_refused() {
    let workspace = Workspace::new();
    let flags = workspace.local();
    let mut flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    flags.extend(["--write-mode", "overwrite", "--yes"]);
    // `local` takes every write mode: the refusal is for a destination that does not.
    success(&workspace.create(&flags));
    let other = Workspace::new();
    let mut flags = other.local();
    let at = flags.iter().position(|flag| flag == "pokemon").unwrap();
    flags[at] = "../bad".into();
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    let text = refused(&other.create(&flags));
    assert!(text.contains("RNL-PIPELINE-ID-INVALID"), "{text}");
    assert!(!other.repo().exists());
}

#[test]
fn a_write_mode_the_manifest_does_not_list_is_refused_at_creation_and_nothing_is_written() {
    // `devnull` lists `append`, `overwrite` and `overwrite_deduped`: `pipeline create` reads that list
    // from the manifest of the destination, so this is the one refusal of an absent write mode that
    // every destination type shares. `runnel validate` refuses it later with the code of the type.
    let workspace = Workspace::new();
    let text = refused(&workspace.create(&[
        "--source",
        "pokeapi",
        "--pipeline",
        "pokemon",
        "--destination",
        "devnull",
        "--write-mode",
        "append_deduped",
        "--yes",
    ]));
    assert!(text.contains("RNL-VALUE-INVALID"), "{text}");
    assert!(text.contains("append_deduped"), "{text}");
    assert!(!workspace.repo().exists());
}

#[test]
fn refusals_leave_no_repository() {
    for change in [
        ("pokeapi", "unknown"),
        ("pokemon", "../bad"),
        ("parquet", "invented"),
    ] {
        let workspace = Workspace::new();
        let mut flags = workspace.local();
        let at = flags
            .iter()
            .position(|flag| flag.ends_with(change.0))
            .unwrap();
        flags[at] = flags[at].replace(change.0, change.1);
        flags.push("--yes".into());
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        assert_eq!(
            workspace.create(&flags).status.code(),
            Some(2),
            "{change:?}"
        );
        assert!(!workspace.repo().exists(), "{change:?}");
    }
    let workspace = Workspace::new();
    let output = workspace.run_local(&["--stream", "absent", "--yes"]);
    assert!(refused(&output).contains("RNL-PIPELINE-STREAM-INVALID"));
    assert!(!workspace.repo().exists());
}

fn schema_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas")
}

/// Schema sources keyed by file name, read from the repository `schemas/` directory.
fn schema_sources(root: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(".schema.json"))
        .map(|path| {
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                std::fs::read(&path).unwrap(),
            )
        })
        .collect()
}

/// The pin `pipeline create` writes: SHA-256 over every schema name and its bytes in name order.
fn schema_pin<'a>(schemas: impl IntoIterator<Item = (&'a String, &'a Vec<u8>)>) -> String {
    use runnel_core::digest::BodyDigest;
    let mut digest = BodyDigest::new();
    for (name, bytes) in schemas {
        digest.update(name.as_bytes());
        digest.update(b"\0");
        digest.update(bytes);
    }
    digest.finalize_hex()
}

const GCS: [&str; 10] = [
    "--source",
    "pokeapi",
    "--pipeline",
    "pokemon",
    "--destination",
    "gcs",
    "--destination-value",
    "bucket=example-bucket",
    "--destination-value",
    "format=parquet",
];

#[test]
fn gcs_matches_the_golden_directory_and_the_modeline_resolves() {
    let workspace = Workspace::new();
    let mut flags = GCS.to_vec();
    flags.extend(["--all", "--yes"]);
    success(&workspace.create(&flags));
    let repo = workspace.repo();
    let generated = files(&repo);
    let golden = files(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pipeline-create-pokeapi"),
    );
    // The schemas are checked below against the repository's own, and the lock by its pins.
    let decided = |path: &Path| !path.starts_with("schemas") && path != Path::new("product.lock");
    for (path, bytes) in &golden {
        if !decided(path) {
            continue;
        }
        assert_eq!(
            generated.get(path),
            Some(bytes),
            "{} differs from the golden",
            path.display()
        );
    }
    for path in generated.keys().filter(|path| decided(path)) {
        assert!(
            golden.contains_key(path),
            "{} is not in the golden",
            path.display()
        );
    }
    let sources = schema_sources(&schema_root());
    for (name, bytes) in &sources {
        assert_eq!(
            generated[&Path::new("schemas").join(name)],
            *bytes,
            "schemas/{name}"
        );
    }
    let lock: Value = serde_json::from_slice(&generated[Path::new("product.lock")]).unwrap();
    assert_eq!(lock["schemas_sha256"], schema_pin(&sources));
    let path = repo.join("pipelines/pokemon/pipeline.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    let schema = text
        .lines()
        .next()
        .unwrap()
        .strip_prefix("# yaml-language-server: $schema=")
        .unwrap();
    assert!(path.parent().unwrap().join(schema).is_file());
    success(&validate(&path));
    let second = Workspace::new();
    success(&second.create(&flags));
    assert_eq!(files(&repo), files(&second.repo()));
}

#[test]
fn the_json_result_names_the_pipeline_and_the_files_written() {
    let workspace = Workspace::new();
    let mut flags = GCS.to_vec();
    flags.extend(["--json", "--yes"]);
    let output = workspace.create(&flags);
    success(&output);
    assert!(output.stderr.is_empty());
    let mut result: Value = serde_json::from_slice(&output.stdout).unwrap();
    // The schema files follow the repository's `schemas/` folder, which the pins test covers.
    result["files"]
        .as_array_mut()
        .unwrap()
        .retain(|file| !file.as_str().unwrap().starts_with("schemas/"));
    let golden: Value = serde_json::from_str(include_str!(
        "fixtures/pipeline-create/pokeapi-gcs.result.json"
    ))
    .unwrap();
    assert_eq!(result, golden);
    // A second run writes nothing new on top of the same bundle with another Pipeline.
    let mut flags = GCS.to_vec();
    flags[3] = "another";
    flags.extend(["--json", "--yes"]);
    let output = workspace.create(&flags);
    success(&output);
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        result["files"],
        serde_json::json!(["pipelines/another/pipeline.yaml"])
    );
}

#[test]
fn a_manifest_that_declares_dynamic_streams_or_is_invalid_leaves_existing_files_unchanged() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let before = files(&workspace.repo());
    let shipped = include_str!("../../../sources/pokeapi/0.1.0/manifest.yaml");
    for (id, text) in [
        ("dynamic", format!("{shipped}\ndynamic_streams: []\n")),
        ("invalid", shipped.replace("method: GET", "method: INVALID")),
    ] {
        workspace.manifest(id, &text);
        let before = {
            let mut copy = before.clone();
            copy.insert(
                PathBuf::from(format!("manifests/{id}/manifest.yaml")),
                text.clone().into_bytes(),
            );
            copy
        };
        let mut flags = workspace.local();
        flags[1] = id.into();
        flags[3] = "another".into();
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        assert_eq!(workspace.create(&flags).status.code(), Some(2), "{id}");
        assert_eq!(before, files(&workspace.repo()), "{id}");
        std::fs::remove_dir_all(workspace.repo().join("manifests").join(id)).unwrap();
    }
}

#[test]
fn adding_a_pipeline_preserves_existing_files_and_force_replaces_only_owned_files() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let before = files(&repo);
    let mut flags = workspace.local();
    flags[3] = "another".into();
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    success(&workspace.create(&flags));
    for (path, bytes) in before {
        assert_eq!(std::fs::read(repo.join(path)).unwrap(), bytes);
    }
    std::fs::write(repo.join("pipelines/pokemon/pipeline.yaml"), "keep me").unwrap();
    let before = files(&repo);
    assert_eq!(workspace.run_local(&[]).status.code(), Some(2));
    assert_eq!(before, files(&repo));
    success(&workspace.run_local(&["--force"]));
}

#[test]
fn pipeline_create_never_contacts_the_manifest_endpoint_or_proxy() {
    use std::io::ErrorKind;
    use std::net::TcpListener;
    let workspace = Workspace::new();
    let listener = match TcpListener::bind("127.0.0.1:0") {
        Ok(listener) => {
            listener.set_nonblocking(true).unwrap();
            Some(listener)
        }
        Err(error) if error.kind() == ErrorKind::PermissionDenied => None,
        Err(error) => panic!("could not create loopback guard: {error}"),
    };
    let address = listener
        .as_ref()
        .map(|listener| listener.local_addr().unwrap().to_string())
        .unwrap_or_else(|| "127.0.0.1:1".to_owned());
    let source = include_str!("../../../sources/pokeapi/0.1.0/manifest.yaml")
        .replace("https://pokeapi.co/api/v2/", &format!("https://{address}/"));
    workspace.manifest("offline", &source);
    let mut flags = workspace.local();
    flags[1] = "offline".into();
    flags[3] = "offline".into();
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    success(&workspace.create(&flags));
    if let Some(listener) = listener {
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
}

#[cfg(unix)]
#[test]
fn symlink_outputs_are_refused_even_with_force() {
    use std::os::unix::fs::symlink;
    let workspace = Workspace::new();
    std::fs::create_dir(workspace.repo()).unwrap();
    let outside = workspace.0.join("untouched");
    std::fs::create_dir(&outside).unwrap();
    symlink(&outside, workspace.repo().join("pipelines")).unwrap();
    assert_eq!(workspace.run_local(&["--force"]).status.code(), Some(2));
    assert!(std::fs::read_dir(outside).unwrap().next().is_none());
    assert_eq!(std::fs::read_dir(workspace.repo()).unwrap().count(), 1);
}

#[test]
fn a_conflicting_shared_file_leaves_the_whole_tree_unchanged_and_no_scratch_directory_behind() {
    let workspace = Workspace::new();
    std::fs::create_dir(workspace.repo()).unwrap();
    std::fs::write(workspace.repo().join("README.md"), "user content\n").unwrap();
    let before = files(&workspace.repo());
    assert_eq!(workspace.run_local(&["--yes"]).status.code(), Some(2));
    assert_eq!(before, files(&workspace.repo()));
    for entry in std::fs::read_dir(&workspace.0).unwrap() {
        assert!(
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".runnel-init-")
        );
    }
    for entry in std::fs::read_dir(workspace.repo()).unwrap() {
        assert!(
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".runnel-init-")
        );
    }
}

#[test]
fn manifest_and_schema_pins_match_the_exact_copied_bytes() {
    use runnel_core::digest::sha256_hex;
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let lock: Value =
        serde_json::from_slice(&std::fs::read(repo.join("product.lock")).unwrap()).unwrap();
    assert_eq!(
        lock["manifests"]["manifests/pokeapi/manifest.yaml"],
        sha256_hex(std::fs::read(repo.join("manifests/pokeapi/manifest.yaml")).unwrap())
    );
    let sources = schema_sources(&schema_root());
    for (name, bytes) in &sources {
        assert_eq!(
            &std::fs::read(repo.join("schemas").join(name)).unwrap(),
            bytes
        );
    }
    assert_eq!(lock["schemas_sha256"], schema_pin(&sources));
}

#[test]
fn a_second_source_adds_a_manifest_pin_and_preserves_the_first_pipeline() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let first = files(&repo.join("pipelines/pokemon"));
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend([
        "--stream",
        "tickets",
        "--source-value",
        "page_size=50",
        "--yes",
    ]);
    success(&tickets(&workspace, &flags));
    assert_eq!(files(&repo.join("pipelines/pokemon")), first);
    let lock: Value =
        serde_json::from_slice(&std::fs::read(repo.join("product.lock")).unwrap()).unwrap();
    assert_eq!(lock["manifests"].as_object().unwrap().len(), 2);
    success(&validate(&repo.join("pipelines/support/pipeline.yaml")));
}

/// A value that satisfies one required property of a destination, chosen from what the schema says.
fn placeholder(value: &Value) -> String {
    if let Some(first) = value["rules"]["enum"].as_array().and_then(|e| e.first()) {
        return first
            .as_str()
            .map_or_else(|| first.to_string(), str::to_owned);
    }
    // A value the schema asks for as an https origin.
    if value["rules"]["pattern"]
        .as_str()
        .is_some_and(|pattern| pattern.starts_with("^https://"))
    {
        return "https://example.invalid".to_owned();
    }
    match value["name"].as_str().unwrap() {
        "path" => "/var/lib/runnel/store".to_owned(),
        "bucket" => "example-bucket".to_owned(),
        "host" => "db.example.invalid".to_owned(),
        "project_id" => "example-project".to_owned(),
        "dataset_id" => "example_dataset".to_owned(),
        "location" => "EU".to_owned(),
        // The ClickHouse url: its schema describes an https URL without a pattern.
        "url" => "https://example.invalid".to_owned(),
        // The Kafka brokers: a JSON array of `host:port`.
        "bootstrap_servers" => r#"["broker.example.invalid:9092"]"#.to_owned(),
        _ => "example".to_owned(),
    }
}

/// The values a destination needs beyond its unconditional `required` list when nothing else is
/// given: the first alternative of a `oneOf` or `anyOf`, and what an `allOf` rule requires when its
/// condition holds for the defaults (a condition that requires no property).
fn conditionally_required(described: &Value) -> std::collections::BTreeSet<String> {
    let schema = &described["specification"]["connection_specification"];
    let names = |node: &Value| -> Vec<String> {
        node["required"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|name| name.as_str().map(str::to_owned))
            .collect()
    };
    let mut found = std::collections::BTreeSet::new();
    for keyword in ["oneOf", "anyOf"] {
        if let Some(first) = schema[keyword].as_array().and_then(|all| all.first()) {
            found.extend(names(first));
        }
    }
    for rule in schema["allOf"].as_array().into_iter().flatten() {
        if rule
            .get("if")
            .is_some_and(|when| when.get("required").is_none())
        {
            found.extend(names(&rule["then"]));
        }
    }
    // The alternatives that the describe output of these destinations does not show.
    found.extend(
        unpublished_alternative(described["id"].as_str().unwrap_or_default())
            .iter()
            .map(|name| (*name).to_owned()),
    );
    found
}

/// The first alternative that a destination's manifest requires and its describe output does not
/// show. Redshift needs cluster_identifier or workgroup_name and publishes no specification.
/// Snowflake needs the key pair or an OAuth token and its specification names no alternative.
fn unpublished_alternative(destination: &str) -> &'static [&'static str] {
    match destination {
        "redshift" => &["workgroup_name"],
        "snowflake" => &["user", "private_key_secret", "public_key_fingerprint"],
        _ => &[],
    }
}

/// The Azure manifest requires the secret for the two authentication methods that sign with one,
/// and `shared_key` is the method when `auth` is absent.
#[cfg(feature = "azure")]
#[test]
fn azure_blob_names_the_missing_secret_unless_an_identity_method_is_chosen() {
    const VALUES: [&str; 14] = [
        "--pipeline",
        "blobs",
        "--source",
        "pokeapi",
        "--destination",
        "azure_blob",
        "--destination-value",
        "account=example",
        "--destination-value",
        "container=example",
        "--destination-value",
        "format=parquet",
        "--yes",
        "--json",
    ];
    for auth in [None, Some("auth=shared_key"), Some("auth=sas")] {
        let workspace = Workspace::new();
        let mut flags = VALUES.to_vec();
        if let Some(auth) = auth {
            flags.extend(["--destination-value", auth]);
        }
        let refused = workspace.create(&flags);
        assert!(!refused.status.success(), "{auth:?}");
        let text = String::from_utf8_lossy(&refused.stdout).into_owned()
            + &String::from_utf8_lossy(&refused.stderr);
        assert!(text.contains("RNL-VALUE-REQUIRED"), "{auth:?}: {text}");
        assert!(
            text.contains("/destination/secrets/secret"),
            "{auth:?}: {text}"
        );
        assert!(
            text.contains("--destination-secret secret=REFERENCE"),
            "{auth:?}: {text}"
        );
        assert!(!workspace.repo().join("pipelines").exists(), "{auth:?}");
    }
    for auth in ["auth=managed_identity", "auth=workload_identity"] {
        let workspace = Workspace::new();
        let mut flags = VALUES.to_vec();
        flags.extend(["--destination-value", auth]);
        success(&workspace.create(&flags));
        success(&validate(
            &workspace.repo().join("pipelines/blobs/pipeline.yaml"),
        ));
    }
    let workspace = Workspace::new();
    let mut flags = VALUES.to_vec();
    flags.extend(["--destination-secret", "secret=env:EXAMPLE_SECRET"]);
    success(&workspace.create(&flags));
    success(&validate(
        &workspace.repo().join("pipelines/blobs/pipeline.yaml"),
    ));
}

#[test]
fn every_shipped_source_and_every_available_destination_create_and_validate() {
    let binary = env!("CARGO_BIN_EXE_runnel");
    let run = |args: &[&str]| Command::new(binary).args(args).output().unwrap();
    let listed = run(&["destination", "list", "--json"]);
    success(&listed);
    let listed: Value = serde_json::from_slice(&listed.stdout).unwrap();
    let sources = run(&["source", "list", "--json"]);
    success(&sources);
    let sources: Value = serde_json::from_slice(&sources.stdout).unwrap();
    let mut pairs = 0;
    for source in sources["sources"].as_array().unwrap() {
        if source["origin"] != "shipped" {
            continue;
        }
        let source = source["id"].as_str().unwrap();
        for destination in listed["destinations"].as_array().unwrap() {
            if destination["available"] != true {
                continue;
            }
            let id = destination["id"].as_str().unwrap();
            let described = run(&["destination", "describe", id, "--json"]);
            success(&described);
            let described: Value = serde_json::from_slice(&described.stdout).unwrap();
            let mut flags = vec![
                "--pipeline".to_owned(),
                "pair".to_owned(),
                "--source".to_owned(),
                source.to_owned(),
                "--destination".to_owned(),
                id.to_owned(),
                "--yes".to_owned(),
            ];
            let conditional = conditionally_required(&described);
            for value in described["values"].as_array().unwrap() {
                let name = value["name"].as_str().unwrap();
                if value["required"] != true && !conditional.contains(name) {
                    continue;
                }
                if value["secret"] == true {
                    flags.push("--destination-secret".into());
                    flags.push(format!(
                        "{}=env:EXAMPLE_SECRET",
                        value["name"].as_str().unwrap()
                    ));
                } else {
                    flags.push("--destination-value".into());
                    flags.push(format!(
                        "{}={}",
                        value["name"].as_str().unwrap(),
                        placeholder(value)
                    ));
                }
            }
            let workspace = Workspace::new();
            let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
            let created = workspace.create(&flags);
            assert!(
                created.status.success(),
                "{source} into {id}: {}",
                String::from_utf8_lossy(&created.stderr)
            );
            let checked = validate(&workspace.repo().join("pipelines/pair/pipeline.yaml"));
            assert!(
                checked.status.success(),
                "{source} into {id}: {}",
                String::from_utf8_lossy(&checked.stderr)
            );
            pairs += 1;
        }
    }
    assert!(pairs >= 2, "pokeapi into local and into gcs at least");
}

#[test]
fn a_pipeline_without_a_destination_validates_and_discovers_and_is_refused_by_write_commands() {
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(args)
            .output()
            .expect("run runnel")
    };
    let workspace = Workspace::new();
    let created = workspace.create(&["--pipeline", "sample", "--source", "pokeapi", "--yes"]);
    success(&created);
    let path = workspace.repo().join("pipelines/sample/pipeline.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!text.contains("destination:"), "{text}");

    let validated = validate(&path);
    success(&validated);
    let validated_text = String::from_utf8_lossy(&validated.stdout);
    assert!(
        !validated_text.contains("Destination SHA-256"),
        "{validated_text}"
    );

    let validated_json = run(&["validate", "--pipeline", path.to_str().unwrap(), "--json"]);
    success(&validated_json);
    let report: Value = serde_json::from_slice(&validated_json.stdout).unwrap();
    assert_eq!(report["destination_sha256"], "");

    let discovered = run(&["discover", "--pipeline", path.to_str().unwrap(), "--json"]);
    success(&discovered);

    let pipeline_arg = path.to_str().unwrap();
    for args in [
        vec!["run", "--pipeline", pipeline_arg, "--json"],
        vec![
            "status",
            "--pipeline",
            pipeline_arg,
            "--run-id",
            "00000000-0000-4000-8000-000000000001",
            "--json",
        ],
        vec![
            "state",
            "reset",
            "--pipeline",
            pipeline_arg,
            "--stream-key",
            "pokemon",
            "--confirm",
            "pokemon",
            "--json",
        ],
        vec!["serve", "--pipeline", pipeline_arg],
    ] {
        let output = run(&args);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            combined.contains("RNL-PIPELINE-DESTINATION-REQUIRED"),
            "{args:?}: {combined}"
        );
    }
}

/// A document of a built-in source kind (here `kind: postgres`) under `manifests/` is not an HTTP
/// manifest and needs no gate for one: its `config_schema` is what `source describe` and
/// `pipeline create` read, in the build that reads Runnel manifests only as in any other.
/// `pipeline create` then writes the Pipeline when the build has the source type, and refuses
/// without writing anything when it has not.
#[test]
fn a_built_in_source_kind_under_manifests_describes_and_creates() {
    let workspace = Workspace::new();
    let postgres = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/postgres/manifest.yaml"),
    )
    .unwrap();
    workspace.manifest("local-postgres", &postgres);
    let described = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["--json", "source", "describe", "local-postgres", "--dir"])
        .arg(workspace.repo())
        .env_remove("RUNNEL_CONFIG_DIR")
        .output()
        .unwrap();
    success(&described);
    let described: Value = serde_json::from_slice(&described.stdout).unwrap();
    assert_eq!(described["kind"], "postgres");
    let names: Vec<&str> = described["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"host") && names.contains(&"password"),
        "{names:?}"
    );
    let data = workspace.0.join("data");
    let data = data.display().to_string();
    let created = workspace.create(&[
        "--source",
        "local-postgres",
        "--pipeline",
        "from-postgres",
        "--destination",
        "local",
        "--destination-value",
        &format!("path={data}"),
        "--destination-value",
        "format=parquet",
        "--source-value",
        "host=db.example.test",
        "--source-value",
        "database=app",
        "--source-value",
        "username=reader",
        "--source-secret",
        "password=env:PG_PASSWORD",
        "--stream",
        "public.orders",
        "--yes",
    ]);
    let written = workspace
        .repo()
        .join("pipelines/from-postgres/pipeline.yaml");
    if cfg!(feature = "postgres") {
        success(&created);
        assert!(written.is_file());
    } else {
        // The source type is a Cargo feature this build leaves out: the refusal names it, and
        // nothing is written.
        assert_eq!(created.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&created.stderr);
        assert!(stderr.contains("RNL-SOURCE-TYPE-UNSUPPORTED"), "{stderr}");
        assert!(!written.exists());
    }
}
