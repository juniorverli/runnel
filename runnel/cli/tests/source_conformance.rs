//! The conformance of the shipped sources: for each source in `sources/`, does a recording of its
//! HTTP exchanges exist, and does `runnel dry-run --replay` serve it to the source's own manifest
//! with no network and no request left over?
//!
//! A recording is a folder `sources/<source>/recordings/<name>/` that holds the recording files
//! (`index.json`, `0001.request.json`, `0001.response.json`, ...) and the pipeline document the
//! run used (`pipeline.yaml`). The test builds a scratch bundle from the source's manifest and
//! that document, then replays the recording to it. The page `docs/reference/source-conformance.md`
//! is rendered from the outcome and compared with the file; regenerate it with
//!
//! ```sh
//! cargo test --locked -p runnel --test integration source_conformance::regenerate_reference -- --ignored
//! ```
//!
//! A recording made by `--record` against the live source is observed. One written by hand has a
//! `note` in its index and is listed as unverified.
#![cfg(all(unix, feature = "http", feature = "localfs"))]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

const REFERENCE: &str = "docs/reference/source-conformance.md";
const REGENERATE: &str = "cargo test --locked -p runnel --test integration source_conformance::regenerate_reference -- --ignored";

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// What a source is, as far as a recording is concerned.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Transport {
    /// A `kind: manifest` document: it reads an HTTP API, which a recording can stand in for.
    Http,
    /// Any other source type: it opens a database, a file or a Google API of its own.
    Other,
}

struct Recording {
    name: String,
    exchanges: usize,
    hand_written: bool,
    /// `Ok` when the replay succeeded; otherwise the diagnostic code, or a short reason.
    replay: Result<(), String>,
}

struct Source {
    id: String,
    transport: Transport,
    recordings: Vec<Recording>,
}

fn sorted_directories(path: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(path) else {
        return Vec::new();
    };
    let mut directories: Vec<PathBuf> = entries
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .collect();
    directories.sort();
    directories
}

fn name_of(path: &Path) -> String {
    path.file_name().unwrap().to_string_lossy().into_owned()
}

/// The manifest of a source folder: its `manifest.yaml`, or, for a versioned source, the one of the
/// newest `x.y.z` folder (the one `runnel source pull` takes without a version).
fn manifest_of(source: &Path) -> PathBuf {
    let flat = source.join("manifest.yaml");
    if flat.is_file() {
        return flat;
    }
    let mut versions: Vec<((u64, u64, u64), PathBuf)> = Vec::new();
    for entry in fs::read_dir(source).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let parts: Vec<u64> = name
            .split('.')
            .filter_map(|part| part.parse().ok())
            .collect();
        if entry.path().is_dir() && parts.len() == 3 && name.split('.').count() == 3 {
            versions.push(((parts[0], parts[1], parts[2]), entry.path()));
        }
    }
    versions.sort();
    versions
        .pop()
        .map_or(flat, |(_, folder)| folder.join("manifest.yaml"))
}

fn transport_of(source: &Path) -> Transport {
    let manifest = fs::read_to_string(manifest_of(source)).unwrap_or_default();
    if manifest
        .lines()
        .any(|line| line.trim_end() == "kind: manifest")
    {
        Transport::Http
    } else {
        Transport::Other
    }
}

/// The first diagnostic code in what a command printed.
fn code_in(text: &str) -> Option<String> {
    let start = text.find("RNL-")?;
    let code: String = text[start..]
        .chars()
        .take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '-')
        .collect();
    Some(code)
}

/// Replays `recording` to `manifest` through `pipeline` in a scratch bundle.
fn replay(
    source_id: &str,
    manifest: &Path,
    pipeline: &Path,
    recording: &Path,
) -> Result<(), String> {
    let root = std::env::temp_dir().join(format!("runnel-conformance-{}", uuid::Uuid::new_v4()));
    let outcome = replay_in(&root, source_id, manifest, pipeline, recording);
    let _ = fs::remove_dir_all(&root);
    outcome
}

fn replay_in(
    root: &Path,
    source_id: &str,
    manifest: &Path,
    pipeline: &Path,
    recording: &Path,
) -> Result<(), String> {
    let manifests = root.join("manifests").join(source_id);
    let pipelines = root.join("pipelines");
    fs::create_dir_all(&manifests).map_err(|_| "scratch folder".to_owned())?;
    fs::create_dir_all(&pipelines).map_err(|_| "scratch folder".to_owned())?;
    fs::copy(manifest, manifests.join("manifest.yaml")).map_err(|_| "manifest".to_owned())?;
    fs::copy(pipeline, pipelines.join("pipeline.yaml")).map_err(|_| "pipeline".to_owned())?;
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .current_dir(&pipelines)
        .args(["dry-run", "--pipeline", "pipeline.yaml", "--replay"])
        .arg(recording)
        .output()
        .map_err(|_| "the binary did not start".to_owned())?;
    if output.status.success() {
        return Ok(());
    }
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Err(code_in(&text).unwrap_or_else(|| "no diagnostic code".to_owned()))
}

fn survey() -> Vec<Source> {
    let sources = repository_root().join("sources");
    sorted_directories(&sources)
        .into_iter()
        .map(|source| {
            let id = name_of(&source);
            let transport = transport_of(&source);
            let recordings = sorted_directories(&source.join("recordings"))
                .into_iter()
                .map(|folder| {
                    let index: serde_json::Value =
                        serde_json::from_slice(&fs::read(folder.join("index.json")).unwrap())
                            .unwrap();
                    Recording {
                        name: name_of(&folder),
                        exchanges: index["exchanges"].as_array().map_or(0, Vec::len),
                        hand_written: index.get("note").is_some_and(|note| !note.is_null()),
                        replay: replay(
                            &id,
                            &manifest_of(&source),
                            &folder.join("pipeline.yaml"),
                            &folder,
                        ),
                    }
                })
                .collect();
            Source {
                id,
                transport,
                recordings,
            }
        })
        .collect()
}

fn render(sources: &[Source]) -> String {
    let replaying = sources
        .iter()
        .filter(|source| source.recordings.iter().any(|r| r.replay.is_ok()))
        .count();
    let mut page = String::new();
    page.push_str("# Source conformance\n\n");
    page.push_str(&format!(
        "This page is generated by a test. Do not edit it by hand. Regenerate it with `{REGENERATE}`.\n\n"
    ));
    page.push_str(
        "A recording holds the HTTP exchanges of a run of a source: each request and its answer, as files, with every credential removed. `runnel dry-run --replay <recording>` serves the recording to the run with no network access, and fails when the run sends a request the recording does not hold or leaves one of its exchanges unasked for. The table lists, for each source shipped in `sources/`, the recordings kept under `sources/<source>/recordings/` and whether the test replayed each one to the source's own manifest.\n\n",
    );
    page.push_str(
        "A recording marked hand-written was written from the public documentation of the API. No request was observed, so it shows that the manifest and the paginator agree with that documentation, not that the live API answers so. It stays unverified until `runnel dry-run --record <folder>` has recorded the live source.\n\n",
    );
    page.push_str(&format!(
        "{replaying} of {} sources have a recording that replays.\n\n",
        sources.len()
    ));
    page.push_str("| Source | Transport | Recording | Exchanges | Origin | Replay |\n");
    page.push_str("| --- | --- | --- | --- | --- | --- |\n");
    for source in sources {
        if source.transport == Transport::Other {
            page.push_str(&format!(
                "| `{}` | not HTTP | none | - | - | not applicable |\n",
                source.id
            ));
        } else if source.recordings.is_empty() {
            page.push_str(&format!(
                "| `{}` | HTTP | none | - | - | no recording |\n",
                source.id
            ));
        }
        for recording in &source.recordings {
            let origin = if recording.hand_written {
                "hand-written, unverified"
            } else {
                "recorded"
            };
            let replay = match &recording.replay {
                Ok(()) => "replays".to_owned(),
                Err(reason) => format!("fails ({reason})"),
            };
            page.push_str(&format!(
                "| `{}` | HTTP | `{}` | {} | {origin} | {replay} |\n",
                source.id, recording.name, recording.exchanges
            ));
        }
    }
    page
}

#[test]
fn every_recording_replays_to_its_manifest() {
    let failing: Vec<String> = survey()
        .iter()
        .flat_map(|source| {
            source.recordings.iter().filter_map(|recording| {
                recording
                    .replay
                    .as_ref()
                    .err()
                    .map(|reason| format!("{}/{}: {reason}", source.id, recording.name))
            })
        })
        .collect();
    assert!(
        failing.is_empty(),
        "these recordings do not replay: {failing:?}"
    );
}

#[test]
fn a_recording_replayed_to_another_source_fails_on_the_request_it_does_not_hold() {
    let root = repository_root().join("sources");
    let outcome = replay(
        "pokeapi",
        &manifest_of(&root.join("pokeapi")),
        &root.join("pokeapi/recordings/first-page/pipeline.yaml"),
        &root.join("api/recordings/first-page"),
    );
    assert_eq!(outcome, Err("RNL-RECORDING-UNMATCHED".to_owned()));
}

#[test]
fn no_source_has_a_recording_without_an_http_manifest() {
    for source in survey() {
        assert!(
            source.recordings.is_empty() || source.transport == Transport::Http,
            "sources/{}/recordings exists, but the source does not read an HTTP API",
            source.id
        );
    }
}

/// A recording is made to be committed, so no credential may be in one: not a header that carries
/// one, and not a bearer token or a cookie in a body.
#[test]
fn no_recording_file_holds_a_credential() {
    let sources = repository_root().join("sources");
    let forbidden = [
        "authorization",
        "bearer ",
        "cookie",
        "x-api-key",
        "api_key",
        "apikey",
        "access_token",
        "client_secret",
        "password",
    ];
    for source in sorted_directories(&sources) {
        for folder in sorted_directories(&source.join("recordings")) {
            for entry in fs::read_dir(&folder).unwrap() {
                let path = entry.unwrap().path();
                let text = fs::read_to_string(&path).unwrap().to_lowercase();
                for word in forbidden {
                    assert!(
                        !text.contains(word),
                        "{} holds {word:?}; a recording must not carry a credential",
                        path.display()
                    );
                }
            }
        }
    }
}

#[test]
fn reference_is_current() {
    let rendered = render(&survey());
    let committed = fs::read_to_string(repository_root().join(REFERENCE)).unwrap_or_default();
    assert!(
        committed == rendered,
        "{REFERENCE} is not the current page; regenerate it with `{REGENERATE}`"
    );
}

#[test]
#[ignore = "writes docs/reference/source-conformance.md from the recordings; run after one changes"]
fn regenerate_reference() {
    fs::write(repository_root().join(REFERENCE), render(&survey())).unwrap();
}
