//! Runs the commands and checks the documents of `docs/operations/run-locally.md` (the local
//! directory sections) as they are written, on the default build, offline.
//!
//! The guide teaches one bundle, `target/local-guide`, with one Connection, `pokeapi-raw`, that has
//! a `local` destination block, and then a Runnel Transform stage added to it. The test runs the `sh` blocks
//! that need no network in a scratch directory with `sh -e`, and checks that each YAML and SQL block
//! the guide shows is the file the command wrote. The blocks that send requests (`runnel run`) or
//! need another executable (`runnel-transform run`, `runnel-ops export`, which `runnel/ops/tests/run_locally_guide.rs`
//! runs) are not run here, and the ignored test runs the one that contacts `pokeapi.co`:
//!
//! ```sh
//! RUNNEL_LIVE_POKEAPI=1 cargo test --locked -p runnel --test run_locally_guide -- --ignored
//! ```
#![cfg(all(unix, feature = "http", feature = "localfs"))]

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const BUNDLE: &str = "target/local-guide";
const CONNECTION: &str = "connections/pokeapi-raw/connection.yaml";

const DESTINATION: &str = "\n## The destination block\n";
const RAW: &str = "\n## Raw: Runnel writes a directory\n";
const EXPORT: &str = "\n## Export committed data\n";
const DERIVED: &str =
    "\n## Derived: Runnel Transform reads that directory and writes more tables\n";

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn guide() -> String {
    fs::read_to_string(repository_root().join("docs/operations/run-locally.md")).unwrap()
}

/// The text of the section that `heading` opens, up to the next second-level heading.
fn section<'a>(guide: &'a str, heading: &str) -> &'a str {
    let start = guide
        .find(heading)
        .unwrap_or_else(|| panic!("the guide has no {heading:?}"))
        + 1;
    let rest = &guide[start..];
    let end = rest[heading.len() - 1..]
        .find("\n## ")
        .map_or(rest.len(), |at| at + heading.len() - 1);
    &rest[..end]
}

/// The fenced blocks of `language` in `section`, each ending with a newline.
fn blocks<'a>(section: &'a str, language: &str) -> Vec<&'a str> {
    let fence = format!("\n```{language}\n");
    let mut found = Vec::new();
    let mut rest = section;
    while let Some(at) = rest.find(&fence) {
        let body = &rest[at + fence.len()..];
        let end = body.find("\n```").expect("the block is closed");
        found.push(&body[..=end]);
        rest = &body[end..];
    }
    found
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root =
            std::env::temp_dir().join(format!("runnel-run-locally-guide-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("bin")).unwrap();
        symlink(env!("CARGO_BIN_EXE_runnel"), root.join("bin/runnel")).unwrap();
        Self(root)
    }

    fn bundle(&self) -> PathBuf {
        self.0.join(BUNDLE)
    }

    /// Runs `script` with `sh -e` in `directory`, with `runnel` on the `PATH` and no companion tool.
    fn run_in(&self, directory: &Path, script: &str) -> Output {
        let path = self.0.join("guide.sh");
        fs::write(&path, script).unwrap();
        let search = format!(
            "{}:{}",
            self.0.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        Command::new("sh")
            .arg("-e")
            .arg(&path)
            .current_dir(directory)
            .env("PATH", search)
            // No `runnel-transform` is installed for this test: the check of a new stage is skipped.
            .env("RUNNEL_TRANSFORM_BIN", "/nonexistent/runnel-transform")
            .output()
            .unwrap()
    }

    fn document(&self, name: &str) -> String {
        fs::read_to_string(self.bundle().join(name))
            .unwrap_or_else(|error| panic!("{name} was not written: {error}"))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn succeeded(output: &Output) -> String {
    assert!(
        output.status.success(),
        "the guide failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// The commands of a block: the lines that start with `program`.
fn commands<'a>(block: &'a str, program: &str) -> Vec<&'a str> {
    block
        .lines()
        .filter(|line| line.starts_with(&format!("{program} ")))
        .collect()
}

#[test]
fn the_guide_teaches_only_the_documents_the_loader_accepts() {
    let guide = guide();
    for retired in [
        "kind: destination",
        "kind: source",
        "kind: runnel-view",
        "raw-destination.yaml",
        "raw-source.yaml",
        "derived-source.yaml",
        "derived-destination.yaml",
        "derived-origin.yaml",
    ] {
        assert!(
            !guide.contains(retired),
            "the guide shows the retired form: {retired}"
        );
    }
}

#[test]
fn every_command_of_the_local_sections_names_the_one_connection() {
    let guide = guide();
    let mut seen = 0;
    for heading in [DESTINATION, RAW, EXPORT, DERIVED] {
        for block in blocks(section(&guide, heading), "sh") {
            for program in ["runnel", "runnel-ops", "runnel-transform"] {
                for command in commands(block, program) {
                    if command.starts_with("runnel connection create") {
                        continue;
                    }
                    seen += 1;
                    assert!(
                        command.contains(&format!("--connection {CONNECTION}")),
                        "{command}"
                    );
                }
            }
        }
    }
    assert!(seen >= 6, "{seen} commands found");
}

#[test]
fn the_destination_block_commands_work_as_written_and_write_the_document_shown() {
    let guide = guide();
    let section = section(&guide, DESTINATION);
    let script = blocks(section, "sh")[0];
    assert_eq!(
        commands(script, "runnel")
            .iter()
            .map(|line| line.split_whitespace().nth(1).unwrap())
            .collect::<Vec<_>>(),
        ["connection", "validate"]
    );
    let scratch = Scratch::new();
    let stdout = succeeded(&scratch.run_in(&scratch.0, script));
    assert!(
        stdout.contains("Connection is valid (1 selected stream(s))."),
        "{stdout}"
    );
    assert_eq!(scratch.document(CONNECTION), blocks(section, "yaml")[0]);
    assert!(
        scratch
            .bundle()
            .join("manifests/pokeapi/manifest.yaml")
            .is_file()
    );
    assert!(
        !scratch
            .bundle()
            .join("connections/pokeapi-raw/data")
            .exists(),
        "validate writes nothing"
    );
}

#[test]
fn the_path_codes_of_the_table_are_the_codes_validate_gives() {
    let guide = guide();
    let section = section(&guide, DESTINATION);
    let table_codes: BTreeSet<String> = section
        .lines()
        .filter(|line| line.starts_with("| `RNL-"))
        .map(|line| line.split('`').nth(1).unwrap().to_owned())
        .collect();
    assert_eq!(table_codes.len(), 2, "{table_codes:?}");

    let scratch = Scratch::new();
    succeed_with_the_first_block(&scratch, section);
    let original = scratch.document(CONNECTION);
    let mut given = BTreeSet::new();
    for changed in [
        original.replace(",\"path\":\"data/raw\"", ""),
        original.replace("\"path\":\"data/raw\"", "\"path\":\"../raw\""),
    ] {
        assert_ne!(changed, original);
        let path = scratch.bundle().join(CONNECTION);
        fs::write(&path, changed).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["--json", "validate", "--connection"])
            .arg(&path)
            .current_dir(scratch.bundle())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let text = format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        given.extend(codes_in(&text));
    }
    assert_eq!(given, table_codes);
}

fn succeed_with_the_first_block(scratch: &Scratch, section: &str) {
    succeeded(&scratch.run_in(&scratch.0, blocks(section, "sh")[0]));
}

/// Every `RNL-` code in the JSON lines of `text`.
fn codes_in(text: &str) -> BTreeSet<String> {
    fn walk(value: &serde_json::Value, found: &mut BTreeSet<String>) {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(code) = map.get("code").and_then(|code| code.as_str())
                    && code.starts_with("RNL-")
                {
                    found.insert(code.to_owned());
                }
                map.values().for_each(|value| walk(value, found));
            }
            serde_json::Value::Array(items) => items.iter().for_each(|value| walk(value, found)),
            _ => {}
        }
    }
    let mut found = BTreeSet::new();
    for line in text.lines() {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(line) {
            walk(&value, &mut found);
        }
    }
    if found.is_empty()
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(text)
    {
        walk(&value, &mut found);
    }
    found
}

#[test]
fn the_stage_commands_work_as_written_and_write_the_documents_shown() {
    let guide = guide();
    let scratch = Scratch::new();
    succeed_with_the_first_block(&scratch, section(&guide, DESTINATION));

    let derived = section(&guide, DERIVED);
    let add = blocks(derived, "sh")[0];
    assert_eq!(
        commands(add, "runnel"),
        [format!("runnel connection add --connection {CONNECTION} --with transform").as_str()]
    );
    succeeded(&scratch.run_in(&scratch.bundle(), add));

    let stage = blocks(derived, "yaml")[0];
    let connection = scratch.document(CONNECTION);
    assert!(
        connection.contains(stage),
        "the stage the guide shows is not in the file:\n{connection}"
    );
    assert_eq!(
        scratch.document("connections/pokeapi-raw/sql/pokemon.sql"),
        blocks(derived, "sql")[0]
    );

    // The whole Connection, stage included, validates offline.
    let stdout = succeeded(&scratch.run_in(
        &scratch.bundle(),
        &format!("runnel validate --connection {CONNECTION}\n"),
    ));
    assert!(
        stdout.contains("Connection is valid (1 selected stream(s))."),
        "{stdout}"
    );

    // The companion command is the last block of the section, and it names the stage's Connection.
    let companion = blocks(derived, "sh")[1];
    assert_eq!(
        commands(companion, "runnel-transform").len(),
        1,
        "{companion}"
    );
}

#[test]
fn the_raw_run_is_the_one_command_that_sends_requests() {
    let guide = guide();
    let raw = blocks(section(&guide, RAW), "sh");
    assert_eq!(raw.len(), 1);
    assert_eq!(
        commands(raw[0], "runnel"),
        [
            format!("runnel run --connection {CONNECTION} --idempotency-key pokeapi-raw-1")
                .as_str()
        ]
    );
}

#[test]
#[ignore = "sends requests to pokeapi.co; set RUNNEL_LIVE_POKEAPI=1 and pass --ignored"]
fn the_raw_run_commits_to_the_directory_the_guide_names() {
    if std::env::var("RUNNEL_LIVE_POKEAPI").as_deref() != Ok("1") {
        eprintln!("RUNNEL_LIVE_POKEAPI is not 1: no request sent");
        return;
    }
    let guide = guide();
    let scratch = Scratch::new();
    succeed_with_the_first_block(&scratch, section(&guide, DESTINATION));
    let run = blocks(section(&guide, RAW), "sh")[0];
    let stdout = succeeded(&scratch.run_in(&scratch.bundle(), run));
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("Run ") && line.ends_with(": succeeded")),
        "{stdout}"
    );
    assert!(
        scratch
            .bundle()
            .join("connections/pokeapi-raw/data/raw")
            .is_dir()
    );
}
