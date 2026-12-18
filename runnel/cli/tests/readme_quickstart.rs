//! Runs the commands of the DuckDB quickstart of `docs/operations/run-locally.md` as they are written.
//! The README's own quickstart, which needs no DuckDB library, is tested in `readme_default_quickstart.rs`.
//!
//! The quickstart is the first `sh` block under `## Quickstart into a DuckDB file`. The test copies it to a script
//! and runs it with `sh -e` in a scratch directory laid out like the repository root:
//! `sources/pokeapi/0.1.0/manifest.yaml` is the repository's file and `./target/release/runnel` is the
//! binary this test was built with. `cargo` and `brew` are stubs on `PATH`, so the build line is
//! not executed; the test checks its arguments against the features of the `runnel` package
//! instead.
//!
//! Two tests run the script. The default one stops before step 4, the first command that sends a
//! request, so `cargo test` stays offline. The ignored one runs every line and contacts
//! `pokeapi.co`:
//!
//! ```sh
//! RUNNEL_LIVE_POKEAPI=1 cargo test --locked -p runnel --features duckdb \
//!     --test readme_quickstart -- --ignored
//! ```
#![cfg(all(unix, feature = "http", feature = "duckdb"))]

use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn readme() -> String {
    fs::read_to_string(repository_root().join("docs/operations/run-locally.md")).unwrap()
}

/// The text of the first fenced block opened with ` ```<language> ` after `heading`.
fn block_after<'a>(readme: &'a str, heading: &str, language: &str) -> &'a str {
    let section = &readme[readme
        .find(heading)
        .unwrap_or_else(|| panic!("the guide has no {heading:?}"))..];
    let fence = format!("```{language}\n");
    let start = section
        .find(&fence)
        .unwrap_or_else(|| panic!("no {language} block after {heading:?}"))
        + fence.len();
    let end = section[start..].find("\n```").expect("the block is closed");
    &section[start..start + end + 1]
}

fn quickstart() -> String {
    block_after(&readme(), "\n## Quickstart into a DuckDB file\n", "sh").to_owned()
}

/// The comment that opens the first step that sends a request.
const FIRST_NETWORK_STEP: &str = "\n# 4. ";

struct Scratch(PathBuf);

impl Scratch {
    /// A directory laid out like the repository root, as far as the quickstart reads it.
    fn new() -> Self {
        let root =
            std::env::temp_dir().join(format!("runnel-readme-quickstart-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("sources/pokeapi/0.1.0")).unwrap();
        fs::copy(
            repository_root().join("sources/pokeapi/0.1.0/manifest.yaml"),
            root.join("sources/pokeapi/0.1.0/manifest.yaml"),
        )
        .unwrap();
        fs::create_dir_all(root.join("target/release")).unwrap();
        symlink(
            env!("CARGO_BIN_EXE_runnel"),
            root.join("target/release/runnel"),
        )
        .unwrap();
        let scratch = Self(root);
        // The build line is recorded, not executed: this test already holds the binary.
        scratch.stub(
            "cargo",
            "printf '%s\\n' \"$*\" >> \"$QUICKSTART_CARGO_LOG\"\n",
        );
        scratch.stub("brew", "printf '%s\\n' \"$QUICKSTART_BREW_PREFIX\"\n");
        scratch
    }

    fn stub(&self, name: &str, body: &str) {
        let directory = self.0.join("stubs");
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join(name);
        fs::write(&path, format!("#!/bin/sh\n{body}")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn run(&self, script: &str) -> Output {
        let path = self.0.join("quickstart.sh");
        fs::write(&path, script).unwrap();
        let search = format!(
            "{}:{}",
            self.0.join("stubs").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        Command::new("sh")
            .arg("-e")
            .arg(&path)
            .current_dir(&self.0)
            .env("PATH", search)
            .env("QUICKSTART_CARGO_LOG", self.0.join("cargo.log"))
            .env("QUICKSTART_BREW_PREFIX", self.0.join("brew"))
            .output()
            .unwrap()
    }

    fn cargo_lines(&self) -> Vec<String> {
        fs::read_to_string(self.0.join("cargo.log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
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
        "the quickstart failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// The members of the `local` feature of the `runnel` package.
fn local_feature() -> Vec<String> {
    let manifest =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")).unwrap();
    let line = manifest
        .lines()
        .find(|line| line.starts_with("local = ["))
        .expect("the runnel package has a `local` feature");
    line.split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

#[test]
fn the_quickstart_has_the_commands_the_tests_run() {
    let script = quickstart();
    let commands: Vec<&str> = script
        .lines()
        .filter(|line| line.starts_with("./target/release/runnel "))
        .collect();
    assert_eq!(
        commands,
        [
            "./target/release/runnel validate --pipeline target/quickstart/pipelines/pokeapi-duckdb/pipeline.yaml",
            "./target/release/runnel dry-run --pipeline target/quickstart/pipelines/pokeapi-duckdb/pipeline.yaml",
            "./target/release/runnel run --pipeline target/quickstart/pipelines/pokeapi-duckdb/pipeline.yaml",
        ]
    );
    let network = script
        .find(FIRST_NETWORK_STEP)
        .expect("step 4 opens the commands that send requests");
    let validate = script.find(commands[0]).unwrap();
    let dry_run = script.find(commands[1]).unwrap();
    assert!(validate < network && network < dry_run);
}

#[test]
fn the_quickstart_build_line_names_a_build_that_can_run_it() {
    let scratch = Scratch::new();
    let script = quickstart();
    let offline = &script[..script.find(FIRST_NETWORK_STEP).unwrap()];
    succeeded(&scratch.run(offline));
    assert_eq!(
        scratch.cargo_lines(),
        ["build --release --locked -p runnel --no-default-features --features local"]
    );
    // What the quickstart needs of the build: an HTTP API source and a DuckDB destination.
    let local = local_feature();
    for feature in ["http", "duckdb"] {
        assert!(local.contains(&feature.to_owned()), "{local:?}");
    }
}

#[test]
fn the_quickstart_runs_as_written_up_to_the_first_request() {
    let scratch = Scratch::new();
    let script = quickstart();
    let offline = &script[..script.find(FIRST_NETWORK_STEP).unwrap()];
    let stdout = succeeded(&scratch.run(offline));
    // The lines the guide says step 3 prints.
    assert!(
        stdout.contains("Pipeline is valid (1 selected stream(s))."),
        "{stdout}"
    );
    assert!(stdout.contains("Source type: api"), "{stdout}");
    for document in [
        "manifests/pokeapi/manifest.yaml",
        "pipelines/pokeapi-duckdb/pipeline.yaml",
    ] {
        assert!(scratch.0.join("target/quickstart").join(document).is_file());
    }
    assert!(
        !scratch.0.join("target/pokeapi.duckdb").exists(),
        "validate writes nothing"
    );
}

#[test]
fn the_manifest_the_readme_shows_is_the_one_the_quickstart_runs() {
    let shown = block_after(
        &readme(),
        "\n### The manifest this quickstart runs\n",
        "yaml",
    )
    .to_owned();
    let manifest =
        fs::read_to_string(repository_root().join("sources/pokeapi/0.1.0/manifest.yaml")).unwrap();
    let without_comment: String = manifest
        .lines()
        .skip_while(|line| line.starts_with('#'))
        .map(|line| format!("{line}\n"))
        .collect();
    assert_eq!(shown, without_comment);
}

#[test]
#[ignore = "sends requests to pokeapi.co; set RUNNEL_LIVE_POKEAPI=1 and pass --ignored"]
fn the_whole_quickstart_runs_as_written_against_pokeapi() {
    if std::env::var("RUNNEL_LIVE_POKEAPI").as_deref() != Ok("1") {
        eprintln!("RUNNEL_LIVE_POKEAPI is not 1: no request sent");
        return;
    }
    let scratch = Scratch::new();
    let stdout = succeeded(&scratch.run(&quickstart()));
    // The lines the guide says steps 4 and 5 print.
    let exercised = stdout
        .lines()
        .find(|line| line.starts_with("Source exercised:"))
        .unwrap_or_else(|| panic!("no `Source exercised:` line:\n{stdout}"));
    for part in ["1 request", "1 page", "200 record"] {
        assert!(exercised.contains(part), "{exercised}");
    }
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("Run ") && line.ends_with(": succeeded")),
        "{stdout}"
    );
    assert!(scratch.0.join("target/pokeapi.duckdb").is_file());
}
