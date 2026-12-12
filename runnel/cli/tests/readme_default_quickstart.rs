//! Runs the commands of the README's quickstart as they are written, on the default build.
//!
//! The quickstart has two `sh` blocks under `## Quickstart`: the build, and `### Run it`. This test
//! checks the build line against the default features of the `runnel` package, then runs the
//! offline steps of the second block (steps 1 and 2) in a scratch directory with `sh -e`. The
//! binary this test was built with is on `PATH` as `runnel`. The later steps send requests to
//! `pokeapi.co`, so the test runs none of them, and the ignored test runs every step:
//!
//! ```sh
//! RUNNEL_LIVE_POKEAPI=1 cargo test --locked -p runnel --test readme_default_quickstart -- --ignored
//! ```
#![cfg(all(unix, feature = "http", feature = "localfs"))]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn readme() -> String {
    fs::read_to_string(repository_root().join("README.md")).unwrap()
}

/// The text of the first fenced block opened with ` ```<language> ` after `heading`.
fn block_after<'a>(readme: &'a str, heading: &str, language: &str) -> &'a str {
    let section = &readme[readme
        .find(heading)
        .unwrap_or_else(|| panic!("README.md has no {heading:?}"))..];
    let fence = format!("```{language}\n");
    let start = section
        .find(&fence)
        .unwrap_or_else(|| panic!("no {language} block after {heading:?}"))
        + fence.len();
    let end = section[start..].find("\n```").expect("the block is closed");
    &section[start..start + end + 1]
}

/// The comment that opens the first step that sends a request.
const FIRST_NETWORK_STEP: &str = "\n# 3. ";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "runnel-readme-default-quickstart-{}",
            uuid::Uuid::new_v4()
        ));
        fs::create_dir_all(root.join("bin")).unwrap();
        symlink(env!("CARGO_BIN_EXE_runnel"), root.join("bin/runnel")).unwrap();
        Self(root)
    }

    fn run(&self, script: &str) -> Output {
        let path = self.0.join("quickstart.sh");
        fs::write(&path, script).unwrap();
        let search = format!(
            "{}:{}",
            self.0.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        Command::new("sh")
            .arg("-e")
            .arg(&path)
            .current_dir(&self.0)
            .env("PATH", search)
            .output()
            .unwrap()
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

fn run_block() -> String {
    block_after(&readme(), "\n### Run it\n", "sh").to_owned()
}

#[test]
fn the_build_line_names_the_default_build() {
    let readme = readme();
    let build = block_after(&readme, "\n## Quickstart\n", "sh");
    assert!(
        build
            .lines()
            .any(|line| line == "cargo build --release --locked -p runnel"),
        "{build}"
    );
    // The line adds no feature flag, so the build is the one `default` names.
    let manifest =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")).unwrap();
    let default = manifest
        .lines()
        .find(|line| line.starts_with("default = ["))
        .expect("the runnel package has a default feature list");
    for feature in ["http", "localfs"] {
        assert!(default.contains(&format!("\"{feature}\"")), "{default}");
    }
}

#[test]
fn the_run_block_has_the_commands_the_tests_run() {
    let script = run_block();
    let commands: Vec<&str> = script
        .lines()
        .filter(|line| line.starts_with("runnel "))
        .map(|line| line.split_whitespace().nth(1).unwrap())
        .collect();
    assert_eq!(commands, ["connection", "validate", "dry-run", "run"]);
    let network = script
        .find(FIRST_NETWORK_STEP)
        .expect("step 3 opens the commands that send requests");
    assert!(script.find("runnel validate").unwrap() < network);
    assert!(network < script.find("runnel dry-run").unwrap());
}

#[test]
fn the_run_block_works_as_written_up_to_the_first_request() {
    let scratch = Scratch::new();
    let script = run_block();
    let offline = &script[..script.find(FIRST_NETWORK_STEP).unwrap()];
    let stdout = succeeded(&scratch.run(offline));
    assert!(
        stdout.contains("Connection is valid (1 selected stream(s))."),
        "{stdout}"
    );
    let bundle = scratch.0.join("target/quickstart");
    for document in [
        "manifests/pokeapi/manifest.yaml",
        "connections/pokeapi-local/connection.yaml",
    ] {
        assert!(bundle.join(document).is_file(), "{document}");
    }
    assert!(
        !bundle.join("connections/pokeapi-local/data").exists(),
        "validate writes nothing"
    );
}

#[test]
#[ignore = "sends requests to pokeapi.co; set RUNNEL_LIVE_POKEAPI=1 and pass --ignored"]
fn the_whole_run_block_works_as_written_against_pokeapi() {
    if std::env::var("RUNNEL_LIVE_POKEAPI").as_deref() != Ok("1") {
        eprintln!("RUNNEL_LIVE_POKEAPI is not 1: no request sent");
        return;
    }
    let scratch = Scratch::new();
    let stdout = succeeded(&scratch.run(&run_block()));
    let exercised = stdout
        .lines()
        .find(|line| line.starts_with("Source exercised:"))
        .unwrap_or_else(|| panic!("no `Source exercised:` line:\n{stdout}"));
    assert!(exercised.contains("No data persisted."), "{exercised}");
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("Run ") && line.ends_with(": succeeded")),
        "{stdout}"
    );
}
