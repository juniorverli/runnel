//! Test-only: the product no longer accepts `--project`, so a test that keeps a project fixture
//! resolves it to the direct paths before it invokes the binary.

// Integration test binaries each use a subset of these helpers.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
#[path = "document_args.rs"]
mod document_args;

/// The three paths a project manifest names, read without the adapter registry (the test process
/// has not registered the build's adapters): the source manifest, the pipeline settings and the
/// destination settings, all relative to the project's directory.
fn paths(project: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let text = std::fs::read_to_string(project)
        .unwrap_or_else(|error| panic!("read {}: {error}", project.display()));
    let value: serde_json::Value = serde_saphyr::from_str(&text)
        .unwrap_or_else(|error| panic!("parse {}: {error}", project.display()));
    let directory = project.parent().unwrap_or_else(|| Path::new("."));
    let manifest = value["source"]["manifest"]
        .as_str()
        .unwrap_or("manifest.yaml");
    let pipeline = value["pipeline"]
        .as_str()
        .unwrap_or_else(|| panic!("{}: pipeline is not a path", project.display()));
    let destination = value["destination"]["config"]
        .as_str()
        .unwrap_or_else(|| panic!("{}: destination.config is not a path", project.display()));
    (
        directory.join(manifest),
        directory.join(pipeline),
        directory.join(destination),
    )
}

/// The three direct paths a project names: `--source <manifest> --pipeline <file>
/// --destination <file>`.
pub(crate) fn triple(project: &Path) -> Vec<String> {
    let (source, pipeline, destination) = paths(project);
    document_args::expand(&[
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--pipeline".to_owned(),
        pipeline.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        destination.to_string_lossy().into_owned(),
    ])
}

/// Replace `--project <path>` (or `--project=<path>`) with the direct paths the project names.
pub(crate) fn expand(args: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(args.len() + 6);
    let mut project = None;
    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        if argument == "--project" {
            let Some(value) = args.get(index + 1) else {
                panic!("--project without a path");
            };
            project = Some(value.clone());
            index += 2;
            continue;
        }
        if let Some(value) = argument.strip_prefix("--project=") {
            project = Some(value.to_owned());
            index += 1;
            continue;
        }
        out.push(argument.clone());
        index += 1;
    }
    let Some(project) = project else {
        return out;
    };
    out.extend(triple(Path::new(&project)));
    out
}

/// [`expand`] for a `&[&str]` argument list.
pub(crate) fn expand_str(args: &[&str]) -> Vec<String> {
    expand(
        &args
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>(),
    )
}

/// A `std::process::Command` for the CLI with `--project` resolved, for a test that builds the
/// argument list itself.
pub(crate) fn command(args: &[&str]) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.args(document_args::expand(&expand_str(args)));
    command
}
