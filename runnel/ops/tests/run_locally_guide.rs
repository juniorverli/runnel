#![cfg(all(unix, feature = "local"))]
//! The `runnel-ops export` commands of `docs/operations/run-locally.md` against the Connection the
//! guide shows, offline.
//!
//! The guide writes its Connection with `runnel connection create`; this test writes the YAML the
//! guide shows and the PokeAPI manifest, then runs each `runnel-ops export` line of the guide's
//! export section in that bundle. No run has committed anything, so every line must exit 1 with
//! `connection_not_found`, which the guide states: the document loads, the flags exist, and
//! nothing is written. The commit itself is covered by `export_local.rs`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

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
    let skip = heading.len() - 1;
    let end = rest[skip..]
        .find("\n## ")
        .map_or(rest.len(), |at| at + skip);
    &rest[..end]
}

/// The first fenced block of `language` in `section`, ending with a newline.
fn first_block<'a>(section: &'a str, language: &str) -> &'a str {
    let fence = format!("\n```{language}\n");
    let start = section
        .find(&fence)
        .unwrap_or_else(|| panic!("no {language} block"))
        + fence.len();
    let end = section[start..].find("\n```").expect("the block is closed");
    &section[start..=start + end]
}

#[test]
fn the_export_commands_of_the_guide_run_against_the_connection_it_shows() {
    let guide = guide();
    let connection = first_block(section(&guide, "\n## The destination block\n"), "yaml");
    let export = first_block(section(&guide, "\n## Export committed data\n"), "sh");
    let lines: Vec<&str> = export
        .lines()
        .filter(|line| line.starts_with("runnel-ops export "))
        .collect();
    assert_eq!(lines.len(), 2, "{export}");

    let bundle = std::env::temp_dir().canonicalize().unwrap().join(format!(
        "runnel-ops-run-locally-guide-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&bundle);
    fs::create_dir_all(bundle.join("manifests/pokeapi")).unwrap();
    fs::create_dir_all(bundle.join("connections/pokeapi-raw")).unwrap();
    fs::copy(
        repository_root().join("sources/pokeapi/manifest.yaml"),
        bundle.join("manifests/pokeapi/manifest.yaml"),
    )
    .unwrap();
    fs::write(
        bundle.join("connections/pokeapi-raw/connection.yaml"),
        connection,
    )
    .unwrap();

    for line in lines {
        let arguments: Vec<&str> = line.split_whitespace().skip(1).collect();
        let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
            .args(&arguments)
            .current_dir(&bundle)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{line}\n{stderr}");
        assert!(output.stdout.is_empty(), "{line}");
        assert!(stderr.contains("connection_not_found"), "{line}\n{stderr}");
    }
    assert!(!bundle.join("exported").exists());
    assert!(!bundle.join("connections/pokeapi-raw/data").exists());
    let _ = fs::remove_dir_all(&bundle);
}
