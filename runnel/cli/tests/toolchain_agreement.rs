//! Keeps the Rust version agreed in four places: `rust-version` in the
//! root `Cargo.toml` (the minimum supported version), `channel` in `rust-toolchain.toml` (the
//! pinned toolchain), the `deploy/Dockerfile` builder image and its `RUSTUP_TOOLCHAIN`, and the default
//! image of `dev/scripts/memory-cgroup-gate.sh`. The minimum may be older than the pinned toolchain,
//! never newer. Every workspace member inherits `rust-version`. No workflow builds with the minimum
//! while it equals the pinned toolchain: the gate already builds with that version. Lowering
//! `rust-version` brings back a job that builds with it.

use std::fs;
use std::path::{Path, PathBuf};

const DOCUMENTS: &[&str] = &["README.md", "CONTRIBUTING.md"];
/// The sentence that README.md and CONTRIBUTING.md use to state the pinned toolchain.
const PIN: &str = "`rust-toolchain.toml` pins ";
/// The only `rust-version` line a workspace member may carry.
const INHERITED: &str = "rust-version.workspace = true";

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(relative: &str) -> String {
    let path = repository_root().join(relative);
    fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()))
}

/// Member paths from `[workspace] members = [...]`, which may span several lines.
fn workspace_member_paths(manifest: &str) -> Vec<String> {
    let start = manifest
        .find("members")
        .expect("workspace members declaration");
    let open = start + manifest[start..].find('[').expect("members list");
    let close = open + manifest[open..].find(']').expect("closed members list");
    manifest[open + 1..close]
        .split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_owned)
        .collect()
}

/// `key = "value"` when `line` sets `key`: the value without quotes or a trailing comment.
fn key_value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let (name, value) = line.split_once('=')?;
    if name.trim() != key {
        return None;
    }
    Some(value.split('#').next()?.trim().trim_matches('"'))
}

/// `rust-version` in the `[workspace.package]` table of the root manifest.
fn workspace_rust_version(manifest: &str) -> Option<&str> {
    let mut in_package_table = false;
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            in_package_table = line == "[workspace.package]";
            continue;
        }
        if in_package_table && let Some(value) = key_value(line, "rust-version") {
            return Some(value);
        }
    }
    None
}

/// `channel` in `rust-toolchain.toml`.
fn toolchain_channel(toolchain: &str) -> Option<&str> {
    toolchain
        .lines()
        .find_map(|line| key_value(line.trim(), "channel"))
}

/// The version in the tag of the first `FROM rust:` image, such as `rust:1.98.1-slim-bookworm`.
/// A digest after the tag (`@sha256:...`) is accepted and ignored.
fn builder_version(dockerfile: &str) -> Option<&str> {
    let image = dockerfile
        .lines()
        .map(str::trim)
        .find_map(|line| line.strip_prefix("FROM rust:"))?;
    Some(image.split(['-', '@', ' ']).next().unwrap_or_default())
}

/// The value of the `ENV RUSTUP_TOOLCHAIN=` instruction.
fn toolchain_env(dockerfile: &str) -> Option<&str> {
    dockerfile
        .lines()
        .map(str::trim)
        .find_map(|line| line.strip_prefix("ENV RUSTUP_TOOLCHAIN="))
}

/// The version in the default `rust:` image of the memory gate script, with or without a digest.
fn gate_image_version(script: &str) -> Option<&str> {
    let default = script
        .split("GATE_TOOLCHAIN_IMAGE:-")
        .nth(1)?
        .split('}')
        .next()?;
    let image = default.strip_prefix("rust:")?;
    Some(image.split(['-', '@']).next().unwrap_or_default())
}

/// The version that a document names after the pinned-toolchain sentence in its first 40 lines.
/// A sentence without a version, such as "the Rust toolchain", yields `None`.
fn documented_pin(document: &str) -> Option<&str> {
    let line = document.lines().take(40).find(|line| line.contains(PIN))?;
    let version = line.split(PIN).nth(1)?;
    if !version.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    let end = version
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(version.len());
    Some(version[..end].trim_end_matches('.'))
}

/// A `major.minor.patch` version as numbers, so that `1.100.0` sorts after `1.99.9`.
/// A version with fewer than three parts is incomplete and refused.
fn parse_version(text: &str) -> Result<[u64; 3], String> {
    let parts: Vec<&str> = text.split('.').collect();
    if parts.len() < 3 {
        return Err(format!(
            "{text:?} is incomplete, expected major.minor.patch"
        ));
    }
    if parts.len() > 3 {
        return Err(format!("{text:?} has more than three parts"));
    }
    let mut numbers = [0; 3];
    for (number, part) in numbers.iter_mut().zip(parts) {
        if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(format!("{text:?} has a part that is not a number"));
        }
        *number = part
            .parse::<u64>()
            .map_err(|error| format!("{text:?}: {error}"))?;
    }
    Ok(numbers)
}

/// Parses a version found in one place. Records a finding and returns `None` when it is missing
/// or malformed. The raw text is returned too, because the exact comparisons use it.
fn version_of<'a>(
    found: &mut Vec<String>,
    place: &str,
    text: Option<&'a str>,
) -> Option<(&'a str, [u64; 3])> {
    let Some(text) = text else {
        found.push(format!("{place} names no Rust version"));
        return None;
    };
    match parse_version(text) {
        Ok(version) => Some((text, version)),
        Err(error) => {
            found.push(format!("{place}: {error}"));
            None
        }
    }
}

fn defines_rust_version(line: &str) -> bool {
    line.split(['=', '.'])
        .next()
        .is_some_and(|key| key.trim() == "rust-version")
}

/// A member must inherit `rust-version` and must not define its own.
fn member_findings(member: &str, manifest: &str, found: &mut Vec<String>) {
    let lines: Vec<&str> = manifest.lines().map(str::trim).collect();
    if !lines.contains(&INHERITED) {
        found.push(format!(
            "{member}/Cargo.toml does not inherit rust-version: add `{INHERITED}`"
        ));
    }
    if lines
        .iter()
        .any(|line| *line != INHERITED && defines_rust_version(line))
    {
        found.push(format!(
            "{member}/Cargo.toml defines its own rust-version: remove it and keep `{INHERITED}`"
        ));
    }
}

/// The files the check reads, so that a test can change one copy of a file's text.
struct Tree {
    root_manifest: String,
    toolchain: String,
    dockerfile: String,
    gate: String,
    /// `(file name, text)` of each document that states the pinned toolchain.
    documents: Vec<(String, String)>,
    /// `(member path, manifest text)` of each workspace member.
    members: Vec<(String, String)>,
}

impl Tree {
    fn load() -> Self {
        let root_manifest = read("Cargo.toml");
        let members = workspace_member_paths(&root_manifest)
            .into_iter()
            .map(|member| {
                let text = read(&format!("{member}/Cargo.toml"));
                (member, text)
            })
            .collect();
        Self {
            root_manifest,
            toolchain: read("rust-toolchain.toml"),
            dockerfile: read("deploy/Dockerfile"),
            gate: read("dev/scripts/memory-cgroup-gate.sh"),
            documents: DOCUMENTS
                .iter()
                .map(|name| (name.to_string(), read(name)))
                .collect(),
            members,
        }
    }
}

/// Every way the four places disagree, as messages. Empty when they agree.
fn disagreements(tree: &Tree) -> Vec<String> {
    let mut found = Vec::new();
    let channel = version_of(
        &mut found,
        "rust-toolchain.toml channel",
        toolchain_channel(&tree.toolchain),
    );
    let minimum = version_of(
        &mut found,
        "Cargo.toml rust-version",
        workspace_rust_version(&tree.root_manifest),
    );
    // (a) The minimum may be older than the pinned toolchain, never newer.
    if let (Some((minimum_text, minimum)), Some((channel_text, pinned))) = (minimum, channel)
        && minimum > pinned
    {
        found.push(format!(
            "rust-version {minimum_text} is newer than the pinned channel {channel_text}"
        ));
    }
    if let Some((channel_text, _)) = channel {
        // (b) The builder image, RUSTUP_TOOLCHAIN and the gate image name the pinned toolchain.
        let places = [
            (
                "the Dockerfile builder image",
                builder_version(&tree.dockerfile),
            ),
            (
                "the Dockerfile RUSTUP_TOOLCHAIN",
                toolchain_env(&tree.dockerfile),
            ),
            (
                "the memory gate default image",
                gate_image_version(&tree.gate),
            ),
        ];
        for (place, text) in places {
            if let Some((text, _)) = version_of(&mut found, place, text)
                && text != channel_text
            {
                found.push(format!(
                    "{place} is {text}, not the pinned channel {channel_text}"
                ));
            }
        }
        // (d) A document that names the pinned toolchain names the same version.
        for (name, text) in &tree.documents {
            if let Some(pin) = documented_pin(text)
                && pin != channel_text
            {
                found.push(format!(
                    "{name} says rust-toolchain.toml pins {pin}, not {channel_text}"
                ));
            }
        }
    }
    // (c) Every workspace member inherits the minimum.
    for (member, manifest) in &tree.members {
        member_findings(member, manifest, &mut found);
    }
    found
}

fn mutate(text: &str, from: &str, to: &str) -> String {
    assert!(text.contains(from), "the text has no {from:?} to change");
    text.replacen(from, to, 1)
}

#[test]
fn the_four_places_agree_on_the_current_tree() {
    let tree = Tree::load();
    assert!(!tree.members.is_empty(), "the workspace lists no members");
    let found = disagreements(&tree);
    assert!(
        found.is_empty(),
        "the Rust versions disagree:\n{}",
        found.join("\n")
    );
}

#[test]
fn a_lower_minimum_needs_no_other_edit() {
    let mut tree = Tree::load();
    tree.root_manifest = mutate(
        &tree.root_manifest,
        "rust-version = \"1.98.1\"",
        "rust-version = \"1.90.0\"",
    );
    let found = disagreements(&tree);
    assert!(found.is_empty(), "{found:?}");
}

#[test]
fn a_minimum_newer_than_the_toolchain_is_rejected() {
    let mut tree = Tree::load();
    tree.root_manifest = mutate(
        &tree.root_manifest,
        "rust-version = \"1.98.1\"",
        "rust-version = \"1.99.0\"",
    );
    let found = disagreements(&tree);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("newer than the pinned channel"));
}

#[test]
fn a_dockerfile_builder_tag_off_the_channel_is_rejected() {
    let mut tree = Tree::load();
    tree.dockerfile = mutate(&tree.dockerfile, "FROM rust:1.98.1-", "FROM rust:1.98.0-");
    let found = disagreements(&tree);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("the Dockerfile builder image is 1.98.0"));
}

#[test]
fn a_gate_image_and_toolchain_env_off_the_channel_are_rejected() {
    let mut tree = Tree::load();
    tree.gate = mutate(&tree.gate, "rust:1.98.1-", "rust:1.98.0-");
    tree.dockerfile = mutate(
        &tree.dockerfile,
        "ENV RUSTUP_TOOLCHAIN=1.98.1",
        "ENV RUSTUP_TOOLCHAIN=1.98.0",
    );
    let found = disagreements(&tree);
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(
        found
            .iter()
            .any(|f| f.contains("memory gate default image"))
    );
    assert!(found.iter().any(|f| f.contains("RUSTUP_TOOLCHAIN")));
}

#[test]
fn a_member_with_its_own_rust_version_is_rejected() {
    let mut tree = Tree::load();
    let (_, manifest) = tree
        .members
        .iter_mut()
        .find(|(member, _)| member == "runnel/cli")
        .expect("runnel-cli is a workspace member");
    *manifest = mutate(
        manifest,
        INHERITED,
        &format!("{INHERITED}\nrust-version = \"1.90.0\""),
    );
    let found = disagreements(&tree);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("runnel/cli/Cargo.toml defines its own rust-version"));
}

#[test]
fn a_digest_suffix_is_accepted_and_two_part_versions_are_incomplete() {
    let dockerfile = "FROM rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730 AS builder\nENV RUSTUP_TOOLCHAIN=1.98.1\n";
    assert_eq!(builder_version(dockerfile), Some("1.98.1"));
    assert_eq!(toolchain_env(dockerfile), Some("1.98.1"));
    let script = "toolchain_image=${GATE_TOOLCHAIN_IMAGE:-rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730}";
    assert_eq!(gate_image_version(script), Some("1.98.1"));

    let short = builder_version("FROM rust:1.98-slim-bookworm AS builder").expect("a tag");
    let error = parse_version(short).expect_err("1.98 is not a complete version");
    assert!(error.contains("incomplete"), "{error}");
}

#[test]
fn versions_compare_numerically() {
    assert!(parse_version("1.99.9").unwrap() < parse_version("1.100.0").unwrap());
    assert!(parse_version("1.98.1").unwrap() <= parse_version("1.98.1").unwrap());
    assert!(parse_version("1.98.1").unwrap() > parse_version("1.98.0").unwrap());
}

#[test]
fn a_document_pin_is_read_only_when_it_names_a_version() {
    let names = "Prerequisites: Rust (`rust-toolchain.toml` pins 1.98.1, and rustup installs it).";
    assert_eq!(documented_pin(names), Some("1.98.1"));
    let words = "- `rust-toolchain.toml` pins the Rust toolchain. `rustup` installs it.";
    assert_eq!(documented_pin(words), None);
}

/// No workflow builds with the minimum supported version (the `MSRV` workflow was removed because
/// it repeated the gate build). That holds only while the minimum is the pinned toolchain.
#[test]
fn the_minimum_is_the_pinned_toolchain_while_no_workflow_builds_with_the_minimum() {
    let manifest = read("Cargo.toml");
    let toolchain = read("rust-toolchain.toml");
    assert_eq!(
        workspace_rust_version(&manifest),
        toolchain_channel(&toolchain),
        "rust-version differs from the pinned toolchain: add a workflow job that builds with \
         rust-version (`cargo +<rust-version> check --locked --workspace`), then relax this test"
    );
}
