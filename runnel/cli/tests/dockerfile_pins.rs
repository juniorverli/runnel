//! Keeps the external base images of the production `deploy/Dockerfile` pinned by digest (NFR-10),
//! and keeps the cgroup gate script on the same two references, so the gate measures the image
//! the product ships. A `FROM` that names an external image must carry `@sha256:` and 64
//! lowercase hex digits after its readable tag. An `ARG` or `ENV` value that names an image must
//! carry a digest too. The script's two default images must be exactly the `deploy/Dockerfile` external
//! references, and the builder stage's reference must be the toolchain image while the runtime
//! stage's must be the runtime image.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

const DOCKERFILE: &str = "deploy/Dockerfile";
const GATE_SCRIPT: &str = "dev/scripts/memory-cgroup-gate.sh";
const DIGEST_MARKER: &str = "@sha256:";

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(relative: &str) -> String {
    let path = repository_root().join(relative);
    fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()))
}

fn repository_files() -> (String, String) {
    (read(DOCKERFILE), read(GATE_SCRIPT))
}

/// A `FROM` instruction: the image or earlier stage it names, and the stage it declares.
#[derive(Debug)]
struct Base {
    reference: String,
    stage: Option<String>,
}

/// The instructions of a Dockerfile. Comment and blank lines are dropped, and a line that ends
/// in `\` continues the next one, as Docker reads it.
fn parse_instructions(dockerfile: &str) -> Vec<String> {
    let mut instructions = Vec::new();
    let mut pending = String::new();
    for line in dockerfile.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        match trimmed.strip_suffix('\\') {
            Some(head) => {
                pending.push_str(head);
                pending.push(' ');
            }
            None => {
                pending.push_str(trimmed);
                instructions.push(std::mem::take(&mut pending));
            }
        }
    }
    if !pending.is_empty() {
        instructions.push(pending);
    }
    instructions
}

/// The `FROM` instructions in order. Flags such as `--platform=` are skipped.
fn parse_bases(instructions: &[String]) -> Vec<Base> {
    instructions
        .iter()
        .filter_map(|instruction| {
            let words: Vec<&str> = instruction.split_whitespace().collect();
            let (keyword, arguments) = words.split_first()?;
            if !keyword.eq_ignore_ascii_case("FROM") {
                return None;
            }
            let arguments: Vec<&str> = arguments
                .iter()
                .copied()
                .filter(|word| !word.starts_with("--"))
                .collect();
            let base = match arguments.as_slice() {
                [reference] => Base {
                    reference: reference.to_string(),
                    stage: None,
                },
                [reference, as_word, stage] if as_word.eq_ignore_ascii_case("AS") => Base {
                    reference: reference.to_string(),
                    stage: Some(stage.to_string()),
                },
                _ => panic!("cannot parse the FROM instruction `{instruction}`"),
            };
            Some(base)
        })
        .collect()
}

/// The `FROM` instructions that name an external image. A reference equal to an earlier stage
/// name (case-insensitive, as Docker reads it) is that stage, not an image.
fn external(bases: &[Base]) -> Vec<&Base> {
    let mut stages = BTreeSet::new();
    let mut external = Vec::new();
    for base in bases {
        if !stages.contains(&base.reference.to_ascii_lowercase()) {
            external.push(base);
        }
        if let Some(stage) = &base.stage {
            stages.insert(stage.to_ascii_lowercase());
        }
    }
    external
}

/// Image name: lowercase letters, digits, `.`, `/` or `-`.
fn is_name(text: &str) -> bool {
    !text.is_empty()
        && text.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'/' | b'-')
        })
}

/// Image tag: letters, digits, `.`, `_` or `-`.
fn is_tag(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Digest: exactly 64 lowercase hex digits, without the `sha256:` prefix.
fn is_digest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// True for `name:tag@sha256:<digest>`, the shape `^[a-z0-9./-]+:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}$`.
fn is_pinned(reference: &str) -> bool {
    let Some((name_tag, digest)) = reference.split_once(DIGEST_MARKER) else {
        return false;
    };
    let Some((name, tag)) = name_tag.split_once(':') else {
        return false;
    };
    is_name(name) && is_tag(tag) && is_digest(digest)
}

/// True for a value shaped like `name:tag`, with or without a digest. A value without a colon,
/// such as a path or a version number, names no image.
fn looks_like_image(value: &str) -> bool {
    let Some((name, tail)) = value.split_once(':') else {
        return false;
    };
    let tag = tail.split('@').next().unwrap_or_default();
    is_name(name) && is_tag(tag)
}

/// The `ARG` and `ENV` values of one instruction that name an image without a digest.
fn unpinned_values(instruction: &str) -> Vec<String> {
    let words: Vec<&str> = instruction.split_whitespace().collect();
    let Some((keyword, values)) = words.split_first() else {
        return Vec::new();
    };
    if !(keyword.eq_ignore_ascii_case("ARG") || keyword.eq_ignore_ascii_case("ENV")) {
        return Vec::new();
    }
    values
        .iter()
        .filter_map(|word| {
            let value = word
                .split_once('=')
                .map_or(*word, |(_, value)| value)
                .trim_matches('"');
            (looks_like_image(value) && !is_pinned(value))
                .then(|| format!("{keyword} value {value} names an image without a digest"))
        })
        .collect()
}

/// The rules the Dockerfile alone must keep: every external `FROM` is pinned, and no `ARG` or
/// `ENV` value names an unpinned image.
fn dockerfile_violations(dockerfile: &str) -> Vec<String> {
    let instructions = parse_instructions(dockerfile);
    let mut violations: Vec<String> = external(&parse_bases(&instructions))
        .into_iter()
        .filter(|base| !is_pinned(&base.reference))
        .map(|base| format!("FROM {} is not pinned by digest", base.reference))
        .collect();
    for instruction in &instructions {
        violations.extend(unpinned_values(instruction));
    }
    violations
}

/// The default of `${variable:-default}` in the gate script.
fn gate_default(script: &str, variable: &str) -> String {
    let marker = format!("${{{variable}:-");
    let (_, after) = script
        .split_once(marker.as_str())
        .unwrap_or_else(|| panic!("{GATE_SCRIPT} has no default for {variable}"));
    let (default, _) = after
        .split_once('}')
        .unwrap_or_else(|| panic!("the default for {variable} in {GATE_SCRIPT} is not closed"));
    default.to_string()
}

/// The rules that tie the gate script to the Dockerfile.
fn gate_violations(bases: &[Base], script: &str) -> Vec<String> {
    let toolchain = gate_default(script, "GATE_TOOLCHAIN_IMAGE");
    let runtime = gate_default(script, "GATE_RUNTIME_IMAGE");
    let mut violations = Vec::new();

    let expected: BTreeSet<&str> = [toolchain.as_str(), runtime.as_str()].into_iter().collect();
    let actual: BTreeSet<&str> = external(bases)
        .into_iter()
        .map(|base| base.reference.as_str())
        .collect();
    if actual != expected {
        violations.push(format!(
            "external FROM references {actual:?} differ from the defaults in {GATE_SCRIPT} {expected:?}"
        ));
    }

    for (stage, default) in [("builder", toolchain.as_str()), ("base", runtime.as_str())] {
        let reference = bases
            .iter()
            .find(|base| base.stage.as_deref() == Some(stage))
            .map(|base| base.reference.as_str());
        if reference != Some(default) {
            violations.push(format!(
                "stage {stage} uses {reference:?} but {GATE_SCRIPT} defaults to {default}"
            ));
        }
    }
    violations
}

/// Every rule the two files break. An empty list means the pins hold.
fn pin_violations(dockerfile: &str, script: &str) -> Vec<String> {
    let mut violations = dockerfile_violations(dockerfile);
    violations.extend(gate_violations(
        &parse_bases(&parse_instructions(dockerfile)),
        script,
    ));
    violations
}

/// Replaces every `@sha256:` pin in `text` with what `rewrite` returns for it. A pin ends at
/// whitespace, a double quote or a closing brace.
fn rewrite_pins(text: &str, rewrite: impl Fn(&str) -> String) -> String {
    let mut edited = String::new();
    let mut rest = text;
    while let Some(start) = rest.find(DIGEST_MARKER) {
        edited.push_str(&rest[..start]);
        let from_pin = &rest[start..];
        let end = from_pin
            .find(|character: char| {
                character.is_whitespace() || character == '}' || character == '"'
            })
            .unwrap_or(from_pin.len());
        edited.push_str(&rewrite(&from_pin[..end]));
        rest = &from_pin[end..];
    }
    edited.push_str(rest);
    edited
}

#[test]
fn pinned_files_pass() {
    let (dockerfile, script) = repository_files();
    let violations = pin_violations(&dockerfile, &script);
    assert!(violations.is_empty(), "{violations:#?}");
}

#[test]
fn tag_without_digest_is_rejected() {
    let (dockerfile, script) = repository_files();
    let edited = rewrite_pins(&dockerfile, |_| String::new());
    assert_ne!(edited, dockerfile, "the edit found no digest to remove");
    let violations = pin_violations(&edited, &script);
    assert!(
        violations
            .iter()
            .any(|violation| violation.contains("rust:1.98.1-slim-bookworm")),
        "{violations:#?}"
    );
    assert!(
        violations
            .iter()
            .any(|violation| violation.contains("debian:bookworm-slim")),
        "{violations:#?}"
    );
}

#[test]
fn digest_with_63_hex_digits_is_rejected() {
    let (dockerfile, script) = repository_files();
    let edited = rewrite_pins(&dockerfile, |pin| pin[..pin.len() - 1].to_string());
    assert_ne!(edited, dockerfile, "the edit found no digest to shorten");
    let violations = pin_violations(&edited, &script);
    assert!(
        violations
            .iter()
            .any(|violation| violation.contains("rust:1.98.1-slim-bookworm")),
        "{violations:#?}"
    );
}

#[test]
fn script_out_of_sync_with_dockerfile_is_rejected() {
    let (dockerfile, script) = repository_files();
    let zero_digest = format!("{DIGEST_MARKER}{}", "0".repeat(64));
    let edited = rewrite_pins(&script, |_| zero_digest.clone());
    assert_ne!(edited, script, "the edit found no digest in the script");
    let violations = pin_violations(&dockerfile, &edited);
    assert!(
        violations
            .iter()
            .any(|violation| violation.contains(GATE_SCRIPT)),
        "{violations:#?}"
    );
}

#[test]
fn swapped_gate_defaults_are_rejected() {
    let (dockerfile, script) = repository_files();
    let toolchain = gate_default(&script, "GATE_TOOLCHAIN_IMAGE");
    let runtime = gate_default(&script, "GATE_RUNTIME_IMAGE");
    let swapped = script
        .replace(&toolchain, "SWAP_PLACEHOLDER")
        .replace(&runtime, &toolchain)
        .replace("SWAP_PLACEHOLDER", &runtime);
    assert_ne!(swapped, script, "the swap changed nothing");
    let violations = pin_violations(&dockerfile, &swapped);
    assert!(
        violations
            .iter()
            .any(|violation| violation.contains("stage builder")),
        "{violations:#?}"
    );
}

#[test]
fn tag_only_external_image_is_rejected() {
    let violations = dockerfile_violations("FROM debian:bookworm-slim AS x\n");
    assert_eq!(
        violations,
        ["FROM debian:bookworm-slim is not pinned by digest"]
    );
}

#[test]
fn stage_reference_is_not_an_external_image() {
    let digest = format!("{DIGEST_MARKER}{}", "a".repeat(64));
    let dockerfile =
        format!("FROM rust:1.98.1-slim-bookworm{digest} AS builder\nFROM builder AS again\n");
    assert!(dockerfile_violations(&dockerfile).is_empty());
}

#[test]
fn uppercase_digest_is_rejected() {
    let dockerfile = format!(
        "FROM debian:bookworm-slim{DIGEST_MARKER}{} AS x\n",
        "A".repeat(64)
    );
    assert_eq!(dockerfile_violations(&dockerfile).len(), 1);
}

#[test]
fn digest_of_63_digits_is_rejected_in_a_literal_line() {
    let dockerfile = format!(
        "FROM debian:bookworm-slim{DIGEST_MARKER}{} AS x\n",
        "a".repeat(63)
    );
    assert_eq!(dockerfile_violations(&dockerfile).len(), 1);
}

#[test]
fn variable_base_image_and_unpinned_arg_are_rejected() {
    let dockerfile = "ARG BASE=debian:bookworm-slim\nFROM ${BASE} AS x\n";
    assert_eq!(
        dockerfile_violations(dockerfile),
        [
            "FROM ${BASE} is not pinned by digest",
            "ARG value debian:bookworm-slim names an image without a digest",
        ]
    );
}

#[test]
fn comments_are_not_instructions() {
    assert!(dockerfile_violations("# FROM debian:bookworm-slim AS x\n").is_empty());
}

#[test]
fn continued_from_line_is_joined() {
    let dockerfile = "FROM debian:bookworm-slim \\\n  AS x\n";
    assert_eq!(
        dockerfile_violations(dockerfile),
        ["FROM debian:bookworm-slim is not pinned by digest"]
    );
}
