//! Keeps `docs/operations/deployment-contract.md` true against the code: each
//! documented variable is read by the code, each `RUNNEL_*`, `RUNNEL_TRANSFORM_*` and `RUNNEL_ENRICH_*` literal
//! the code reads is documented, the facts the contract states appear in both the document and
//! the code, and every relative link in the document resolves.

use std::fs;
use std::path::{Path, PathBuf};

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn document_path() -> PathBuf {
    repository_root().join("docs/operations/deployment-contract.md")
}

fn read(path: &Path) -> String {
    fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()))
}

/// The text of one `## ` section, from its heading up to the next `## ` heading.
fn section<'a>(document: &'a str, heading: &str) -> &'a str {
    let start = document
        .find(heading)
        .unwrap_or_else(|| panic!("the document has no `{heading}` section"));
    let body = &document[start + heading.len()..];
    let end = body.find("\n## ").unwrap_or(body.len());
    &body[..end]
}

fn is_variable_name(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() >= 2
        && bytes[0].is_ascii_uppercase()
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || *byte == b'_')
}

/// Variable names in the first cell of each table row: the backticked spans of that cell.
fn documented_variables(section: &str) -> Vec<String> {
    let mut names = Vec::new();
    for line in section.lines() {
        let Some(row) = line.trim_start().strip_prefix('|') else {
            continue;
        };
        let first_cell = row.split('|').next().unwrap_or_default();
        // Backticked spans are the odd-indexed pieces of a split on '`'.
        for span in first_cell.split('`').skip(1).step_by(2) {
            if is_variable_name(span) {
                names.push(span.to_owned());
            }
        }
    }
    names
}

/// The directories that hold product crates. `dev/` holds tools and benchmarks; `sources/` and
/// `destinations/` hold manifests and catalog entries, not Rust code.
const PRODUCT_AREAS: [&str; 6] = [
    "runnel",
    "transform",
    "enrich",
    "common",
    "providers",
    "adapters",
];

/// Non-test Rust sources of every product crate, as repository-relative path and text. A crate is
/// a directory with a `Cargo.toml` at any depth under a product area, so `providers/gcp/gcs` is
/// found the same way as `runnel/cli`.
fn code_files() -> Vec<(String, String)> {
    let root = repository_root();
    let mut files = Vec::new();
    let mut crates = 0;
    for area in PRODUCT_AREAS {
        collect_crates(&root, &root.join(area), &mut files, &mut crates);
    }
    assert!(crates >= 20, "found only {crates} product crates");
    files
}

fn collect_crates(root: &Path, dir: &Path, files: &mut Vec<(String, String)>, crates: &mut usize) {
    if dir.join("Cargo.toml").is_file() {
        let src = dir.join("src");
        assert!(src.is_dir(), "{} has no src directory", dir.display());
        *crates += 1;
        collect_code(root, &src, files);
        return;
    }
    let entries =
        fs::read_dir(dir).unwrap_or_else(|error| panic!("cannot list {}: {error}", dir.display()));
    for entry in entries {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            collect_crates(root, &path, files, crates);
        }
    }
}

fn collect_code(root: &Path, dir: &Path, files: &mut Vec<(String, String)>) {
    let entries =
        fs::read_dir(dir).unwrap_or_else(|error| panic!("cannot list {}: {error}", dir.display()));
    for entry in entries {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            collect_code(root, &path, files);
            continue;
        }
        if path.extension().is_none_or(|extension| extension != "rs") {
            continue;
        }
        let relative = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .to_string_lossy()
            .into_owned();
        if relative.contains("/tests/") || relative.contains("tests.rs") {
            continue;
        }
        files.push((relative, read(&path)));
    }
}

/// The one environment variable prefix of each product (decision D-P23).
const PRODUCT_PREFIXES: [&str; 3] = ["RUNNEL_", "RUNNEL_TRANSFORM_", "RUNNEL_ENRICH_"];

/// Literals with a product prefix that are not environment variables: the value names clap shows
/// for the arguments `runnel transform` and `runnel enrich` pass on, and the prefix itself
/// (`runnel_core::product::env::PREFIX`).
const NOT_VARIABLES: [&str; 3] = ["RUNNEL_TRANSFORM_ARGS", "RUNNEL_ENRICH_ARGS", "RUNNEL_"];

/// Every string literal in `text` that starts with a product prefix and holds only `A-Z`, `0-9`
/// and `_`.
fn product_literals(text: &str) -> Vec<&str> {
    let mut found = Vec::new();
    for piece in text.split('"').skip(1).step_by(2) {
        if PRODUCT_PREFIXES
            .iter()
            .any(|prefix| piece.starts_with(prefix))
            && is_variable_name(piece)
            && !NOT_VARIABLES.contains(&piece)
        {
            found.push(piece);
        }
    }
    found
}

fn has_scheme(target: &str) -> bool {
    target.split_once(':').is_some_and(|(scheme, _)| {
        !scheme.is_empty()
            && scheme
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
    })
}

#[test]
fn documented_variables_are_read_by_the_code() {
    let document = read(&document_path());
    let names = documented_variables(section(&document, "## Environment variables"));
    assert!(
        names.len() >= 8,
        "parsed only {} documented variables: {names:?}",
        names.len()
    );
    let files = code_files();
    for name in &names {
        let literal = format!("\"{name}\"");
        assert!(
            files.iter().any(|(_, text)| text.contains(&literal)),
            "documented variable {name} is not read by any non-test source file"
        );
    }
}

#[test]
fn every_product_variable_in_code_is_documented() {
    let document = read(&document_path());
    let mut checked = 0;
    for (path, text) in code_files() {
        for name in product_literals(&text) {
            checked += 1;
            assert!(
                document.contains(&format!("`{name}`")),
                "{path} reads {name}, which the deployment contract does not document"
            );
        }
    }
    assert!(
        checked >= 20,
        "found only {checked} product variable literals in the code"
    );
}

/// One prefix per product: no product source, and not the contract itself, names a variable
/// with the former `RNL_` prefix.
#[test]
fn no_variable_uses_the_former_prefix() {
    let former = ["RNL", "_"].concat();
    let mut offenders = Vec::new();
    for (path, text) in code_files() {
        if text
            .match_indices(&former)
            .any(|(at, _)| text[at + former.len()..].starts_with(|c: char| c.is_ascii_uppercase()))
        {
            offenders.push(path);
        }
    }
    let document = read(&document_path());
    assert!(
        offenders.is_empty() && !document.contains(&former),
        "the former variable prefix is still in use: {offenders:?}"
    );
}

#[test]
fn required_facts_are_stated() {
    let document = read(&document_path());
    for fact in [
        "RNL-RUN-PIPELINE-CONFIG-MISMATCH",
        "@sha256:",
        "roles/secretmanager.secretAccessor",
        "roles/secretmanager.secretVersionAdder",
        "roles/storage.objectAdmin",
        "roles/run.invoker",
        "run.jobs.runWithOverrides",
        "oauth-rotations/",
    ] {
        assert!(document.contains(fact), "the document must state {fact}");
    }
    for namespace in [
        "pipelines",
        "commits",
        "outcomes",
        "runs",
        "staging",
        "data",
    ] {
        let folder = format!("`{namespace}/");
        assert!(
            document.contains(&folder),
            "the document must name the {namespace}/ managed folder"
        );
    }
    assert!(
        code_files()
            .iter()
            .any(|(_, text)| text.contains("\"RNL-RUN-PIPELINE-CONFIG-MISMATCH\"")),
        "the code must contain the RNL-RUN-PIPELINE-CONFIG-MISMATCH error code"
    );
}

/// The text of one Dockerfile stage `FROM base AS <name>`, up to the next `FROM` line.
fn dockerfile_stage<'a>(dockerfile: &'a str, name: &str) -> &'a str {
    let header = format!("\nFROM base AS {name}\n");
    let start = dockerfile
        .find(&header)
        .unwrap_or_else(|| panic!("the Dockerfile has no `FROM base AS {name}` stage"))
        + 1;
    let body = &dockerfile[start..];
    let end = body[1..]
        .find("\nFROM ")
        .map_or(body.len(), |index| index + 1);
    &body[..end]
}

#[test]
fn the_ops_stage_ships_the_runnel_ops_binary() {
    let dockerfile = read(&repository_root().join("deploy/Dockerfile"));
    assert!(
        dockerfile
            .lines()
            .any(|line| line.trim() == "ARG RUNNEL_OPS_FEATURES="),
        "the Dockerfile must declare the RUNNEL_OPS_FEATURES build argument"
    );
    assert!(dockerfile.contains("deploy/build-binaries.sh /out/bin"));
    assert!(dockerfile.contains("COPY --from=builder /out/bin/ /usr/local/bin/"));
    let stage = dockerfile_stage(&dockerfile, "ops");
    assert!(
        stage.contains("ENTRYPOINT [\"/usr/bin/tini\", \"--\", \"/usr/local/bin/runnel-ops\"]"),
        "the ops stage must run runnel-ops under tini"
    );
}

#[test]
fn relative_links_resolve() {
    let path = document_path();
    let document = read(&path);
    let directory = path.parent().expect("the document has a directory");
    let mut checked = 0;
    let mut rest = document.as_str();
    while let Some(start) = rest.find("](") {
        let after = &rest[start + 2..];
        let Some(end) = after.find(')') else {
            break;
        };
        let target = &after[..end];
        rest = &after[end + 1..];
        if target.starts_with('#') || has_scheme(target) {
            continue;
        }
        let file = target.split('#').next().unwrap_or_default();
        checked += 1;
        assert!(
            directory.join(file).exists(),
            "relative link {target} does not resolve"
        );
    }
    assert!(checked > 0, "the document has no relative links to check");
}
