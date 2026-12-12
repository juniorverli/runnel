//! Runs `runnel-transform validate` over the bundle that `docs/operations/transform.md` shows for Runnel Transform alone:
//! the `files` manifest, the Connection that holds the destination and the `transform` block, and the
//! SQL file. Each block names its own path in its first line, and the test writes the blocks to
//! those paths and checks the Connection offline, as the page says to.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn page() -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/operations/transform.md"),
    )
    .unwrap()
}

/// The fenced blocks of `language`, as `(path named by the first line, text)`. The first line is a
/// comment (`# path` or `-- path`) that starts with a path under `manifests/` or `connections/`.
fn blocks_with_paths(page: &str, language: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut open: Option<String> = None;
    for line in page.lines() {
        match &mut open {
            None if line.trim_end() == format!("```{language}") => open = Some(String::new()),
            Some(_) if line.trim_end() == "```" => {
                let body = open.take().unwrap();
                let first = body.lines().next().unwrap_or_default();
                let comment = first.trim_start_matches(['#', '-']).trim();
                let path = comment
                    .split(|c: char| c == ':' || c == ',' || c.is_whitespace())
                    .next()
                    .unwrap_or_default();
                if path.starts_with("manifests/") || path.starts_with("connections/") {
                    found.push((path.to_owned(), body));
                }
            }
            Some(body) => {
                body.push_str(line);
                body.push('\n');
            }
            None => {}
        }
    }
    found
}

fn transform(args: &[&str], dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap()
}

/// Writes the blocks of the page that name a path into a scratch bundle.
fn bundle(name: &str) -> PathBuf {
    let page = page();
    let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-doc-{name}"));
    let _ = std::fs::remove_dir_all(&root);
    for language in ["yaml", "sql"] {
        for (path, body) in blocks_with_paths(&page, language) {
            let file = root.join(&path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, body).unwrap();
        }
    }
    root
}

#[test]
fn the_bundle_of_transform_alone_validates_offline() {
    let root = bundle("alone");
    for file in [
        "manifests/raw-orders/manifest.yaml",
        "connections/orders-derived/connection.yaml",
        "connections/orders-derived/sql/orders_clean.sql",
    ] {
        assert!(root.join(file).is_file(), "the page does not show {file}");
    }
    let output = transform(
        &[
            "validate",
            "--connection",
            "connections/orders-derived/connection.yaml",
        ],
        &root,
    );
    assert!(
        output.status.success(),
        "runnel-transform validate refused the bundle of the page:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
