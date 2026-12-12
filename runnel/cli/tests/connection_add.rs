//! Stage insertion: `runnel connection
//! add` inserts one stage into a Connection file that exists, keeps every byte outside the inserted
//! lines, and refuses before it writes anything.
#![cfg(all(feature = "http", feature = "localfs", feature = "gcs"))]
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Bundle(PathBuf);

impl Bundle {
    /// A copy of the `connection-create-pokeapi` fixture, the Connection `pokemon` over a static source.
    fn new() -> Self {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/connection-add-tests")
            .join(format!(
                "{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
        std::fs::create_dir_all(&path).unwrap();
        let path = path.canonicalize().unwrap();
        copy(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/connection-create-pokeapi"),
            &path,
        );
        Self(path)
    }

    fn connection(&self) -> PathBuf {
        self.0.join("connections/pokemon/connection.yaml")
    }

    fn text(&self) -> String {
        std::fs::read_to_string(self.connection()).unwrap()
    }

    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        fn visit(root: &Path, dir: &Path, found: &mut BTreeMap<PathBuf, Vec<u8>>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    visit(root, &path, found);
                } else {
                    found.insert(
                        path.strip_prefix(root).unwrap().to_owned(),
                        std::fs::read(path).unwrap(),
                    );
                }
            }
        }
        let mut found = BTreeMap::new();
        visit(&self.0, &self.0, &mut found);
        found
    }

    fn add(&self, extra: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["--json", "connection", "add", "--connection"])
            .arg(self.connection())
            .args(extra)
            // No companion tool is installed for these tests: the stage's own check is skipped.
            .env("RUNNEL_TRANSFORM_BIN", "/nonexistent/runnel-transform")
            .env("RUNNEL_ENRICH_BIN", "/nonexistent/runnel-enrich")
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .output()
            .unwrap()
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn output_text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The codes of the refusals a failed run printed on stderr.
fn refusals(output: &Output) -> Vec<String> {
    assert_eq!(output.status.code(), Some(2), "{}", output_text(output));
    let value: Value = serde_json::from_slice(&output.stderr)
        .unwrap_or_else(|_| panic!("stderr is not a JSON array: {}", output_text(output)));
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|found| found["code"].as_str().unwrap().to_owned())
        .collect()
}

/// `runnel validate` accepts the Connection with its new stage.
fn validates(bundle: &Bundle) {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--connection"])
        .arg(bundle.connection())
        .env("RUNNEL_TRANSFORM_BIN", "/nonexistent/runnel-transform")
        .env("RUNNEL_ENRICH_BIN", "/nonexistent/runnel-enrich")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", output_text(&output));
}

fn succeeded(output: &Output) {
    assert!(output.status.success(), "{}", output_text(output));
}

const RUNNEL_ENRICH_FLAGS: [&str; 10] = [
    "--with",
    "enrich",
    "--enrich-input",
    "text:name",
    "--enrich-model",
    "my-project/us-central1/gemini-2.5-flash",
    "--enrich-max-tokens",
    "5000000",
    "--enrich-key",
    "name",
];

#[test]
fn t49_a_transform_stage_is_added_and_is_the_stage_the_connection_loads() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--with", "transform"]));
    let text = bundle.text();
    assert!(
        text.contains("\ntransform:\n  pokemon-transform:\n"),
        "{text}"
    );
    let sql = bundle.0.join("connections/pokemon/sql/pokemon.sql");
    assert!(sql.is_file());
    // The Connection with the stage is a Connection `validate` accepts.
    validates(&bundle);
}

#[test]
fn t49_an_enrich_stage_is_added_with_the_default_id_and_table() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&RUNNEL_ENRICH_FLAGS));
    let text = bundle.text();
    assert!(text.contains("\nenrich:\n  pokemon-enrich:\n"), "{text}");
    assert!(text.contains("pokemon_enriched"), "{text}");
    assert!(text.contains("\"max_tokens\":5000000"), "{text}");
    validates(&bundle);
}

#[test]
fn t50_every_byte_outside_the_inserted_lines_is_kept() {
    let bundle = Bundle::new();
    let original = bundle.text();
    let commented = format!("# a note the owner wrote\n{original}# a closing note\n");
    std::fs::write(bundle.connection(), &commented).unwrap();
    succeeded(&bundle.add(&["--with", "transform"]));
    let after = bundle.text();
    assert!(
        after.starts_with(&commented),
        "the original bytes are kept in place"
    );
    let inserted = &after[commented.len()..];
    assert!(
        inserted.starts_with("transform:\n  pokemon-transform:\n"),
        "{inserted}"
    );
    // A second stage lands inside the key that exists, and the bytes after it stay.
    succeeded(&bundle.add(&[
        "--with",
        "transform",
        "--transform-stage",
        "second",
        "--transform-table",
        "pokemon_two=pokemon",
    ]));
    let twice = bundle.text();
    assert!(twice.starts_with(&commented));
    assert_eq!(twice.matches("\ntransform:\n").count(), 1);
    assert!(twice.contains("\n  second:\n"));
    assert!(twice.ends_with('\n'));
}

#[test]
fn t50_flow_style_is_refused_and_the_file_is_unchanged() {
    let bundle = Bundle::new();
    let flow = format!("{}transform: {{}}\n", bundle.text());
    // An empty flow map is the old single form; a map of stages in flow style is what cannot be extended.
    let flow = flow.replace(
        "transform: {}",
        "transform: {existing: {inputs: [{stream: pokemon}], outputs: {pokemon: {sql: sql/pokemon.sql, primary_key: [name]}}}}",
    );
    std::fs::write(bundle.connection(), &flow).unwrap();
    let before = bundle.files();
    let output = bundle.add(&["--with", "transform", "--transform-stage", "other"]);
    assert_eq!(refusals(&output), ["RNL-CONNECTION-ADD-FLOW-STYLE"]);
    assert_eq!(bundle.files(), before);
}

#[test]
fn t50_a_stage_id_that_is_taken_changes_nothing() {
    let bundle = Bundle::new();
    succeeded(&bundle.add(&["--with", "transform"]));
    let before = bundle.files();
    let output = bundle.add(&["--with", "transform"]);
    assert_eq!(refusals(&output), ["RNL-STAGE-ID-TAKEN"]);
    assert_eq!(bundle.files(), before);
}

#[test]
fn t51_each_refusal_comes_before_any_write() {
    let cases: Vec<(Vec<&str>, &str)> = vec![
        (
            vec![
                "--with",
                "enrich",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
            ],
            "RNL-CONNECTION-ADD-REFUSED",
        ),
        (
            vec![
                "--with",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-key",
                "name",
            ],
            "ENR-TOKEN-LIMIT-REQUIRED",
        ),
        (
            vec![
                "--with",
                "enrich",
                "--enrich-input",
                "text:nothing",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
            ],
            "RNL-CONNECTION-ADD-REFUSED",
        ),
        (
            vec![
                "--with",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
                "--enrich-taxonomy",
                "missing.yaml",
            ],
            "ENR-TAXONOMY-DRAFT",
        ),
        (
            vec![
                "--with",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
                "--enrich-stream",
                "nope",
            ],
            "RNL-STAGE-INPUT-INVALID",
        ),
        (
            vec![
                "--with",
                "enrich",
                "--enrich-input",
                "text:name",
                "--enrich-model",
                "p/l/n",
                "--enrich-max-tokens",
                "10",
                "--enrich-key",
                "name",
                "--enrich-stream",
                "other:pokemon",
            ],
            "RNL-STAGE-INPUT-ELSEWHERE",
        ),
        (
            vec!["--with", "transform", "--transform-input", "nope"],
            "RNL-STAGE-INPUT-INVALID",
        ),
        (
            vec!["--with", "transform", "--enrich-input", "file"],
            "RNL-CONNECTION-ADD-REFUSED",
        ),
        (
            // A stream of a Connection that is not in the bundle.
            vec![
                "--with",
                "transform",
                "--transform-input",
                "pokemon",
                "--transform-input",
                "battles:moves=battle_moves",
            ],
            "RNL-STAGE-INPUT-ELSEWHERE",
        ),
        (
            vec!["--with", "transform", "--transform-stage", "Not Valid"],
            "RNL-STAGE-ID-INVALID",
        ),
        (
            vec!["--with", "transform", "--transform-stage", "pokemon"],
            "RNL-STAGE-ID-TAKEN",
        ),
    ];
    for (flags, code) in cases {
        let bundle = Bundle::new();
        let before = bundle.files();
        let output = bundle.add(&flags);
        let found = refusals(&output);
        assert_eq!(
            found.first().map(String::as_str),
            Some(code),
            "{flags:?}: {found:?}"
        );
        assert_eq!(bundle.files(), before, "{flags:?} wrote");
    }
}
