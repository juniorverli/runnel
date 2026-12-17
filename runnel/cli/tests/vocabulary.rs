//! The vocabulary rule of `docs/reference/glossary.md`. A term the glossary bans may not appear
//! in the help of a command, in a schema or in a registered diagnostic, and the name of the
//! product the restricted-name rule lists may not appear in any of them or in the README.
//!
//! The diagnostics checked are the rows `runnel explain` prints: the summary and the action of
//! each registered code. Code names are not checked.

use std::fs;
use std::path::{Path, PathBuf};

#[path = "support/vocabulary.rs"]
mod vocabulary;

use vocabulary::{assert_none, banned_terms, help_violations, restricted_name};

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn help_of_every_runnel_command_uses_the_glossary() {
    let violations = help_violations(Path::new(env!("CARGO_BIN_EXE_runnel")));
    assert_none("The help of `runnel`", &violations);
}

#[test]
fn schemas_use_the_glossary_and_do_not_name_the_restricted_product() {
    let directory = repository_root().join("schemas");
    let mut violations = Vec::new();
    let mut read = 0;
    let mut entries: Vec<PathBuf> = fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .collect();
    entries.sort();
    for path in entries {
        let name = format!("schemas/{}", path.file_name().unwrap().to_str().unwrap());
        let text = fs::read_to_string(&path).unwrap();
        violations.extend(banned_terms(&name, &text));
        violations.extend(restricted_name(&name, &text, |_| false));
        read += 1;
    }
    assert!(read >= 8, "expected the published schemas, read {read}");
    assert_none("A schema", &violations);
}

#[test]
fn registered_diagnostics_use_the_glossary_and_do_not_name_the_restricted_product() {
    let mut violations = Vec::new();
    for entry in runnel_core::diagnostic_registry::registry() {
        let text = format!("{}\n{}", entry.summary, entry.action);
        let name = format!("diagnostic {}", entry.code);
        violations.extend(banned_terms(&name, &text));
        violations.extend(restricted_name(&name, &text, |_| false));
    }
    assert_none("A registered diagnostic", &violations);
}

#[test]
fn readme_does_not_name_the_restricted_product() {
    let readme = fs::read_to_string(repository_root().join("README.md")).unwrap();
    let violations = restricted_name("README.md", &readme, |_| false);
    assert_none("The README", &violations);
}

#[test]
fn the_checker_reports_each_rule_on_bad_text() {
    let banned = banned_terms(
        "sample",
        "Path to the source manifest.\nA native adapter.\nLower-case names; followers; lowers it.",
    );
    assert_eq!(banned.len(), 4, "{banned:#?}");
    assert!(banned[0].starts_with("sample:1: \"source manifest\""));
    assert!(banned[1].starts_with("sample:2: \"native\""));
    assert!(banned[2].starts_with("sample:2: \"adapter\""));
    assert!(banned[3].starts_with("sample:3: \"lowers\""));

    let product = vocabulary::RESTRICTED_NAME;
    let named = restricted_name(
        "sample",
        &format!(
            "      --from <FROM>  Format of the input [possible values: {product}]\nA {product} manifest"
        ),
        |line| line.trim_start().starts_with("--from "),
    );
    assert_eq!(named.len(), 1, "{named:#?}");
    assert!(named[0].starts_with("sample:2:"));
}
