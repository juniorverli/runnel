//! The vocabulary rule of `docs/reference/glossary.md`. A term the glossary bans may not appear
//! in the help of a command, in a schema or in a registered diagnostic, and the name "Airbyte"
//! may appear only where conversion is described: on the line of a `--from` option, in the
//! diagnostics of the import, and in the import section of the README.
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

/// Crates whose diagnostics describe another product's registry in that product's own words:
/// the import crate and the maintainer tool that reads the Airbyte connector registry. Their
/// rows are not checked.
const IMPORT_CRATES: &[&str] = &["runnel-airbyte", "airbyte-catalog"];

/// The diagnostic family of `runnel manifest import`, whose rows name the format they convert.
const IMPORT_FAMILY: &str = "import";

/// The README section that describes conversion, and the only one that names Airbyte.
const IMPORT_SECTION: &str = "## Importing Airbyte manifests";

#[test]
fn help_of_every_runnel_command_uses_the_glossary() {
    let violations = help_violations(Path::new(env!("CARGO_BIN_EXE_runnel")));
    assert_none("The help of `runnel`", &violations);
}

#[test]
fn schemas_use_the_glossary_and_do_not_name_airbyte() {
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
fn registered_diagnostics_use_the_glossary_and_name_airbyte_only_for_the_import() {
    let mut violations = Vec::new();
    let mut exempt_crates = Vec::new();
    let mut import_rows = 0;
    for entry in runnel_core::diagnostic_registry::registry() {
        if IMPORT_CRATES.contains(&entry.krate.as_str()) {
            exempt_crates.push(entry.krate.as_str());
            continue;
        }
        let text = format!("{}\n{}", entry.summary, entry.action);
        let name = format!("diagnostic {}", entry.code);
        violations.extend(banned_terms(&name, &text));
        if entry.family == IMPORT_FAMILY {
            import_rows += 1;
        } else {
            violations.extend(restricted_name(&name, &text, |_| false));
        }
    }
    assert_none("A registered diagnostic", &violations);
    // An exemption nothing uses any more is removed, so the exemptions can only shrink.
    for krate in IMPORT_CRATES {
        assert!(
            exempt_crates.contains(krate),
            "no diagnostic of {krate} is registered: remove it from IMPORT_CRATES"
        );
    }
    assert!(
        import_rows > 0,
        "no diagnostic of the import family is registered: remove IMPORT_FAMILY"
    );
}

#[test]
fn readme_names_airbyte_only_in_its_import_section() {
    let readme = fs::read_to_string(repository_root().join("README.md")).unwrap();
    let start = readme
        .find(IMPORT_SECTION)
        .expect("the README has the import section");
    let length = readme[start + IMPORT_SECTION.len()..]
        .find("\n## ")
        .expect("a section follows the import section");
    let end = start + IMPORT_SECTION.len() + length;
    let outside = format!("{}\n{}", &readme[..start], &readme[end..]);
    // A link to the section carries its anchor, which is the section's own name.
    let violations = restricted_name("README.md outside the import section", &outside, |line| {
        !line
            .to_lowercase()
            .replace("(#importing-airbyte-manifests)", "")
            .contains(vocabulary::RESTRICTED_NAME)
    });
    assert_none("The README", &violations);
    assert!(
        readme[start..end].contains("runnel manifest import --from airbyte"),
        "the import section shows the command that converts a manifest"
    );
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

    let named = restricted_name(
        "sample",
        "      --from <FROM>  Format of the input [possible values: airbyte]\nAn Airbyte manifest",
        |line| line.trim_start().starts_with("--from "),
    );
    assert_eq!(named.len(), 1, "{named:#?}");
    assert!(named[0].starts_with("sample:2:"));
}
