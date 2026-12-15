//! `docs/reference/evidence.md` states, per destination type, which tests exist for a killed writer,
//! a lost acknowledgement and a schema change on a later run. This test reads the table of that page
//! and checks it against the code, so the page cannot name a test that was renamed or removed, call a
//! test ignored that is not, or leave a destination out.

use std::path::{Path, PathBuf};

const BEGIN: &str = "<!-- evidence:begin -->";
const END: &str = "<!-- evidence:end -->";

/// Rows of `destinations/` that are not a destination type of their own on the page, and rows of the
/// page that are not a directory of `destinations/`.
const NOT_A_DIRECTORY: &[&str] = &[];

fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("the repository root")
        .to_path_buf()
}

struct Entry {
    name: String,
    file: String,
    ignored: bool,
}

struct Row {
    destination: String,
    cells: Vec<Vec<Entry>>,
}

fn code_spans(text: &str) -> Vec<&str> {
    text.split('`').skip(1).step_by(2).collect()
}

/// The rows of the table between the markers. A cell is `none`, text beginning `not applicable`, or
/// entries separated by `<br>`, each of the form `` `name` in `file` `` with an optional ` (ignored)`.
fn rows() -> Vec<Row> {
    let page = std::fs::read_to_string(repository().join("docs/reference/evidence.md"))
        .expect("docs/reference/evidence.md");
    let table = page
        .split(BEGIN)
        .nth(1)
        .and_then(|rest| rest.split(END).next())
        .expect("the markers of the table");
    let mut rows = Vec::new();
    for line in table.lines().filter(|line| line.starts_with("| `")) {
        let columns: Vec<&str> = line.trim().trim_matches('|').split(" | ").collect();
        assert_eq!(columns.len(), 5, "a row has five columns: {line}");
        let destination = code_spans(columns[0])
            .first()
            .unwrap_or_else(|| panic!("a destination in code: {line}"))
            .to_string();
        let mut cells = Vec::new();
        for cell in &columns[2..] {
            let cell = cell.trim();
            let mut entries = Vec::new();
            if cell.is_empty() {
                panic!("{destination}: an empty cell");
            }
            if cell != "none" && !cell.starts_with("not applicable") {
                for entry in cell.split("<br>") {
                    let spans = code_spans(entry);
                    assert_eq!(
                        spans.len(),
                        2,
                        "{destination}: an entry is `name` in `file`: {entry}"
                    );
                    entries.push(Entry {
                        name: spans[0].to_owned(),
                        file: spans[1].to_owned(),
                        ignored: entry.contains("(ignored)"),
                    });
                }
            }
            cells.push(entries);
        }
        rows.push(Row { destination, cells });
    }
    rows
}

#[test]
fn every_destination_type_has_a_row() {
    let rows = rows();
    let listed: Vec<&str> = rows.iter().map(|row| row.destination.as_str()).collect();
    let mut directories: Vec<String> = std::fs::read_dir(repository().join("destinations"))
        .expect("the destinations directory")
        .filter_map(Result::ok)
        .filter(|entry| entry.path().join("manifest.yaml").is_file())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    directories.sort();
    for directory in &directories {
        assert!(
            listed.contains(&directory.as_str()),
            "docs/reference/evidence.md has no row for {directory}"
        );
    }
    for destination in &listed {
        assert!(
            directories.iter().any(|directory| directory == destination)
                || NOT_A_DIRECTORY.contains(destination),
            "the row {destination} is not a directory of destinations/"
        );
    }
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), listed.len(), "a destination has two rows");
}

#[test]
fn every_entry_names_a_test_that_exists_and_is_ignored_as_the_page_says() {
    let mut problems = Vec::new();
    for row in rows() {
        for entry in row.cells.iter().flatten() {
            let path = repository().join(&entry.file);
            let Ok(text) = std::fs::read_to_string(&path) else {
                problems.push(format!(
                    "{}: {} does not exist",
                    row.destination, entry.file
                ));
                continue;
            };
            let lines: Vec<&str> = text.lines().collect();
            let needle = format!("fn {}(", entry.name);
            let Some(at) = lines.iter().position(|line| line.contains(&needle)) else {
                problems.push(format!(
                    "{}: {} has no test {}",
                    row.destination, entry.file, entry.name
                ));
                continue;
            };
            let before = lines[at.saturating_sub(4)..at].join("\n");
            if !before.contains("#[test]") && !before.contains("#[tokio::test") {
                problems.push(format!(
                    "{}: {} in {} is not a test",
                    row.destination, entry.name, entry.file
                ));
            }
            if before.contains("#[ignore") != entry.ignored {
                problems.push(format!(
                    "{}: {} in {}: the page says {}, the attribute says {}",
                    row.destination,
                    entry.name,
                    entry.file,
                    if entry.ignored {
                        "ignored"
                    } else {
                        "not ignored"
                    },
                    if before.contains("#[ignore") {
                        "ignored"
                    } else {
                        "not ignored"
                    },
                ));
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
