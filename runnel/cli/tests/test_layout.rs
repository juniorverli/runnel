//! The test layout guard. A crate whose `Cargo.toml` says `autotests = false` builds only the test
//! files it declares, so a file that nothing declares never compiles and never runs, and no build
//! says so.
//!
//! In such a crate every `tests/*.rs` and `tests/*/main.rs` file must be the path of a `[[test]]`
//! table or the target of a `#[path = "..."]` line of the aggregator, the one `[[test]]` file that
//! declares other test files as modules. A `[[test]]` path or an aggregator `#[path]` line that names
//! a missing file fails too, and so does a crate with more than one aggregator.
//!
//! The scan reads text only: the members of the root `Cargo.toml`, each member's `Cargo.toml`, the
//! file names under `tests/` and the `#[path]` lines of the `[[test]]` files.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("runnel/cli lives two levels below the workspace root")
        .to_path_buf()
}

/// Member paths from `[workspace] members = [...]`, which may span several lines.
fn member_paths(manifest: &str) -> Vec<String> {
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

/// The value of a line `key = "value"`, without the quotes and without a trailing comment.
fn value_of<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let (name, value) = line.split_once('=')?;
    if name.trim() != key {
        return None;
    }
    let value = value.split('#').next()?;
    Some(value.trim().trim_matches('"'))
}

fn autotests_off(manifest: &str) -> bool {
    manifest
        .lines()
        .any(|line| value_of(line, "autotests") == Some("false"))
}

/// The files Cargo finds in `tests/` when it discovers them, `tests/*.rs` and `tests/*/main.rs`, as
/// paths relative to the crate directory, sorted.
fn test_targets(crate_dir: &Path) -> Vec<String> {
    let tests = crate_dir.join("tests");
    let Ok(entries) = fs::read_dir(&tests) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.is_file() && name.ends_with(".rs") {
            found.push(format!("tests/{name}"));
        } else if path.join("main.rs").is_file() {
            found.push(format!("tests/{name}/main.rs"));
        }
    }
    found.sort();
    found
}

/// The file of a `[[test]]` table: its `path`, else the file Cargo looks for, `tests/<name>.rs` or
/// `tests/<name>/main.rs`.
fn table_path(name: &str, path: &str, targets: &[String]) -> String {
    if !path.is_empty() {
        return path.to_owned();
    }
    let file = format!("tests/{name}.rs");
    if targets.contains(&file) {
        file
    } else {
        format!("tests/{name}/main.rs")
    }
}

/// The file of every `[[test]]` table, relative to the crate directory.
fn test_table_paths(manifest: &str, targets: &[String]) -> Vec<String> {
    let mut found = Vec::new();
    let mut in_test = false;
    let (mut name, mut path) = (String::new(), String::new());
    // The last line is a made-up header that ends the last table.
    for line in manifest.lines().map(str::trim).chain(["["]) {
        if line.starts_with('[') {
            if in_test {
                found.push(table_path(&name, &path, targets));
            }
            in_test = line == "[[test]]";
            (name, path) = (String::new(), String::new());
        } else if let Some(value) = value_of(line, "name") {
            name = value.to_owned();
        } else if let Some(value) = value_of(line, "path") {
            path = value.trim_start_matches("./").to_owned();
        }
    }
    found
}

/// The files named by the `#[path = "..."]` lines of a Rust file, as written.
fn path_attributes(source: &str) -> Vec<String> {
    let mut found = Vec::new();
    for line in source.lines().map(str::trim) {
        let Some(rest) = line.strip_prefix("#[path") else {
            continue;
        };
        let Some(rest) = rest.trim_start().strip_prefix('=') else {
            continue;
        };
        let Some(rest) = rest.trim_start().strip_prefix('"') else {
            continue;
        };
        found.extend(rest.split('"').next().map(str::to_owned));
    }
    found
}

/// The files the `#[path]` lines of the file at `path` name, relative to the crate directory.
fn included_files(path: &str, source: &str) -> Vec<String> {
    let directory = match path.rsplit_once('/') {
        Some((directory, _)) => directory,
        None => "",
    };
    let files = path_attributes(source);
    files
        .iter()
        .map(|file| format!("{directory}/{file}"))
        .collect()
}

/// The problems of one crate, each line naming a file. `targets` are the test files Cargo would find;
/// `read` gives the text of a file by its path relative to the crate directory, `None` if it is
/// missing.
fn check_crate(
    label: &str,
    manifest: &str,
    targets: &[String],
    read: &dyn Fn(&str) -> Option<String>,
) -> Vec<String> {
    let mut problems = Vec::new();
    let mut declared = BTreeSet::new();
    let mut aggregators = Vec::new();
    for path in test_table_paths(manifest, targets) {
        let Some(source) = read(&path) else {
            problems.push(format!("{label}/{path}: no such [[test]] file"));
            continue;
        };
        declared.insert(path.clone());
        // The aggregator is the `[[test]]` file that declares other test files as modules.
        let files = included_files(&path, &source);
        if !files.iter().any(|file| targets.contains(file)) {
            continue;
        }
        aggregators.push(path.clone());
        for file in files {
            if read(&file).is_none() {
                problems.push(format!("{label}/{path}: no such #[path] file {file}"));
            }
            declared.insert(file);
        }
    }
    if aggregators.len() > 1 {
        let all = aggregators.join(", ");
        problems.push(format!("{label}: several aggregators: {all}"));
    }
    for target in targets {
        if !declared.contains(target) {
            problems.push(format!("{label}/{target}: declared nowhere"));
        }
    }
    problems
}

#[test]
fn every_test_file_of_a_crate_without_autotests_is_declared() {
    let root = workspace_root();
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let mut checked = 0;
    let mut problems = Vec::new();
    for member in member_paths(&manifest) {
        let directory = root.join(&member);
        let text = fs::read_to_string(directory.join("Cargo.toml"))
            .unwrap_or_else(|error| panic!("{member}: {error}"));
        if !autotests_off(&text) {
            continue;
        }
        checked += 1;
        let targets = test_targets(&directory);
        let read = |file: &str| fs::read_to_string(directory.join(file)).ok();
        problems.extend(check_crate(&member, &text, &targets, &read));
    }
    assert!(checked > 0, "no member sets autotests = false");
    assert!(
        problems.is_empty(),
        "with autotests = false a test file that nothing declares never runs:\n{}",
        problems.join("\n")
    );
}

/// `tests/<stem>.rs` for each stem.
fn names(stems: &[&str]) -> Vec<String> {
    stems
        .iter()
        .map(|stem| format!("tests/{stem}.rs"))
        .collect()
}

/// A crate's files as `(path, text)`; the reader finds the text of each, and nothing else.
fn reader<'a>(files: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |file| {
        let found = files.iter().find(|(path, _)| *path == file);
        found.map(|(_, text)| (*text).to_owned())
    }
}

#[test]
fn the_checker_names_each_kind_of_fault() {
    let manifest = "[[test]]\nname = \"integration\"\n\n[[test]]\nname = \"alone\"\n";
    let targets = names(&["alone", "integration", "lost", "merged"]);
    let aggregator = "#[path = \"merged.rs\"]\n#[path = \"gone.rs\"]\n";
    let files = [
        ("tests/integration.rs", aggregator),
        ("tests/alone.rs", ""),
        ("tests/lost.rs", ""),
        ("tests/merged.rs", ""),
    ];
    let problems = check_crate("c", manifest, &targets, &reader(&files));
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems[0].contains("tests/gone.rs"));
    assert!(problems[1].contains("tests/lost.rs"));

    // Declaring the lost file instead of the missing one leaves nothing to report.
    let aggregator = "#[path = \"merged.rs\"]\n#[path = \"lost.rs\"]\n";
    let files = [
        ("tests/integration.rs", aggregator),
        ("tests/alone.rs", ""),
        ("tests/lost.rs", ""),
        ("tests/merged.rs", ""),
    ];
    let problems = check_crate("c", manifest, &targets, &reader(&files));
    assert!(problems.is_empty(), "{problems:?}");

    // A second file that declares test files is a second aggregator.
    let manifest = format!("{manifest}\n[[test]]\nname = \"more\"\n");
    let targets = names(&["alone", "integration", "lost", "merged", "more"]);
    let files = [
        ("tests/integration.rs", aggregator),
        ("tests/more.rs", "#[path = \"alone.rs\"]\n"),
        ("tests/alone.rs", ""),
        ("tests/lost.rs", ""),
        ("tests/merged.rs", ""),
    ];
    let problems = check_crate("c", &manifest, &targets, &reader(&files));
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].contains("several aggregators"));

    // A `[[test]]` path that names a missing file.
    let manifest = "[[test]]\nname = \"ghost\"\npath = \"tests/ghost.rs\"\n";
    let problems = check_crate("c", manifest, &[], &reader(&[]));
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].contains("tests/ghost.rs"));
}

#[test]
fn the_manifest_readers_find_autotests_and_the_test_tables() {
    let off = "[package]\nautotests = false # all files declared\n";
    assert!(autotests_off(off));
    assert!(!autotests_off("[package]\nautotests = true\n"));
    assert!(!autotests_off("[package]\nname = \"x\"\n"));

    let targets = ["tests/a/main.rs", "tests/b.rs"].map(str::to_owned);
    let manifest = "[package]\nname = \"x\"\n[[test]]\nname = \"a\"\n[[test]]\nname = \"b\"\n\
                    [[test]]\nname = \"c\"\npath = \"./tests/c.rs\"\n\
                    [features]\nname = \"not-a-test\"\n";
    let paths = test_table_paths(manifest, &targets);
    assert_eq!(paths, ["tests/a/main.rs", "tests/b.rs", "tests/c.rs"]);

    let source = "// #[path = \"no.rs\"]\n  #[path = \"yes.rs\"]\n#[path=\"also.rs\"]\n";
    assert_eq!(path_attributes(source), ["yes.rs", "also.rs"]);
}
