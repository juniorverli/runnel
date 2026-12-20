//! The documentation index guard. `docs/README.md` links every Markdown page under `docs/` by
//! one link, no more and no fewer, so a new page cannot stay unlinked and an index cannot go on
//! naming a page that was renamed or removed.
//!
//! Two folders have an index of their own, because each holds one page for each source type or
//! destination type: `docs/reference/sources/` and `docs/reference/destinations/`. `docs/README.md`
//! links the `README.md` of each, and must not link the pages beside it; that `README.md` links
//! each page of its folder by one link. A link counts when it is written as `[text](target)`
//! outside a fenced code block; a `#fragment` is ignored, and a target outside `docs/` or with a
//! scheme (a URL) is not a page of the index.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// The folders whose pages are listed by their own `README.md`, relative to `docs/`.
const DELEGATED: [&str; 2] = ["reference/sources", "reference/destinations"];

fn docs_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs")
}

/// Every `.md` file under `directory`, as a path relative to `root` with `/` separators.
fn collect_pages(root: &Path, directory: &Path, found: &mut Vec<String>) {
    let entries = fs::read_dir(directory)
        .unwrap_or_else(|error| panic!("cannot list {}: {error}", directory.display()));
    for entry in entries {
        let path = entry.expect("directory entry").path();
        if path.is_dir() {
            collect_pages(root, &path, found);
        } else if path.extension().is_some_and(|extension| extension == "md") {
            let relative = path.strip_prefix(root).expect("a page under docs/");
            let names: Vec<String> = relative
                .components()
                .map(|part| part.as_os_str().to_string_lossy().into_owned())
                .collect();
            found.push(names.join("/"));
        }
    }
}

fn all_pages() -> Vec<String> {
    let root = docs_root();
    let mut found = Vec::new();
    collect_pages(&root, &root, &mut found);
    found.sort();
    found
}

/// The targets of the Markdown links `[text](target)` in `text`, outside fenced code blocks.
fn link_targets(text: &str) -> Vec<String> {
    let mut targets = Vec::new();
    let mut fenced = false;
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
            continue;
        }
        if fenced {
            continue;
        }
        let mut rest = line;
        while let Some(start) = rest.find("](") {
            let after = &rest[start + 2..];
            let Some(end) = after.find(')') else {
                break;
            };
            targets.push(after[..end].to_owned());
            rest = &after[end + 1..];
        }
    }
    targets
}

fn has_scheme(target: &str) -> bool {
    target.split_once(':').is_some_and(|(scheme, _)| {
        !scheme.is_empty()
            && scheme
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
    })
}

/// The page, relative to `docs/`, that `target` names when it is written in the page of
/// `directory` (also relative to `docs/`; empty for `docs/` itself). `None` for an anchor, a URL, a
/// target that leaves `docs/` and a target that is not a Markdown file.
fn page_of(directory: &str, target: &str) -> Option<String> {
    let file = target.split('#').next().unwrap_or_default();
    if file.is_empty() || has_scheme(file) {
        return None;
    }
    let mut parts: Vec<&str> = directory
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    for part in file.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            name => parts.push(name),
        }
    }
    let page = parts.join("/");
    page.ends_with(".md").then_some(page)
}

/// How many times each page of `docs/` is linked from the page `text` of `directory`.
fn link_counts(directory: &str, text: &str) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for target in link_targets(text) {
        if let Some(page) = page_of(directory, &target) {
            *counts.entry(page).or_insert(0) += 1;
        }
    }
    counts
}

/// What is wrong with an index page: a page in `required` whose link count is not one, a link
/// to a page that does not exist, and, with `forbid_others`, a link to an existing page that is
/// not in `required`.
fn index_problems(
    directory: &str,
    text: &str,
    required: &[String],
    existing: &[String],
    forbid_others: bool,
) -> Vec<String> {
    let counts = link_counts(directory, text);
    let mut problems = Vec::new();
    for page in required {
        let times = counts.get(page).copied().unwrap_or(0);
        if times != 1 {
            problems.push(format!("{page} is linked {times} times, not once"));
        }
    }
    for page in counts.keys() {
        if !existing.contains(page) {
            problems.push(format!("links {page}, which does not exist"));
        } else if forbid_others && !required.contains(page) {
            problems.push(format!("links {page}, which this index must not link"));
        }
    }
    problems
}

fn is_delegated_page(page: &str) -> bool {
    DELEGATED.iter().any(|directory| {
        page.strip_prefix(directory)
            .and_then(|rest| rest.strip_prefix('/'))
            .is_some_and(|name| name != "README.md")
    })
}

#[test]
fn docs_readme_links_every_page_under_docs_by_one_link() {
    let existing = all_pages();
    assert!(
        existing.len() >= 100,
        "found only {} pages under docs/",
        existing.len()
    );
    let required: Vec<String> = existing
        .iter()
        .filter(|page| page.as_str() != "README.md" && !is_delegated_page(page))
        .cloned()
        .collect();
    let text = fs::read_to_string(docs_root().join("README.md")).expect("docs/README.md");
    let problems = index_problems("", &text, &required, &existing, true);
    assert!(
        problems.is_empty(),
        "docs/README.md must link every page under docs/ by one link, and link nothing else \
         under docs/ (the pages of the source and destination types are listed by their own \
         README.md):\n{}",
        problems.join("\n")
    );
}

#[test]
fn each_type_index_links_the_pages_of_its_folder_by_one_link() {
    let existing = all_pages();
    for directory in DELEGATED {
        let prefix = format!("{directory}/");
        let required: Vec<String> = existing
            .iter()
            .filter(|page| {
                page.strip_prefix(&prefix)
                    .is_some_and(|name| !name.contains('/') && name != "README.md")
            })
            .cloned()
            .collect();
        assert!(
            required.len() >= 8,
            "found only {} pages under docs/{directory}/",
            required.len()
        );
        let text = fs::read_to_string(docs_root().join(directory).join("README.md"))
            .unwrap_or_else(|error| panic!("docs/{directory}/README.md: {error}"));
        let problems = index_problems(directory, &text, &required, &existing, false);
        assert!(
            problems.is_empty(),
            "docs/{directory}/README.md must link each page of its folder by one link:\n{}",
            problems.join("\n")
        );
    }
}

#[test]
fn the_checker_reports_a_missing_a_repeated_and_a_dead_link() {
    let existing: Vec<String> = ["README.md", "a.md", "b.md", "c.md", "e.md"]
        .iter()
        .map(|page| (*page).to_owned())
        .collect();
    let required: Vec<String> = ["a.md", "b.md", "c.md"]
        .iter()
        .map(|page| (*page).to_owned())
        .collect();
    let text = "[a](a.md) and [a again](a.md#part) and [d](d.md) and [e](e.md)\n\
                ```\n[c](c.md)\n```\n\
                [outside](../CHANGELOG.md) [url](https://example.com/b.md) [anchor](#top)\n";
    let problems = index_problems("", text, &required, &existing, true);
    assert_eq!(
        problems,
        vec![
            "a.md is linked 2 times, not once".to_owned(),
            "b.md is linked 0 times, not once".to_owned(),
            "c.md is linked 0 times, not once".to_owned(),
            "links d.md, which does not exist".to_owned(),
            "links e.md, which this index must not link".to_owned(),
        ]
    );
    let lenient = index_problems("", text, &required, &existing, false);
    assert_eq!(lenient.len(), 4);
}

#[test]
fn a_link_is_read_against_the_folder_of_its_page() {
    assert_eq!(
        page_of("reference/sources", "../glossary.md#term"),
        Some("reference/glossary.md".to_owned())
    );
    assert_eq!(
        page_of("reference/sources", "api.md"),
        Some("reference/sources/api.md".to_owned())
    );
    assert_eq!(page_of("reference/sources", "../../../README.md"), None);
    assert_eq!(page_of("", "../CHANGELOG.md"), None);
    assert_eq!(page_of("", "operations/"), None);
    assert_eq!(page_of("", "https://example.com/a.md"), None);
}
