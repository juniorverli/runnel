//! Guards for the `RNL-*` diagnostic registry (NFR-11). The registry is data under
//! `runnel/core/registry/`. These tests keep it in step with the source, the docs and
//! the generated reference `docs/reference/diagnostics.md`. They use the public API and read
//! files under the workspace root, and never run the code they describe.
//!
//! Regenerate the reference after a registry change with
//! `cargo test -p runnel-core --test diagnostic_registry regenerate_reference -- --ignored`.

use runnel_core::diagnostic_registry::{DiagnosticEntry, lookup, registry, render_reference};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const REFERENCE: &str = "docs/reference/diagnostics.md";
const REGENERATE: &str =
    "cargo test -p runnel-core --test diagnostic_registry regenerate_reference -- --ignored";
/// The shared runtime crate whose diagnostic codes live in `other.tsv` instead of `cli.tsv`.
const SHARED_RUNTIME: &str = "runnel-runtime";

/// Tokens that are prefixes built at run time, not codes. A bare `RNL-` or a prefix followed by
/// a format argument is accepted only when it is listed here.
const FAMILY_PREFIXES: &[&str] = &[
    // `runnel/core/src/product.rs` defines the prefix every code starts with; the places that match
    // a code by it call `product::diagnostic::has_prefix`.
    "RNL-",
    // `runnel/core/src/execution/error.rs` (`retry_class`): every manifest failure is an input
    // failure, whatever its code.
    "RNL-MANIFEST-",
];

/// Codes that appear only inside inline `#[cfg(test)]` modules of scanned files. A ratchet:
/// an entry that no longer appears in scanned source fails `no_stale_entries`.
const INLINE_TEST_ONLY: &[&str] = &[
    // `runnel/mcp/src/tools.rs`: the label test needs a code-shaped value that no list holds, to
    // prove a code that is not listed is counted as one bounded `other` label.
    "RNL-MCP-NEW-CODE",
];

/// Source files that may hold a `$` path literal that is not a diagnostic path.
const DOLLAR_PATH_ALLOWLIST: &[(&str, &str)] = &[(
    "adapters/duckdb/src/lib.rs",
    "builds a DuckDB JSON path (`$.a.b`), which is not a diagnostic path",
)];

/// Codes the docs name but no source prints. Each needs a reason. A code that becomes registered,
/// or that no doc names any more, must leave this list.
/// The reason of every code that only the specification of `runnel repair` names.
const REPAIR_SPECIFIED: &str =
    "specified in docs/reference/repair.md and not implemented; it is registered with the command";

const DOCS_ONLY_ALLOWLIST: &[(&str, &str)] = &[
    ("RNL-ADOPT-FILE-CHANGED", REPAIR_SPECIFIED),
    ("RNL-ADOPT-FORMAT-UNSUPPORTED", REPAIR_SPECIFIED),
    ("RNL-ADOPT-IDENTITY-MISMATCH", REPAIR_SPECIFIED),
    ("RNL-ADOPT-LOCATION-INVALID", REPAIR_SPECIFIED),
    ("RNL-ADOPT-PARTITION-MISMATCH", REPAIR_SPECIFIED),
    ("RNL-ADOPT-RAW-ID-INVALID", REPAIR_SPECIFIED),
    ("RNL-ADOPT-SCHEMA-MISMATCH", REPAIR_SPECIFIED),
];

// Rows whose summary is still `TODO`, per file. Each change that writes summaries lowers one of
// these. A higher count means a new unwritten row.

// core-1.tsv
const TODO_LIMIT_CORE_1: usize = 0;

// core-2.tsv
const TODO_LIMIT_CORE_2: usize = 0;

// cli.tsv
const TODO_LIMIT_CLI: usize = 0;

// other.tsv
const TODO_LIMIT_OTHER: usize = 0;

// Rows whose action is still empty, per file. A row with no action prints no hint in a text error
// and none in the JSON `hint`, so every code names its next step. Each change that writes actions
// lowers one of these; a higher count means a new code with no next step.

// core-1.tsv
const EMPTY_ACTION_LIMIT_CORE_1: usize = 0;

// core-2.tsv
const EMPTY_ACTION_LIMIT_CORE_2: usize = 0;

// cli.tsv
const EMPTY_ACTION_LIMIT_CLI: usize = 0;

// other.tsv
const EMPTY_ACTION_LIMIT_OTHER: usize = 0;

// ops.tsv
const EMPTY_ACTION_LIMIT_OPS: usize = 0;

// enrich/engine/registry/diagnostics.tsv
const EMPTY_ACTION_LIMIT_ENRICH: usize = 0;

/// The header line every registry file starts with.
const HEADER: &str = "code\tfamily\tcrate\tsummary\taction";

/// The longest `summary` or `action`, in characters.
const MAX_TEXT_CHARS: usize = 160;

const RUNNEL_ENRICH_REGISTRY: &str = "../../../enrich/engine/registry/diagnostics.tsv";
const REGISTRY_FILES: [&str; 6] = [
    "core-1.tsv",
    "core-2.tsv",
    "cli.tsv",
    "other.tsv",
    "ops.tsv",
    RUNNEL_ENRICH_REGISTRY,
];

#[derive(Debug, PartialEq, Eq)]
enum Token {
    Code(String),
    Prefix(String),
    /// An identifier that starts as a code and holds a lowercase letter or an underscore, such as
    /// `RNL-EXECUTION-Http`. No code is spelled that way.
    Mixed(String),
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn is_upper_or_digit(byte: u8) -> bool {
    byte.is_ascii_uppercase() || byte.is_ascii_digit()
}

/// The `RNL-` tokens of `text`. A code is `RNL-`, then two or more groups of uppercase letters
/// and digits joined by `-`, and it stops at the first other character. A group run followed by
/// `-` and no group is a prefix, as is a bare `RNL-`. A code followed by a lowercase letter or an
/// underscore is a mixed-case identifier such as `RNL-EXECUTION-Http`: not a code, and reported
/// as [`Token::Mixed`] so a source that spells one fails.
fn tokens(text: &str) -> Vec<Token> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut from = 0;
    while let Some(offset) = text[from..].find("RNL-") {
        let start = from + offset;
        let mut at = start + 4;
        let mut groups: Vec<&str> = Vec::new();
        loop {
            let begin = at;
            while at < bytes.len() && is_upper_or_digit(bytes[at]) {
                at += 1;
            }
            if at == begin {
                break;
            }
            groups.push(&text[begin..at]);
            if at + 1 < bytes.len() && bytes[at] == b'-' && is_upper_or_digit(bytes[at + 1]) {
                at += 1;
            } else {
                break;
            }
        }
        let dash_then_other = at < bytes.len()
            && bytes[at] == b'-'
            && !(at + 1 < bytes.len() && is_upper_or_digit(bytes[at + 1]));
        // A lowercase letter or an underscore right after the groups, or after their dash.
        let mixed_at = if dash_then_other { at + 1 } else { at };
        let next_is_mixed = bytes
            .get(mixed_at)
            .is_some_and(|byte| byte.is_ascii_lowercase() || *byte == b'_');
        if groups.is_empty() {
            out.push(Token::Prefix("RNL-".to_owned()));
        } else if next_is_mixed {
            let end = text[at..]
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
                .map_or(text.len(), |offset| at + offset);
            out.push(Token::Mixed(text[start..end].to_owned()));
        } else if dash_then_other {
            out.push(Token::Prefix(format!("RNL-{}-", groups.join("-"))));
        } else if groups.len() >= 2 {
            out.push(Token::Code(format!("RNL-{}", groups.join("-"))));
        }
        from = at.max(start + 4);
    }
    out
}

fn collect_files(dir: &Path, extension: &str, out: &mut Vec<PathBuf>, skip_dirs: &[&str]) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries {
        let path = entry.expect("readable directory entry").path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if path.is_dir() {
            if !skip_dirs.contains(&name) {
                collect_files(&path, extension, out, skip_dirs);
            }
        } else if path.extension().is_some_and(|e| e == extension) {
            out.push(path);
        }
    }
}

/// Crate and tool directories in the workspace, including crates grouped by provider.
fn crate_directories(root: &Path) -> impl Iterator<Item = PathBuf> + '_ {
    let areas = [
        "runnel",
        "transform",
        "enrich",
        "common",
        "sources",
        "destinations",
        "adapters",
        "dev/tools",
    ];
    areas
        .into_iter()
        .map(|area| root.join(area))
        .chain(child_directories(&root.join("providers")))
        .flat_map(|area| child_directories(&area))
}

fn child_directories(dir: &Path) -> impl Iterator<Item = PathBuf> + use<> {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .map(|entry| entry.expect("readable directory entry").path())
        .filter(|path| path.is_dir())
}

fn known_crate(name: &str) -> bool {
    crate_directories(&root())
        .filter_map(|dir| fs::read_to_string(dir.join("Cargo.toml")).ok())
        .any(|manifest| {
            manifest
                .lines()
                .any(|line| line.trim() == format!("name = \"{name}\""))
        })
}

fn scanned_sources() -> Vec<(String, String)> {
    let root = root();
    let mut files = Vec::new();
    for member in crate_directories(&root) {
        let mut found = Vec::new();
        collect_files(
            &member.join("src"),
            "rs",
            &mut found,
            &["tests", "fixtures"],
        );
        files.extend(found.into_iter().filter(|path| {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            name != "tests.rs" && !name.ends_with("_tests.rs")
        }));
    }
    files.sort();
    assert!(
        !files.is_empty(),
        "no source files found under {}",
        root.display()
    );
    files
        .into_iter()
        .map(|path| {
            let text = fs::read_to_string(&path).expect("readable source file");
            let relative = path
                .strip_prefix(&root)
                .unwrap_or(&path)
                .display()
                .to_string();
            (relative, text)
        })
        .collect()
}

fn doc_sources() -> Vec<(String, String)> {
    let root = root();
    let mut files = Vec::new();
    collect_files(&root.join("docs"), "md", &mut files, &[]);
    files.push(root.join("README.md"));
    files.sort();
    files
        .into_iter()
        .map(|path| {
            let text = fs::read_to_string(&path).expect("readable doc file");
            let relative = path
                .strip_prefix(&root)
                .unwrap_or(&path)
                .display()
                .to_string();
            (relative, text)
        })
        .collect()
}

fn registered_codes() -> BTreeSet<&'static str> {
    registry().iter().map(|entry| entry.code.as_str()).collect()
}

/// Codes found in `text` as literal tokens, in order.
fn code_tokens(text: &str) -> Vec<String> {
    tokens(text)
        .into_iter()
        .filter_map(|token| match token {
            Token::Code(code) => Some(code),
            Token::Prefix(_) | Token::Mixed(_) => None,
        })
        .collect()
}

fn describe(map: &BTreeMap<String, BTreeSet<String>>) -> String {
    map.iter()
        .map(|(key, files)| {
            let files: Vec<&str> = files.iter().map(String::as_str).collect();
            format!("  {key}: {}", files.join(", "))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// One row of a registry file, as the test reads it from disk.
struct Row {
    file: &'static str,
    line: usize,
    fields: Vec<String>,
}

fn read_registry_file(name: &'static str) -> Vec<Row> {
    let path = root().join("runnel/core/registry").join(name);
    let text =
        fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    text.lines()
        .enumerate()
        .filter(|(_, line)| !line.is_empty() && !line.starts_with('#') && *line != HEADER)
        .map(|(index, line)| Row {
            file: name,
            line: index + 1,
            fields: line.split('\t').map(str::to_owned).collect(),
        })
        .collect()
}

#[test]
fn token_rules_match_the_registry_format() {
    assert_eq!(
        tokens("RNL-PROTOCOL-CONFIG-INVALID"),
        vec![Token::Code("RNL-PROTOCOL-CONFIG-INVALID".to_owned())]
    );
    assert_eq!(
        tokens("RNL-EXECUTION-Http: detail"),
        vec![Token::Mixed("RNL-EXECUTION-Http".to_owned())]
    );
    assert_eq!(
        tokens("RNL-COMMIT-HistoryRead-Cancelled"),
        vec![Token::Mixed("RNL-COMMIT-HistoryRead-Cancelled".to_owned())]
    );
    assert_eq!(
        tokens("\"RNL-MANIFEST-UNSUPPORTED_COMPONENT\""),
        vec![Token::Mixed(
            "RNL-MANIFEST-UNSUPPORTED_COMPONENT".to_owned()
        )]
    );
    assert_eq!(
        tokens("format!(\"RNL-EXECUTION-{:?}\", x)"),
        vec![Token::Prefix("RNL-EXECUTION-".to_owned())]
    );
    assert_eq!(
        tokens("starts_with(\"RNL-\")"),
        vec![Token::Prefix("RNL-".to_owned())]
    );
    assert_eq!(tokens("RNL-TEST"), Vec::<Token>::new());
}

#[test]
fn every_code_in_source_is_registered() {
    let registered = registered_codes();
    let mut missing: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut unknown_prefixes: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut mixed: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (file, text) in scanned_sources() {
        for token in tokens(&text) {
            match token {
                Token::Mixed(identifier) => {
                    mixed.entry(identifier).or_default().insert(file.clone());
                }
                Token::Code(code) => {
                    if !registered.contains(code.as_str())
                        && !INLINE_TEST_ONLY.contains(&code.as_str())
                    {
                        missing.entry(code).or_default().insert(file.clone());
                    }
                }
                Token::Prefix(prefix) => {
                    if !FAMILY_PREFIXES.contains(&prefix.as_str()) {
                        unknown_prefixes
                            .entry(prefix)
                            .or_default()
                            .insert(file.clone());
                    }
                }
            }
        }
    }
    assert!(
        missing.is_empty() && unknown_prefixes.is_empty() && mixed.is_empty(),
        "RNL codes used in source but not in runnel/core/registry/*.tsv \
         (add a row, or list an inline-test-only code in INLINE_TEST_ONLY):\n{}\n\
         Prefixes not in FAMILY_PREFIXES (a code is a literal, never built at run time):\n{}\n\
         Codes not in upper case with `-` between words:\n{}",
        describe(&missing),
        describe(&unknown_prefixes),
        describe(&mixed)
    );
}

/// Every code a source can emit is one `runnel explain` knows: `explain` answers from `lookup`.
#[test]
fn every_code_in_source_has_an_explanation() {
    for (file, text) in scanned_sources() {
        for code in code_tokens(&text) {
            if INLINE_TEST_ONLY.contains(&code.as_str()) {
                continue;
            }
            let entry = lookup(&code).unwrap_or_else(|| panic!("{file}: {code} has no row"));
            assert!(
                !entry.summary.is_empty() && entry.summary != "TODO",
                "{code} has no summary for `runnel explain`"
            );
        }
    }
}

/// The two error types that print one code per variant. Each code is a literal in its `code`
/// function, so the scan above sees it; this pins the spellings the glossary names.
#[test]
fn error_types_print_registered_upper_case_codes() {
    use runnel_core::commit::CommitError;
    use runnel_core::execution::ExecutionError;
    for (printed, code) in [
        (ExecutionError::Http.to_string(), "RNL-SOURCE-HTTP"),
        (ExecutionError::Budget.to_string(), "RNL-RUN-BUDGET"),
        (ExecutionError::Sink.to_string(), "RNL-EXECUTION-SINK"),
        (
            ExecutionError::OAuthTokenEndpoint.to_string(),
            "RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT",
        ),
        (
            CommitError::CursorIdentityMismatch.to_string(),
            "RNL-STATE-IDENTITY-MISMATCH",
        ),
        (
            CommitError::StoreFailure.to_string(),
            "RNL-COMMIT-STORE-FAILURE",
        ),
    ] {
        assert_eq!(printed, code);
        assert!(lookup(code).is_some(), "{code} is not registered");
    }
}

/// One spelling of a diagnostic path: a JSON Pointer (RFC 6901), `/a/b`, with the empty pointer
/// for the whole document. No source builds a path that starts with `$`.
#[test]
fn diagnostic_paths_are_json_pointers() {
    let mut offenders: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (file, text) in scanned_sources() {
        if DOLLAR_PATH_ALLOWLIST.iter().any(|(path, _)| *path == file) {
            continue;
        }
        for (number, line) in text.lines().enumerate() {
            let code = line.split("//").next().unwrap_or_default();
            if ["\"$\"", "\"$/", "\"${}", "\"${path}", "at $/"]
                .iter()
                .any(|spelling| code.contains(spelling))
            {
                offenders
                    .entry(file.clone())
                    .or_default()
                    .insert((number + 1).to_string());
            }
        }
    }
    for (path, _) in DOLLAR_PATH_ALLOWLIST {
        assert!(
            root().join(path).is_file(),
            "{path} is gone; remove it from DOLLAR_PATH_ALLOWLIST"
        );
    }
    assert!(
        offenders.is_empty(),
        "sources that spell a diagnostic path with `$` (file: lines):\n{}",
        describe(&offenders)
    );

    use runnel_core::{ValidationFailure, diagnostic};
    let failure = ValidationFailure(vec![
        diagnostic("RNL-DOCUMENT-MALFORMED", "pipeline", "", "Whole document."),
        diagnostic("RNL-DOCUMENT-UNKNOWN-FIELD", "source", "/a/b", "One field."),
    ]);
    assert_eq!(
        failure.to_string(),
        "RNL-DOCUMENT-MALFORMED [pipeline] Whole document.\n\
         RNL-DOCUMENT-UNKNOWN-FIELD [source] One field. at /a/b\n"
    );
}

#[test]
fn no_stale_entries() {
    let mut in_source: BTreeSet<String> = BTreeSet::new();
    for (_, text) in scanned_sources() {
        in_source.extend(code_tokens(&text));
    }
    let stale: Vec<&str> = registry()
        .iter()
        .map(|entry| entry.code.as_str())
        .filter(|code| code.starts_with("RNL-") && !in_source.contains(*code))
        .collect();
    let stale_inline: Vec<&str> = INLINE_TEST_ONLY
        .iter()
        .copied()
        .filter(|code| !in_source.contains(*code))
        .collect();
    assert!(
        stale.is_empty() && stale_inline.is_empty(),
        "registry rows no source emits: {stale:?}; INLINE_TEST_ONLY entries no source has: {stale_inline:?}"
    );
}

#[test]
fn registry_is_well_formed() {
    let rows = registry();
    assert!(!rows.is_empty(), "the registry is empty");
    let mut problems = Vec::new();
    let mut from_files: Vec<DiagnosticEntry> = Vec::new();
    for name in REGISTRY_FILES {
        for row in read_registry_file(name) {
            let location = format!("{}:{}", row.file, row.line);
            if row.fields.len() != 5 {
                problems.push(format!(
                    "{location}: expected 5 fields, found {}",
                    row.fields.len()
                ));
                continue;
            }
            let [code, family, krate, summary, action] = &row.fields[..] else {
                unreachable!("five fields checked above")
            };
            if name == "ops.tsv" {
                if !code
                    .split('_')
                    .all(|group| !group.is_empty() && group.bytes().all(|b| b.is_ascii_lowercase()))
                    || family.is_empty()
                {
                    problems.push(format!("{location}: invalid ops code or family"));
                }
            } else {
                let groups: Vec<&str> = code.split('-').collect();
                let prefix = if name == RUNNEL_ENRICH_REGISTRY {
                    "ENR"
                } else {
                    "RNL"
                };
                let well_formed_code = groups.len() >= 3
                    && groups[0] == prefix
                    && groups[1..].iter().all(|group| {
                        !group.is_empty() && group.bytes().all(|b| b.is_ascii_alphanumeric())
                    });
                if !well_formed_code {
                    problems.push(format!("{location}: `{code}` is not a {prefix} code"));
                }
                if family.as_str()
                    != groups
                        .get(1)
                        .map_or(String::new(), |g| g.to_ascii_lowercase())
                {
                    problems.push(format!(
                        "{location}: family `{family}` does not match `{code}`"
                    ));
                }
            }
            let expected_crate = match row.file {
                "core-1.tsv" | "core-2.tsv" => Some("runnel-core"),
                "cli.tsv" => Some("runnel-cli"),
                "ops.tsv" => Some("runnel-ops"),
                _ => None,
            };
            match expected_crate {
                Some(expected) if krate != expected => {
                    problems.push(format!(
                        "{location}: crate must be `{expected}`, found `{krate}`"
                    ));
                }
                None if krate == "runnel-core" || krate == "runnel-cli" => {
                    problems.push(format!("{location}: `{krate}` belongs in its own file"));
                }
                None if !known_crate(krate) => {
                    problems.push(format!("{location}: no crate or tool directory `{krate}`"));
                }
                _ => {}
            }
            if summary.is_empty() {
                problems.push(format!("{location}: summary is empty"));
            }
            for (label, text) in [("summary", summary), ("action", action)] {
                if text.chars().count() > MAX_TEXT_CHARS {
                    problems.push(format!(
                        "{location}: {label} is longer than {MAX_TEXT_CHARS} characters"
                    ));
                }
                if text.contains(['|', '\r', '\n']) {
                    problems.push(format!("{location}: {label} contains `|` or a line break"));
                }
            }
            from_files.push(DiagnosticEntry {
                code: code.clone(),
                family: family.clone(),
                krate: krate.clone(),
                summary: summary.clone(),
                action: action.clone(),
            });
        }
    }
    from_files.sort_by(|left, right| left.code.cmp(&right.code));
    for pair in from_files.windows(2) {
        if pair[0].code == pair[1].code {
            problems.push(format!("{} is registered twice", pair[0].code));
        }
    }
    assert!(
        problems.is_empty(),
        "registry rows are malformed:\n  {}",
        problems.join("\n  ")
    );
    assert_eq!(
        rows,
        from_files.as_slice(),
        "registry() does not match the rows of the registry files"
    );
    for entry in rows {
        assert_eq!(
            lookup(&entry.code),
            Some(entry),
            "lookup misses {}",
            entry.code
        );
    }
    assert!(
        root().join("common/runtime").join("Cargo.toml").is_file(),
        "missing {SHARED_RUNTIME} crate"
    );
    for shared_code in [
        "RNL-LOG-LEVEL-INVALID",
        "RNL-SECRET-BACKEND-UNAVAILABLE",
        "RNL-SECRET-WRITER-UNAVAILABLE",
    ] {
        assert_eq!(
            lookup(shared_code).map(|entry| entry.krate.as_str()),
            Some(SHARED_RUNTIME),
            "{shared_code} must be owned by {SHARED_RUNTIME}"
        );
    }
}

#[test]
fn unwritten_summaries_ratchet() {
    let limits = [
        ("core-1.tsv", TODO_LIMIT_CORE_1),
        ("core-2.tsv", TODO_LIMIT_CORE_2),
        ("cli.tsv", TODO_LIMIT_CLI),
        ("other.tsv", TODO_LIMIT_OTHER),
    ];
    let mut problems = Vec::new();
    for (name, limit) in limits {
        let todo = read_registry_file(name)
            .iter()
            .filter(|row| row.fields.get(3).is_some_and(|summary| summary == "TODO"))
            .count();
        if todo > limit {
            problems.push(format!(
                "{name}: {todo} rows say TODO but the limit is {limit}; write the new summary, do not raise the limit"
            ));
        } else if todo < limit {
            problems.push(format!(
                "{name}: {todo} rows say TODO; lower its limit from {limit} to {todo}"
            ));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn unwritten_actions_ratchet() {
    let limits = [
        ("core-1.tsv", EMPTY_ACTION_LIMIT_CORE_1),
        ("core-2.tsv", EMPTY_ACTION_LIMIT_CORE_2),
        ("cli.tsv", EMPTY_ACTION_LIMIT_CLI),
        ("other.tsv", EMPTY_ACTION_LIMIT_OTHER),
        ("ops.tsv", EMPTY_ACTION_LIMIT_OPS),
        (RUNNEL_ENRICH_REGISTRY, EMPTY_ACTION_LIMIT_ENRICH),
    ];
    let mut problems = Vec::new();
    for (name, limit) in limits {
        let empty: Vec<String> = read_registry_file(name)
            .iter()
            .filter(|row| {
                row.fields
                    .get(4)
                    .is_some_and(|action| action.trim().is_empty())
            })
            .map(|row| row.fields[0].clone())
            .collect();
        if empty.len() > limit {
            problems.push(format!(
                "{name}: {} rows have no action but the limit is {limit}; write the next step of {empty:?}, do not raise the limit",
                empty.len()
            ));
        } else if empty.len() < limit {
            problems.push(format!(
                "{name}: {} rows have no action; lower its limit from {limit} to {}",
                empty.len(),
                empty.len()
            ));
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[test]
fn reference_is_current() {
    let expected = render_reference();
    let actual = fs::read_to_string(root().join(REFERENCE)).unwrap_or_default();
    assert!(
        actual == expected,
        "{REFERENCE} is not the current reference; regenerate it with `{REGENERATE}`"
    );
}

#[test]
#[ignore = "writes docs/reference/diagnostics.md from the registry; run after a registry change"]
fn regenerate_reference() {
    let path = root().join(REFERENCE);
    fs::create_dir_all(path.parent().expect("reference has a parent directory"))
        .expect("create docs/reference");
    fs::write(&path, render_reference()).expect("write the reference");
}

#[test]
fn codes_in_docs_are_registered() {
    let registered = registered_codes();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut unregistered: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (file, text) in doc_sources() {
        for code in code_tokens(&text) {
            if !registered.contains(code.as_str())
                && !DOCS_ONLY_ALLOWLIST
                    .iter()
                    .any(|(allowed, _)| *allowed == code)
            {
                unregistered
                    .entry(code.clone())
                    .or_default()
                    .insert(file.clone());
            }
            seen.insert(code);
        }
    }
    let stale: Vec<&str> = DOCS_ONLY_ALLOWLIST
        .iter()
        .map(|(code, _)| *code)
        .filter(|code| registered.contains(code) || !seen.contains(*code))
        .collect();
    assert!(
        unregistered.is_empty() && stale.is_empty(),
        "codes in docs but not registered (add a row or a DOCS_ONLY_ALLOWLIST reason):\n{}\nstale DOCS_ONLY_ALLOWLIST entries: {stale:?}",
        describe(&unregistered)
    );
}

#[test]
fn json_diagnostics_include_registry_actions_when_available() {
    use runnel_core::diagnostic;
    use runnel_core::diagnostic_registry::with_hint;
    use serde_json::{json, to_value};

    let code = "RNL-COMMAND-MOVED";
    let diagnostic = diagnostic(code, "pipeline", "/path", "Moved");
    let value = to_value(&diagnostic).unwrap();
    assert_eq!(value["hint"], lookup(code).unwrap().action.as_str());
    assert_eq!(value["message"], "Moved");
    assert!(value.get("http_error").is_none());

    for code in ["gc_scope_invalid", "ENR-ANALYSIS-AUTOMATIC-DUPLICATE"] {
        let value = with_hint(json!({"code": code, "message": "detail"}));
        assert_eq!(value["hint"], lookup(code).unwrap().action.as_str());
        assert_eq!(value["message"], "detail");
    }
    let unknown = json!({"code": "unknown"});
    assert_eq!(with_hint(unknown.clone()), unknown);
}

#[test]
fn a_text_error_shows_the_registry_action_and_the_explain_command() {
    use runnel_core::{
        Diagnostic, ValidationFailure, diagnostic, diagnostic_explain_line, diagnostic_hint_lines,
    };

    let code = "RNL-FILE-READ";
    let action = lookup(code).expect("registered").action.as_str();
    assert!(!action.is_empty());
    let explain = format!("Run `runnel explain {code}` for what this code means.");

    // One line of a failure: the code line is as it was, and the action and the command follow it.
    let failure = ValidationFailure(vec![diagnostic(
        code,
        "pipeline",
        "",
        "Document file could not be read.",
    )]);
    assert_eq!(
        failure.to_string(),
        "RNL-FILE-READ [pipeline] Document file could not be read.\n",
        "the Display text is the text of every other form and does not change"
    );
    assert_eq!(
        failure.stderr_text(),
        format!(
            "RNL-FILE-READ [pipeline] Document file could not be read.\n  Action: {action}\n{explain}\n"
        )
    );
    // The JSON form of the diagnostics is the one it was: no text line enters it.
    let json = serde_json::to_string(&failure.0).unwrap();
    assert!(
        !json.contains("explain") && !json.contains("Action:"),
        "{json}"
    );

    // A code twice has one action; two codes have the placeholder line.
    let twice = ValidationFailure(vec![
        diagnostic(code, "pipeline", "/a", "Document file could not be read."),
        diagnostic(code, "pipeline", "/b", "Document file could not be read."),
    ]);
    assert_eq!(twice.stderr_text().matches("  Action: ").count(), 1);
    assert!(twice.stderr_text().ends_with(&format!("{explain}\n")));
    let other = "RNL-CLI-PIPELINE-REQUIRED";
    let both = ValidationFailure(vec![
        diagnostic(code, "pipeline", "", "Document file could not be read."),
        diagnostic(other, "pipeline", "", "Provide --pipeline."),
    ]);
    let text = both.stderr_text();
    assert_eq!(text.matches("  Action: ").count(), 2, "{text}");
    assert!(
        text.ends_with("Run `runnel explain <code>` for what a code above means.\n"),
        "{text}"
    );

    // A code that is not registered gets nothing added, so `explain` is never offered for it.
    let unknown: Diagnostic = diagnostic("RNL-NO-SUCH-CODE", "pipeline", "", "m");
    let unregistered = ValidationFailure(vec![unknown]);
    assert_eq!(unregistered.stderr_text(), unregistered.to_string());
    assert!(diagnostic_hint_lines("RNL-NO-SUCH-CODE").is_empty());
    assert_eq!(diagnostic_explain_line(&["RNL-NO-SUCH-CODE"]), None);

    // A one-line failure gets the same two lines under its code.
    assert_eq!(
        diagnostic_hint_lines(code),
        [format!("Action: {action}"), explain]
    );
}

#[test]
fn a_text_that_is_already_rendered_gets_the_action_of_the_code_each_line_starts_with() {
    use runnel_core::diagnostic_stderr_text_of_lines;

    let code = "RNL-FILE-READ";
    let action = lookup(code).expect("registered").action.as_str();
    let line = "RNL-FILE-READ [pipeline] Document file could not be read.";
    assert_eq!(
        diagnostic_stderr_text_of_lines(line),
        format!(
            "{line}\n  Action: {action}\nRun `runnel explain {code}` for what this code means.\n"
        )
    );
    // A colon after the code is not part of it, and a text with no registered code is unchanged.
    let colon = diagnostic_stderr_text_of_lines("RNL-FILE-READ: detail");
    assert!(colon.contains("  Action: "), "{colon}");
    assert_eq!(
        diagnostic_stderr_text_of_lines("Unable to read the file."),
        "Unable to read the file.\n"
    );
}
