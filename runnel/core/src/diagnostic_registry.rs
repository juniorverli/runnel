//! The diagnostic registry: one row per code, read from the TSV files under
//! `runnel/core/registry/`. The guard tests in `tests/diagnostic_registry.rs` keep
//! the rows in step with the code base, and `render_reference` produces the published
//! reference page `docs/reference/diagnostics.md`.
//!
//! Each row is `code`, `family`, `crate`, `summary`, `action`, separated by tabs. Lines that
//! start with `#` and blank lines are skipped. For prefixed codes, the family is the second
//! token, lower-cased. Ops codes use their operation or subsystem as the family.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::OnceLock;

/// The header line every registry file starts with.
const HEADER: &str = "code\tfamily\tcrate\tsummary\taction";

/// One registered diagnostic code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiagnosticEntry {
    pub code: String,
    pub family: String,
    pub krate: String,
    pub summary: String,
    pub action: String,
}

const SOURCES: [(&str, &str); 6] = [
    ("core-1.tsv", include_str!("../registry/core-1.tsv")),
    ("core-2.tsv", include_str!("../registry/core-2.tsv")),
    ("cli.tsv", include_str!("../registry/cli.tsv")),
    ("other.tsv", include_str!("../registry/other.tsv")),
    ("ops.tsv", include_str!("../registry/ops.tsv")),
    (
        "enrich/engine/registry/diagnostics.tsv",
        include_str!("../../../enrich/engine/registry/diagnostics.tsv"),
    ),
];

static REGISTRY: OnceLock<Vec<DiagnosticEntry>> = OnceLock::new();

/// Every registered code, sorted by code. Parsed once; a malformed row panics with its line.
pub fn registry() -> &'static [DiagnosticEntry] {
    REGISTRY.get_or_init(|| {
        let mut entries = Vec::new();
        for (name, text) in SOURCES {
            for (index, line) in text.lines().enumerate() {
                if line.is_empty() || line.starts_with('#') || line == HEADER {
                    continue;
                }
                entries.push(parse_row(name, index + 1, line));
            }
        }
        entries.sort_by(|left, right| left.code.cmp(&right.code));
        entries
    })
}

/// The row for `code`, if one is registered.
pub fn lookup(code: &str) -> Option<&'static DiagnosticEntry> {
    let entries = registry();
    entries
        .binary_search_by(|entry| entry.code.as_str().cmp(code))
        .ok()
        .map(|index| &entries[index])
}

/// The operator action for a registered code with remediation guidance.
pub fn hint(code: &str) -> Option<&'static str> {
    lookup(code)
        .map(|entry| entry.action.as_str())
        .filter(|action| !action.is_empty())
}

/// Adds the registry hint to a JSON diagnostic object, if its code supplies one.
pub fn with_hint(mut diagnostic: serde_json::Value) -> serde_json::Value {
    if let Some(action) = diagnostic
        .get("code")
        .and_then(serde_json::Value::as_str)
        .and_then(hint)
    {
        diagnostic["hint"] = serde_json::Value::String(action.to_owned());
    }
    diagnostic
}

fn parse_row(file: &str, line_number: usize, line: &str) -> DiagnosticEntry {
    let fields: Vec<&str> = line.split('\t').collect();
    assert!(
        fields.len() == 5,
        "{file}:{line_number}: expected 5 tab-separated fields, found {}",
        fields.len()
    );
    DiagnosticEntry {
        code: fields[0].to_owned(),
        family: fields[1].to_owned(),
        krate: fields[2].to_owned(),
        summary: fields[3].to_owned(),
        action: fields[4].to_owned(),
    }
}

/// The published reference page, in markdown. Deterministic: families and codes are sorted.
pub fn render_reference() -> String {
    let entries = registry();
    let mut families: BTreeMap<&str, Vec<&DiagnosticEntry>> = BTreeMap::new();
    for entry in entries {
        families
            .entry(entry.family.as_str())
            .or_default()
            .push(entry);
    }
    let mut out = String::new();
    out.push_str("# Runnel diagnostic codes\n\n");
    out.push_str(
        "This page is generated from the Runnel and Runnel Enrich registry TSV files. Do not edit it by hand. \
         Regenerate it with `cargo test -p runnel-core --test diagnostic_registry \
         regenerate_reference -- --ignored`.\n\n",
    );
    let _ = writeln!(
        out,
        "{} codes in {} families.",
        entries.len(),
        families.len()
    );
    for (family, rows) in &families {
        let _ = write!(
            out,
            "\n## {family}\n\n| Code | Meaning | Action |\n| --- | --- | --- |\n"
        );
        for entry in rows {
            let _ = writeln!(
                out,
                "| `{}` | {} | {} |",
                entry.code, entry.summary, entry.action
            );
        }
    }
    out
}
