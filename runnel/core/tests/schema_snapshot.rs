//! A published schema is a contract: a change to one must never silently break a document that
//! was valid before.
//!
//! `runnel/core/tests/golden/schema-snapshot/<release>/` holds, for every release that was
//! snapshotted, every schema of `schemas/` exactly as that release published it
//! (`<name>.schema.json`, byte for byte, taken with `git show`), a `SHA256SUMS` file with the
//! digest of each, and a `SOURCE.txt` that names the commit and the command. There is no summary
//! to keep in step: the tests below summarize the schema files themselves (each schema node's
//! type, required list, property names, enum values, bounds, default and the like).
//!
//! # The classifier
//!
//! The schemas of the working tree are compared with the newest snapshot, and every pair of
//! consecutive snapshots with each other. Each difference is classified:
//! - additive: a new optional property, a new enum value, a new alternative at the end of a
//!   `oneOf` or `anyOf`, a lower minimum, a higher maximum, a removed required name, a looser
//!   `additionalProperties`, a widened type, a newly documented default;
//! - breaking: a removed property or enum value, a new required property, a narrowed type, a
//!   higher minimum, a lower maximum, a new pattern, a tightened `additionalProperties`, a changed
//!   or removed default, a new constraint.
//!
//! A new alternative goes at the end of its list: nodes are located by position, so one inserted
//! in the middle shifts the others and reads as changes to them.
//!
//! A breaking difference fails the test unless it is listed in `ALLOWED_BREAKING` with the
//! release that carries it and a reason. An entry is the owner's decision to break the contract
//! for that change, so adding one needs a migration for every user and the CHANGELOG entry that
//! names it. An entry that no longer matches a difference fails too, so the list never keeps a
//! stale permission. An entry for the working tree (`UNRELEASED`) turns into an entry for the
//! release when that release is snapshotted.
//!
//! # Taking the snapshot of a release (the one documented step, no build needed)
//!
//! After release `X.Y.Z` is merged and tagged, add `golden/schema-snapshot/X.Y.Z/` with the
//! commands of `docs/operations/release.md` ("Snapshot the schemas of the release"): a `git show`
//! of each file of `schemas/` at the tag, `sha256sum` over them, and the `SOURCE.txt`. Older
//! release folders stay: the `min_runnel` check reads the manifest schema of each of them.
//!
//! # `min_runnel`
//!
//! Each entry of `sources/index.json` says the oldest Runnel that can use it. The test validates
//! the manifest of the entry against the manifest schema of that release and fails when the
//! schema refuses it: the manifest then uses a field the release did not know. A `min_runnel`
//! newer than every snapshot but not newer than this workspace is not checked yet (the schema of
//! that release is not snapshotted); one newer than this workspace names a release that does not
//! exist, and one older than the first snapshot fails, since nothing can show that it holds.
//! The schema is the whole check: a feature that only the loader of a release understands (a
//! value the schema accepts and an older loader refused) is not seen here.
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

type Node = Map<String, Value>;
type Summary = BTreeMap<String, Node>;

// ---- the permission to break a contract -----------------------------------------------------

/// The release field of an entry that allows a difference between the newest snapshot and the
/// working tree.
const UNRELEASED: &str = "unreleased";

/// A breaking difference that the owner accepted.
struct AllowedBreaking {
    /// `UNRELEASED` for a difference between the newest snapshot and the working tree, or the
    /// release `X.Y.Z` whose snapshot carries the change (compared with the snapshot before it).
    release: &'static str,
    /// The schema file, for example `runnel-manifest.schema.json`.
    schema: &'static str,
    /// The difference as the failure prints it: `<path>: <what>`.
    change: &'static str,
    /// Why it is accepted, and the migration that protects existing users.
    reason: &'static str,
}

/// Empty: no release since 0.1.7 broke a schema. Add an entry only on the owner's word.
const ALLOWED_BREAKING: &[AllowedBreaking] = &[];

// ---- the summary of a schema --------------------------------------------------------------

/// Keywords that hold a map of name to schema, and the role of each child.
const MAPS: [(&str, &str); 5] = [
    ("properties", "property"),
    ("$defs", "definition"),
    ("definitions", "definition"),
    ("patternProperties", "pattern_property"),
    ("dependentSchemas", "dependent_schema"),
];
/// Keywords that hold one schema.
const SINGLES: [(&str, &str); 8] = [
    ("items", "items"),
    ("additionalProperties", "additional"),
    ("not", "not"),
    ("if", "if"),
    ("then", "then"),
    ("else", "else"),
    ("propertyNames", "property_names"),
    ("contains", "contains"),
];
/// Keywords that hold a list of schemas.
const LISTS: [(&str, &str); 4] = [
    ("oneOf", "one_of"),
    ("anyOf", "any_of"),
    ("allOf", "all_of"),
    ("prefixItems", "prefix_item"),
];
/// Keywords whose value is a number that bounds the document.
const BOUNDS: [&str; 11] = [
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "minProperties",
    "maxProperties",
];
/// Keywords whose value is a text.
const TEXTS: [&str; 3] = ["pattern", "format", "$ref"];

fn escape(name: &str) -> String {
    name.replace('~', "~0").replace('/', "~1")
}

/// The strings of a string or of a list of strings, sorted and without repeats.
fn strings(value: &Value) -> Vec<Value> {
    let mut found = BTreeSet::new();
    match value {
        Value::String(text) => {
            found.insert(text.clone());
        }
        Value::Array(items) => {
            found.extend(items.iter().filter_map(Value::as_str).map(str::to_owned));
        }
        _ => {}
    }
    found.into_iter().map(Value::String).collect()
}

/// A summary of every schema node of `schema`, keyed by its location (`#` is the root).
fn summarize(schema: &Value) -> Summary {
    let mut out = Summary::new();
    visit(schema, "#", "root", &mut out);
    out
}

fn visit(node: &Value, path: &str, role: &str, out: &mut Summary) {
    let Some(object) = node.as_object() else {
        return;
    };
    let mut entry = Node::new();
    entry.insert("role".into(), role.into());
    if let Some(value) = object.get("type") {
        entry.insert("type".into(), Value::Array(strings(value)));
    }
    if let Some(value) = object.get("required") {
        entry.insert("required".into(), Value::Array(strings(value)));
    }
    if let Some(properties) = object.get("properties").and_then(Value::as_object) {
        let names: BTreeSet<&String> = properties.keys().collect();
        entry.insert(
            "properties".into(),
            Value::Array(names.into_iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(Value::Array(values)) = object.get("enum") {
        let mut values = values.clone();
        values.sort_by_key(Value::to_string);
        entry.insert("enum".into(), Value::Array(values));
    }
    for key in ["const", "default"] {
        if let Some(value) = object.get(key) {
            entry.insert(key.into(), value.clone());
        }
    }
    let additional = match object.get("additionalProperties") {
        Some(Value::Bool(true)) => Some("true"),
        Some(Value::Bool(false)) => Some("false"),
        Some(Value::Object(_)) => Some("schema"),
        _ => None,
    };
    if let Some(mode) = additional {
        entry.insert("additionalProperties".into(), mode.into());
    }
    for key in BOUNDS {
        if let Some(value) = object.get(key).filter(|value| value.is_number()) {
            entry.insert(key.into(), value.clone());
        }
    }
    for key in TEXTS {
        if let Some(value) = object.get(key).filter(|value| value.is_string()) {
            entry.insert(key.into(), value.clone());
        }
    }
    if object.get("uniqueItems") == Some(&Value::Bool(true)) {
        entry.insert("uniqueItems".into(), Value::Bool(true));
    }
    if let Some(dependent) = object.get("dependentRequired").and_then(Value::as_object) {
        let mut map = Node::new();
        for (name, list) in dependent {
            map.insert(name.clone(), Value::Array(strings(list)));
        }
        entry.insert("dependentRequired".into(), Value::Object(map));
    }
    out.insert(path.to_owned(), entry);

    for (key, child_role) in MAPS {
        if let Some(children) = object.get(key).and_then(Value::as_object) {
            for (name, child) in children {
                visit(
                    child,
                    &format!("{path}/{key}/{}", escape(name)),
                    child_role,
                    out,
                );
            }
        }
    }
    for (key, child_role) in SINGLES {
        if let Some(child) = object.get(key).filter(|child| child.is_object()) {
            visit(child, &format!("{path}/{key}"), child_role, out);
        }
    }
    for (key, child_role) in LISTS {
        if let Some(children) = object.get(key).and_then(Value::as_array) {
            for (index, child) in children.iter().enumerate() {
                visit(child, &format!("{path}/{key}/{index}"), child_role, out);
            }
        }
    }
}

// ---- the classification ---------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Additive,
    Breaking,
}

#[derive(Clone, Debug)]
struct Change {
    kind: Kind,
    path: String,
    what: String,
}

impl Change {
    /// The text an `AllowedBreaking` names.
    fn key(&self) -> String {
        format!("{}: {}", self.path, self.what)
    }
}

fn text(value: &Value) -> String {
    value.to_string()
}

/// The names in a string-array key of a node, when the key is there.
fn name_set(node: &Node, key: &str) -> Option<BTreeSet<String>> {
    node.get(key).map(|value| {
        value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    })
}

/// How a limit moved. `raising_narrows` says which direction narrows the document: a minimum
/// narrows when it rises, a maximum when it falls.
fn limit(
    out: &mut Vec<Change>,
    path: &str,
    key: &str,
    before: Option<f64>,
    after: Option<f64>,
    raising_narrows: bool,
) {
    let mut push = |kind: Kind, what: String| {
        out.push(Change {
            kind,
            path: path.to_owned(),
            what,
        });
    };
    match (before, after) {
        (None, None) => {}
        (None, Some(now)) => push(Kind::Breaking, format!("{key} {now} added")),
        (Some(was), None) => push(Kind::Additive, format!("{key} {was} removed")),
        (Some(was), Some(now)) if (was - now).abs() > f64::EPSILON => {
            let narrower = (now > was) == raising_narrows;
            let kind = if narrower {
                Kind::Breaking
            } else {
                Kind::Additive
            };
            let verb = if narrower { "narrowed" } else { "relaxed" };
            push(kind, format!("{key} {verb} from {was} to {now}"));
        }
        _ => {}
    }
}

/// Looseness of an `additionalProperties` mode: an absent one allows anything.
fn looseness(mode: Option<&str>) -> u8 {
    match mode {
        Some("false") => 0,
        Some("schema") => 1,
        _ => 2,
    }
}

/// The `additionalProperties` mode a node records (`true`, `false` or `schema`), when it has one.
fn additional_mode(node: &Node) -> Option<&str> {
    node.get("additionalProperties").and_then(Value::as_str)
}

fn compare_node(path: &str, before: &Node, after: &Node, out: &mut Vec<Change>) {
    let mut push = |kind: Kind, what: String| {
        out.push(Change {
            kind,
            path: path.to_owned(),
            what,
        });
    };

    // type
    match (name_set(before, "type"), name_set(after, "type")) {
        (None, Some(now)) => push(
            Kind::Breaking,
            format!("type restricted to {now:?} (any type was accepted)"),
        ),
        (Some(was), None) => push(Kind::Additive, format!("type restriction {was:?} removed")),
        (Some(was), Some(now)) if was != now => {
            let lost: Vec<&String> = was
                .iter()
                .filter(|name| {
                    !(now.contains(*name) || (*name == "integer" && now.contains("number")))
                })
                .collect();
            if lost.is_empty() {
                push(
                    Kind::Additive,
                    format!("type widened from {was:?} to {now:?}"),
                );
            } else {
                push(
                    Kind::Breaking,
                    format!("type narrowed: {lost:?} no longer accepted"),
                );
            }
        }
        _ => {}
    }

    // required and properties
    let was = name_set(before, "required").unwrap_or_default();
    let now = name_set(after, "required").unwrap_or_default();
    for name in now.difference(&was) {
        push(Kind::Breaking, format!("required property {name:?} added"));
    }
    for name in was.difference(&now) {
        push(
            Kind::Additive,
            format!("required property {name:?} dropped"),
        );
    }
    let was = name_set(before, "properties").unwrap_or_default();
    let now = name_set(after, "properties").unwrap_or_default();
    for name in now.difference(&was) {
        push(Kind::Additive, format!("property {name:?} added"));
    }
    for name in was.difference(&now) {
        push(Kind::Breaking, format!("property {name:?} removed"));
    }

    // enum
    let values = |node: &Node| -> Option<BTreeSet<String>> {
        node.get("enum")
            .and_then(Value::as_array)
            .map(|values| values.iter().map(text).collect())
    };
    match (values(before), values(after)) {
        (None, Some(_)) => push(
            Kind::Breaking,
            "enum restriction added (any value was accepted)".into(),
        ),
        (Some(_), None) => push(Kind::Additive, "enum restriction removed".into()),
        (Some(was), Some(now)) => {
            for value in was.difference(&now) {
                push(Kind::Breaking, format!("enum value {value} removed"));
            }
            for value in now.difference(&was) {
                push(Kind::Additive, format!("enum value {value} added"));
            }
        }
        (None, None) => {}
    }

    // const
    match (before.get("const"), after.get("const")) {
        (None, Some(now)) => push(Kind::Breaking, format!("const {now} added")),
        (Some(was), None) => push(Kind::Additive, format!("const {was} removed")),
        (Some(was), Some(now)) if was != now => {
            push(Kind::Breaking, format!("const changed from {was} to {now}"));
        }
        _ => {}
    }

    // additionalProperties
    let (was, now) = (additional_mode(before), additional_mode(after));
    match looseness(now).cmp(&looseness(was)) {
        std::cmp::Ordering::Greater => push(
            Kind::Additive,
            format!(
                "additionalProperties loosened from {} to {}",
                was.unwrap_or("absent"),
                now.unwrap_or("absent")
            ),
        ),
        std::cmp::Ordering::Less => push(
            Kind::Breaking,
            format!(
                "additionalProperties tightened from {} to {}",
                was.unwrap_or("absent"),
                now.unwrap_or("absent")
            ),
        ),
        std::cmp::Ordering::Equal => {}
    }

    // numeric limits
    let number = |node: &Node, key: &str| node.get(key).and_then(Value::as_f64);
    for key in [
        "minimum",
        "exclusiveMinimum",
        "minLength",
        "minItems",
        "minProperties",
    ] {
        limit(
            out,
            path,
            key,
            number(before, key),
            number(after, key),
            true,
        );
    }
    for key in [
        "maximum",
        "exclusiveMaximum",
        "maxLength",
        "maxItems",
        "maxProperties",
    ] {
        limit(
            out,
            path,
            key,
            number(before, key),
            number(after, key),
            false,
        );
    }
    let mut push = |kind: Kind, what: String| {
        out.push(Change {
            kind,
            path: path.to_owned(),
            what,
        });
    };

    // texts and flags that only ever narrow when they appear or change
    for key in ["multipleOf", "pattern", "format", "uniqueItems", "$ref"] {
        match (before.get(key), after.get(key)) {
            (None, Some(now)) => push(Kind::Breaking, format!("{key} {now} added")),
            (Some(was), None) => {
                // A removed `$ref` points somewhere else or nowhere: it cannot be called a relaxation.
                let kind = if key == "$ref" {
                    Kind::Breaking
                } else {
                    Kind::Additive
                };
                push(kind, format!("{key} {was} removed"));
            }
            (Some(was), Some(now)) if was != now => {
                push(Kind::Breaking, format!("{key} changed from {was} to {now}"));
            }
            _ => {}
        }
    }

    // default: a new one documents the behaviour of an omitted field; a changed or removed one
    // changes what an existing document means.
    match (before.get("default"), after.get("default")) {
        (None, Some(now)) => push(Kind::Additive, format!("default {now} documented")),
        (Some(was), None) => push(Kind::Breaking, format!("default {was} removed")),
        (Some(was), Some(now)) if was != now => {
            push(
                Kind::Breaking,
                format!("default changed from {was} to {now}"),
            );
        }
        _ => {}
    }

    // dependentRequired: a new dependency narrows
    let pairs = |node: &Node| -> BTreeSet<String> {
        let mut found = BTreeSet::new();
        if let Some(map) = node.get("dependentRequired").and_then(Value::as_object) {
            for (name, list) in map {
                for item in list
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    found.insert(format!("{name} requires {item}"));
                }
            }
        }
        found
    };
    let (was, now) = (pairs(before), pairs(after));
    for pair in now.difference(&was) {
        push(Kind::Breaking, format!("dependency added: {pair}"));
    }
    for pair in was.difference(&now) {
        push(Kind::Additive, format!("dependency dropped: {pair}"));
    }
}

fn role_of(node: &Node) -> &str {
    node.get("role").and_then(Value::as_str).unwrap_or("")
}

/// The differences between the summary of the last release and the summary of the working tree,
/// each classified. A node that is new or gone is reported once, at its topmost path.
fn compare(before: &Summary, after: &Summary) -> Vec<Change> {
    let mut out = Vec::new();
    for (path, was) in before {
        if let Some(now) = after.get(path) {
            compare_node(path, was, now, &mut out);
        }
    }
    let mut reported: Vec<&String> = Vec::new();
    for (path, node) in before.iter().filter(|(path, _)| !after.contains_key(*path)) {
        if reported
            .iter()
            .any(|top| path.starts_with(&format!("{top}/")))
        {
            continue;
        }
        reported.push(path);
        let (kind, what) = match role_of(node) {
            // Reported by the `properties` list of the parent, and by the parent's own removal.
            "property" | "additional" => continue,
            "definition" => (Kind::Breaking, "definition removed"),
            "any_of" | "one_of" => (Kind::Breaking, "alternative removed"),
            _ => (Kind::Additive, "constraint removed"),
        };
        out.push(Change {
            kind,
            path: path.clone(),
            what: what.into(),
        });
    }
    let mut reported: Vec<&String> = Vec::new();
    for (path, node) in after.iter().filter(|(path, _)| !before.contains_key(*path)) {
        if reported
            .iter()
            .any(|top| path.starts_with(&format!("{top}/")))
        {
            continue;
        }
        reported.push(path);
        let (kind, what) = match role_of(node) {
            // The parent's `additionalProperties` mode says whether this loosens or tightens.
            "additional" => continue,
            "property" | "definition" | "any_of" | "one_of" => (Kind::Additive, "subschema added"),
            _ => (Kind::Breaking, "constraint added"),
        };
        out.push(Change {
            kind,
            path: path.clone(),
            what: what.into(),
        });
    }
    out
}

// ---- the files --------------------------------------------------------------------------------

fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn snapshot_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/schema-snapshot")
}

const MANIFEST_SCHEMA: &str = "runnel-manifest.schema.json";

/// `x.y.z` as numbers.
fn release_number(text: &str) -> Option<(u64, u64, u64)> {
    let parts: Vec<&str> = text.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    let mut numbers = [0u64; 3];
    for (slot, part) in numbers.iter_mut().zip(parts) {
        *slot = part.parse().ok()?;
    }
    Some((numbers[0], numbers[1], numbers[2]))
}

/// The version of this workspace as numbers.
fn workspace_release() -> (u64, u64, u64) {
    release_number(env!("CARGO_PKG_VERSION")).expect("the workspace version is x.y.z")
}

/// One snapshotted release: `(number, name, folder)`.
type Release = ((u64, u64, u64), String, PathBuf);

/// The snapshotted releases, oldest first.
fn releases() -> Vec<Release> {
    let mut found: Vec<_> = std::fs::read_dir(snapshot_root())
        .expect("runnel/core/tests/golden/schema-snapshot exists")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .filter_map(|path| {
            let name = path.file_name()?.to_str()?.to_owned();
            Some((release_number(&name)?, name, path))
        })
        .collect();
    found.sort();
    found
}

fn newest_release() -> Release {
    releases()
        .pop()
        .expect("at least one release is snapshotted")
}

/// The names of the `*.schema.json` files of a folder, sorted.
fn schema_files(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(folder)
        .unwrap_or_else(|error| panic!("{}: {error}", folder.display()))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".schema.json"))
        .collect();
    names.sort();
    names
}

fn read_json(path: &Path) -> Value {
    let bytes = std::fs::read(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// Every schema of a folder, by file name.
fn schemas_of(folder: &Path) -> BTreeMap<String, Value> {
    schema_files(folder)
        .into_iter()
        .map(|name| {
            let schema = read_json(&folder.join(&name));
            (name, schema)
        })
        .collect()
}

/// The schemas of the working tree.
fn working_tree() -> BTreeMap<String, Value> {
    schemas_of(&repository().join("schemas"))
}

/// Differences, each with the schema file it is in.
type Differences = Vec<(String, Change)>;

/// The differences of the schemas that both sides have, each with the schema file it is in. A
/// schema only one side has is not compared here: a new one is snapshotted at its release, and a
/// removed one is reported by `no_snapshot_names_a_schema_that_is_gone`.
fn differences(before: &BTreeMap<String, Value>, after: &BTreeMap<String, Value>) -> Differences {
    let mut found = Vec::new();
    for (name, old) in before {
        if let Some(new) = after.get(name) {
            for change in compare(&summarize(old), &summarize(new)) {
                found.push((name.clone(), change));
            }
        }
    }
    found
}

/// Whether the owner accepted a breaking difference of `release` (`UNRELEASED` or `X.Y.Z`).
fn is_allowed(release: &str, schema: &str, change: &Change) -> bool {
    ALLOWED_BREAKING.iter().any(|entry| {
        entry.release == release && entry.schema == schema && entry.change == change.key()
    })
}

/// The breaking differences of `found` that no entry of `ALLOWED_BREAKING` accepts, as lines.
fn unallowed(release: &str, found: &[(String, Change)]) -> Vec<String> {
    found
        .iter()
        .filter(|(schema, change)| {
            change.kind == Kind::Breaking && !is_allowed(release, schema, change)
        })
        .map(|(schema, change)| format!("schemas/{schema}: {}", change.key()))
        .collect()
}

/// The differences between the newest snapshot and the working tree.
fn changes_since_last_release() -> Differences {
    let (_, _, folder) = newest_release();
    differences(&schemas_of(&folder), &working_tree())
}

/// The differences of `release` with the snapshot before it.
fn release_changes<'a>(history: &'a [(String, Differences)], release: &str) -> &'a Differences {
    &history
        .iter()
        .find(|(name, _)| name == release)
        .unwrap_or_else(|| panic!("no snapshot pair for {release}"))
        .1
}

/// The differences between each snapshot and the one before it: `(release, differences)`.
fn changes_between_releases() -> Vec<(String, Differences)> {
    let all = releases();
    all.windows(2)
        .map(|pair| {
            (
                pair[1].1.clone(),
                differences(&schemas_of(&pair[0].2), &schemas_of(&pair[1].2)),
            )
        })
        .collect()
}

// ---- the tests ----------------------------------------------------------------------------------

/// The releases whose schemas are kept: a snapshot of a release that shipped is never removed,
/// because the `min_runnel` check and the history of the classifier read it.
#[test]
fn the_snapshots_of_the_released_tags_are_kept() {
    let names: Vec<String> = releases().into_iter().map(|(_, name, _)| name).collect();
    for expected in ["0.1.7", "0.1.8", "0.1.9", "0.1.10"] {
        assert!(
            names.iter().any(|name| name == expected),
            "the snapshot of release {expected} is missing: {names:?}"
        );
    }
    let (newest, name, _) = newest_release();
    assert!(
        newest <= workspace_release(),
        "the snapshot {name} is newer than this workspace ({}): a snapshot is taken after its release",
        env!("CARGO_PKG_VERSION")
    );
}

/// A snapshot is what its release published: every file has the digest `SHA256SUMS` names, the
/// file lists agree, every file is JSON, and `SOURCE.txt` names the release and a commit. A copy
/// that was edited, reformatted or checked out with other line endings fails here.
#[test]
fn a_snapshot_is_the_files_its_digests_name() {
    for (_, release, folder) in releases() {
        let sums = std::fs::read_to_string(folder.join("SHA256SUMS"))
            .unwrap_or_else(|error| panic!("{release}/SHA256SUMS: {error}"));
        let mut listed = BTreeMap::new();
        for line in sums.lines().filter(|line| !line.trim().is_empty()) {
            let parts: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(parts.len(), 2, "{release}/SHA256SUMS: bad line {line:?}");
            listed.insert(parts[1].to_owned(), parts[0].to_owned());
        }
        let files = schema_files(&folder);
        assert_eq!(
            listed.keys().cloned().collect::<Vec<_>>(),
            files,
            "{release}: SHA256SUMS and the schema files of the folder differ"
        );
        for (name, digest) in &listed {
            let bytes = std::fs::read(folder.join(name)).unwrap();
            assert_eq!(
                runnel_core::digest::sha256_hex(&bytes),
                *digest,
                "{release}/{name} is not the file that release published (the digest printed first is the file's)"
            );
            serde_json::from_slice::<Value>(&bytes)
                .unwrap_or_else(|error| panic!("{release}/{name}: {error}"));
        }
        let source = std::fs::read_to_string(folder.join("SOURCE.txt"))
            .unwrap_or_else(|error| panic!("{release}/SOURCE.txt: {error}"));
        let mut lines = source.lines();
        assert_eq!(lines.next(), Some(format!("release: {release}").as_str()));
        let commit = lines
            .next()
            .and_then(|line| line.strip_prefix("commit: "))
            .unwrap_or_else(|| panic!("{release}/SOURCE.txt names no commit"));
        assert!(
            commit.len() == 40 && commit.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "{release}/SOURCE.txt: {commit:?} is not a commit"
        );
    }
}

/// Removing a published schema breaks the editors and the users that read it: a snapshot of the
/// newest release that has no schema in the working tree fails. A schema published after that
/// release has no snapshot yet, which is the normal state between two releases.
#[test]
fn no_snapshot_names_a_schema_that_is_gone() {
    let (_, name, folder) = newest_release();
    let present: BTreeSet<String> = schema_files(&repository().join("schemas"))
        .into_iter()
        .collect();
    let gone: Vec<String> = schema_files(&folder)
        .into_iter()
        .filter(|file| !present.contains(file))
        .collect();
    assert!(
        gone.is_empty(),
        "snapshot {name} has schemas that are gone: {gone:?}. Removing a published schema breaks editors and users that read it."
    );
    for file in &present {
        if !folder.join(file).exists() {
            eprintln!(
                "schemas/{file}: published after release {name}, snapshotted at the next release"
            );
        }
    }
}

/// No published schema changed in a breaking way since the newest snapshotted release, unless the
/// owner accepted the change (`ALLOWED_BREAKING`).
#[test]
fn no_schema_changed_in_a_breaking_way_since_the_last_release() {
    let (_, release, _) = newest_release();
    let failures = unallowed(UNRELEASED, &changes_since_last_release());
    assert!(
        failures.is_empty(),
        "breaking changes since release {release}:\n{}\n\nA schema is a contract: a document valid under release {release} must stay valid. Make the change additive, or have the owner accept it with a migration and list it in ALLOWED_BREAKING with a reason.",
        failures.join("\n")
    );
}

/// The same rule for the history: no snapshotted release broke the one before it, unless an entry
/// of `ALLOWED_BREAKING` names that release.
#[test]
fn no_release_broke_the_schemas_of_the_release_before_it() {
    let mut failures = Vec::new();
    for (release, found) in changes_between_releases() {
        for line in unallowed(&release, &found) {
            failures.push(format!("{release}: {line}"));
        }
    }
    assert!(
        failures.is_empty(),
        "a release changed a schema in a breaking way:\n{}\n\nThe release shipped; the entry that accepts it belongs in ALLOWED_BREAKING with the release and the migration that protected users.",
        failures.join("\n")
    );
}

/// An allowed break matches a real difference and says why: the list never keeps a permission
/// after the change was undone.
#[test]
fn every_allowed_break_is_a_real_difference_with_a_reason() {
    let history = changes_between_releases();
    let unreleased = changes_since_last_release();
    for entry in ALLOWED_BREAKING {
        assert!(
            entry.reason.trim().len() >= 20,
            "{} {}: say why the break is accepted and how users migrate",
            entry.schema,
            entry.change
        );
        let found: &Differences = if entry.release == UNRELEASED {
            &unreleased
        } else {
            release_changes(&history, entry.release)
        };
        assert!(
            found.iter().any(|(schema, change)| {
                change.kind == Kind::Breaking
                    && schema == entry.schema
                    && change.key() == entry.change
            }),
            "{} {}: no such breaking difference in {}; remove the entry",
            entry.schema,
            entry.change,
            entry.release
        );
    }
}

/// What the four snapshots say about the schemas, as a check on the data and on the reading of
/// it: 0.1.8 changed no schema, 0.1.9 changed three, adding one decoder alternative to the
/// manifest schema and rewording two descriptions (a description is not a difference), and 0.1.10
/// added the format value `jsonl` to the view schema.
#[test]
fn the_history_of_the_schemas_from_0_1_7_to_0_1_10_is_additive() {
    let history = changes_between_releases();
    let of = |release: &str| release_changes(&history, release);
    assert!(
        of("0.1.8").is_empty(),
        "0.1.8 published the schemas of 0.1.7 again: {:?}",
        of("0.1.8")
    );
    let sums = |release: &str| {
        std::fs::read_to_string(snapshot_root().join(release).join("SHA256SUMS")).unwrap()
    };
    assert_eq!(sums("0.1.7"), sums("0.1.8"));
    let added: Vec<String> = of("0.1.9")
        .iter()
        .map(|(schema, change)| {
            assert_eq!(change.kind, Kind::Additive, "{schema}: {}", change.key());
            format!("{schema} {}", change.key())
        })
        .collect();
    assert_eq!(
        added,
        [format!(
            "{MANIFEST_SCHEMA} #/$defs/stream/properties/decoder/oneOf/3: subschema added"
        )]
    );
    let added: Vec<String> = of("0.1.10")
        .iter()
        .map(|(schema, change)| {
            assert_eq!(change.kind, Kind::Additive, "{schema}: {}", change.key());
            format!("{schema} {}", change.what)
        })
        .collect();
    assert_eq!(
        added,
        ["runnel-view.schema.json enum value \"jsonl\" added".to_owned()]
    );
}

/// The real manifest schema, with a value added to an enum and with one taken away: a new value
/// for a format is additive, a removed one is breaking, so the format value `jsonl` that a later
/// release adds passes and its removal would not.
#[test]
fn a_new_value_in_a_real_enum_is_additive_and_its_removal_is_breaking() {
    let (_, _, folder) = newest_release();
    let schema = read_json(&folder.join(MANIFEST_SCHEMA));
    let pointer = "/$defs/stream/properties/decoder/oneOf/3/properties/namespaces/enum";
    let mut with_value = schema.clone();
    with_value
        .pointer_mut(pointer)
        .and_then(Value::as_array_mut)
        .expect("the enum of the xml decoder")
        .push(Value::String("jsonl".into()));
    assert_eq!(
        changes(schema.clone(), with_value),
        [(
            Kind::Additive,
            "#/$defs/stream/properties/decoder/oneOf/3/properties/namespaces: enum value \"jsonl\" added".to_owned()
        )]
    );
    let mut without_value = schema.clone();
    without_value
        .pointer_mut(pointer)
        .and_then(Value::as_array_mut)
        .expect("the enum of the xml decoder")
        .retain(|value| value != "keep");
    assert_eq!(
        changes(schema, without_value),
        [(
            Kind::Breaking,
            "#/$defs/stream/properties/decoder/oneOf/3/properties/namespaces: enum value \"keep\" removed".to_owned()
        )]
    );
}

fn node(value: Value) -> Node {
    value.as_object().expect("an object").clone()
}

fn changes(before: Value, after: Value) -> Vec<(Kind, String)> {
    compare(&summarize(&before), &summarize(&after))
        .into_iter()
        .map(|change| (change.kind, change.key()))
        .collect()
}

#[test]
fn a_summary_lists_types_required_properties_and_enum_values_sorted() {
    let summary = summarize(&serde_json::json!({
        "type": "object", "required": ["b", "a"], "additionalProperties": false,
        "properties": {
            "z": {"type": ["string", "null"], "enum": ["y", "x"], "minLength": 1, "description": "ignored"},
            "a/b": {"default": 3, "maximum": 9}
        }
    }));
    assert_eq!(
        summary["#"],
        node(serde_json::json!({
            "role": "root", "type": ["object"], "required": ["a", "b"],
            "properties": ["a/b", "z"], "additionalProperties": "false"
        }))
    );
    assert_eq!(
        summary["#/properties/z"],
        node(serde_json::json!({
            "role": "property", "type": ["null", "string"], "enum": ["x", "y"],
            "minLength": 1
        }))
    );
    assert_eq!(
        summary["#/properties/a~1b"],
        node(serde_json::json!({"role": "property", "default": 3, "maximum": 9}))
    );
}

#[test]
fn a_new_optional_property_and_a_new_enum_value_are_additive() {
    let before = serde_json::json!({
        "type": "object", "additionalProperties": false, "required": ["a"],
        "properties": {"a": {"type": "string", "enum": ["x"]}}
    });
    let after = serde_json::json!({
        "type": "object", "additionalProperties": false, "required": ["a"],
        "properties": {"a": {"type": "string", "enum": ["x", "y"]}, "b": {"type": "integer"}}
    });
    let found = changes(before, after);
    assert!(!found.is_empty());
    assert!(
        found.iter().all(|(kind, _)| *kind == Kind::Additive),
        "{found:?}"
    );
    assert!(found.contains(&(Kind::Additive, "#: property \"b\" added".into())));
    assert!(found.contains(&(
        Kind::Additive,
        "#/properties/a: enum value \"y\" added".into()
    )));
}

#[test]
fn a_removed_property_or_enum_value_and_a_new_required_property_are_breaking() {
    let before = serde_json::json!({
        "type": "object", "required": ["a"],
        "properties": {"a": {"enum": ["x", "y"]}, "b": {"type": "string"}}
    });
    let after = serde_json::json!({
        "type": "object", "required": ["a", "c"],
        "properties": {"a": {"enum": ["x"]}, "c": {"type": "string"}}
    });
    let found = changes(before, after);
    for expected in [
        "#: property \"b\" removed",
        "#: required property \"c\" added",
        "#/properties/a: enum value \"y\" removed",
    ] {
        assert!(
            found.contains(&(Kind::Breaking, expected.into())),
            "{expected} not in {found:?}"
        );
    }
    // The removed property is reported once, by the list of its parent, not again as a node.
    assert_eq!(
        found
            .iter()
            .filter(|(_, what)| what.contains("\"b\""))
            .count(),
        1,
        "{found:?}"
    );
}

#[test]
fn a_narrowed_type_and_narrowed_bounds_are_breaking_and_their_relaxation_is_additive() {
    let wide = serde_json::json!({"properties": {
        "n": {"type": ["integer", "string"], "minimum": 1, "maximum": 10, "maxLength": 8},
        "m": {"type": "number"}
    }});
    let narrow = serde_json::json!({"properties": {
        "n": {"type": "integer", "minimum": 2, "maximum": 5, "maxLength": 8, "pattern": "^a"},
        "m": {"type": "integer"}
    }});
    let found = changes(wide.clone(), narrow.clone());
    for expected in [
        "#/properties/n: type narrowed: [\"string\"] no longer accepted",
        "#/properties/n: minimum narrowed from 1 to 2",
        "#/properties/n: maximum narrowed from 10 to 5",
        "#/properties/n: pattern \"^a\" added",
        "#/properties/m: type narrowed: [\"number\"] no longer accepted",
    ] {
        assert!(
            found.contains(&(Kind::Breaking, expected.into())),
            "{expected} not in {found:?}"
        );
    }
    let relaxed = changes(narrow, wide);
    for expected in [
        "#/properties/n: type widened from {\"integer\"} to {\"integer\", \"string\"}",
        "#/properties/n: minimum relaxed from 2 to 1",
        "#/properties/n: maximum relaxed from 5 to 10",
        "#/properties/n: pattern \"^a\" removed",
        "#/properties/m: type widened from {\"integer\"} to {\"number\"}",
    ] {
        assert!(
            relaxed.contains(&(Kind::Additive, expected.into())),
            "{expected} not in {relaxed:?}"
        );
    }
    assert!(relaxed.iter().all(|(kind, _)| *kind == Kind::Additive));
}

#[test]
fn a_tightened_additional_properties_and_a_changed_default_are_breaking() {
    let before = serde_json::json!({"additionalProperties": true, "properties": {
        "a": {"default": 1}, "b": {"default": 2}
    }});
    let after = serde_json::json!({"additionalProperties": false, "properties": {
        "a": {"default": 2}, "b": {}
    }});
    let found = changes(before.clone(), after.clone());
    for expected in [
        "#: additionalProperties tightened from true to false",
        "#/properties/a: default changed from 1 to 2",
        "#/properties/b: default 2 removed",
    ] {
        assert!(
            found.contains(&(Kind::Breaking, expected.into())),
            "{expected} not in {found:?}"
        );
    }
    let loosened = changes(after, before);
    assert!(loosened.contains(&(
        Kind::Additive,
        "#: additionalProperties loosened from false to true".into()
    )));
    assert!(loosened.contains(&(
        Kind::Additive,
        "#/properties/b: default 2 documented".into()
    )));
    // The one breaking item left is the changed default of `a`.
    assert_eq!(
        loosened
            .iter()
            .filter(|(kind, _)| *kind == Kind::Breaking)
            .count(),
        1,
        "{loosened:?}"
    );
}

#[test]
fn a_new_constraint_is_breaking_and_a_new_alternative_or_definition_is_additive() {
    let before = serde_json::json!({
        "$defs": {"a": {"type": "string"}},
        "properties": {"list": {"type": "array"}, "pick": {"anyOf": [{"type": "string"}]}}
    });
    let after = serde_json::json!({
        "$defs": {"a": {"type": "string"}, "b": {"type": "integer"}},
        "properties": {
            "list": {"type": "array", "items": {"type": "string"}},
            "pick": {"anyOf": [{"type": "string"}, {"type": "integer"}]}
        }
    });
    let found = changes(before, after);
    assert!(found.contains(&(
        Kind::Breaking,
        "#/properties/list/items: constraint added".into()
    )));
    assert!(found.contains(&(Kind::Additive, "#/$defs/b: subschema added".into())));
    assert!(found.contains(&(
        Kind::Additive,
        "#/properties/pick/anyOf/1: subschema added".into()
    )));
    assert_eq!(found.len(), 3, "{found:?}");
}

#[test]
fn identical_schemas_have_no_difference_and_a_description_is_not_one() {
    let before = serde_json::json!({"description": "a", "properties": {"a": {"type": "string", "description": "x"}}});
    let after = serde_json::json!({"description": "b", "properties": {"a": {"type": "string", "description": "y"}}});
    assert!(changes(before, after).is_empty());
}

// ---- min_runnel ------------------------------------------------------------------------------------

/// An index entry as the check reads it: `(id, version, min_runnel, manifest)`.
type IndexedManifest = (String, String, String, Value);

/// The failures of the entries of an index: `schemas` is the manifest schema of each snapshotted
/// release, `workspace` the release this tree is.
fn min_runnel_failures(
    entries: &[IndexedManifest],
    schemas: &BTreeMap<(u64, u64, u64), Value>,
    workspace: (u64, u64, u64),
) -> Vec<String> {
    let newest = schemas.keys().next_back().copied();
    let mut failures = Vec::new();
    for (id, version, minimum, manifest) in entries {
        let Some(number) = release_number(minimum) else {
            failures.push(format!("{id} {version}: min_runnel {minimum} is not x.y.z"));
            continue;
        };
        if number > workspace {
            failures.push(format!(
                "{id} {version}: min_runnel {minimum} names a release that does not exist yet (this tree is {}.{}.{})",
                workspace.0, workspace.1, workspace.2
            ));
            continue;
        }
        let Some(schema) = schemas.get(&number) else {
            if newest.is_some_and(|newest| number > newest) {
                // The release exists but its schema is not snapshotted yet: nothing to compare with.
                continue;
            }
            failures.push(format!(
                "{id} {version}: min_runnel {minimum} has no manifest schema snapshot to check it against"
            ));
            continue;
        };
        let validator = jsonschema::validator_for(schema).expect("a snapshotted schema is valid");
        let refusals: Vec<String> = validator
            .iter_errors(manifest)
            .take(5)
            .map(|error| format!("{} at {}", error, error.instance_path()))
            .collect();
        if !refusals.is_empty() {
            failures.push(format!(
                "{id} {version}: min_runnel is {minimum}, but the manifest schema of {minimum} refuses the manifest: {}. Raise min_runnel to the first release whose schema accepts every field the manifest uses.",
                refusals.join("; ")
            ));
        }
    }
    failures
}

/// The entries of `sources/index.json` with their manifests.
fn indexed_manifests() -> Vec<IndexedManifest> {
    let sources = repository().join("sources");
    let index = read_json(&sources.join("index.json"));
    let mut entries = Vec::new();
    for (id, source) in index["sources"].as_object().expect("a sources object") {
        for entry in source["versions"].as_array().expect("a versions list") {
            let version = entry["version"].as_str().expect("a version");
            let yaml =
                std::fs::read_to_string(sources.join(format!("{id}/{version}/manifest.yaml")))
                    .unwrap_or_else(|error| panic!("{id} {version}: {error}"));
            let manifest: Value = serde_saphyr::from_str(&yaml).expect("a manifest is YAML");
            entries.push((
                id.clone(),
                version.to_owned(),
                entry["min_runnel"]
                    .as_str()
                    .expect("a min_runnel")
                    .to_owned(),
                manifest,
            ));
        }
    }
    entries
}

/// The manifest schema of each snapshotted release.
fn manifest_schemas() -> BTreeMap<(u64, u64, u64), Value> {
    releases()
        .into_iter()
        .filter(|(_, _, folder)| folder.join(MANIFEST_SCHEMA).exists())
        .map(|(number, _, folder)| (number, read_json(&folder.join(MANIFEST_SCHEMA))))
        .collect()
}

/// Every index entry is accepted by the manifest schema of the release it names as its minimum,
/// and names a release that exists.
#[test]
fn no_index_entry_names_a_min_runnel_older_than_its_manifest_needs() {
    let entries = indexed_manifests();
    assert!(!entries.is_empty(), "the index lists no version");
    let failures = min_runnel_failures(&entries, &manifest_schemas(), workspace_release());
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The check above can fail on this index: at least one entry names a release whose schema is
/// snapshotted, and the newest snapshot accepts every manifest of the index (the manifests are
/// written for the tree, so a refusal by the newest snapshot would be a loader change, not a
/// `min_runnel` one).
#[test]
fn the_index_is_checked_against_a_snapshot_and_the_newest_snapshot_accepts_every_entry() {
    let entries = indexed_manifests();
    let schemas = manifest_schemas();
    let checked = entries
        .iter()
        .filter(|(_, _, minimum, _)| {
            release_number(minimum).is_some_and(|n| schemas.contains_key(&n))
        })
        .count();
    assert!(
        checked >= 1,
        "no entry of the index names a release with a snapshot, so min_runnel is not checked"
    );
    let newest = *schemas.keys().next_back().expect("a snapshot");
    let as_newest: Vec<IndexedManifest> = entries
        .into_iter()
        .map(|(id, version, _, manifest)| {
            (
                id,
                version,
                format!("{}.{}.{}", newest.0, newest.1, newest.2),
                manifest,
            )
        })
        .collect();
    let failures = min_runnel_failures(&as_newest, &schemas, workspace_release());
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_manifest_that_uses_a_newer_field_than_its_min_runnel_is_found() {
    let old = serde_json::json!({"type": "object", "additionalProperties": false, "properties": {"a": {"type": "string"}}});
    let new = serde_json::json!({"type": "object", "additionalProperties": false, "properties": {"a": {"type": "string"}, "b": {"type": "string"}}});
    let schemas = BTreeMap::from([((0, 1, 7), old), ((0, 1, 8), new)]);
    let workspace = (0, 1, 9);
    let entry = |minimum: &str, manifest: Value| {
        vec![(
            "items".to_owned(),
            "0.1.0".to_owned(),
            minimum.to_owned(),
            manifest,
        )]
    };
    let uses_new = serde_json::json!({"a": "x", "b": "y"});
    let uses_old = serde_json::json!({"a": "x"});
    let failures = |minimum: &str, manifest: &Value| {
        min_runnel_failures(&entry(minimum, manifest.clone()), &schemas, workspace)
    };
    // The field `b` is new in 0.1.8: 0.1.7 is too low, 0.1.8 is right.
    assert_eq!(failures("0.1.7", &uses_new).len(), 1);
    assert!(failures("0.1.8", &uses_new).is_empty());
    // A manifest that needs nothing new may still name a higher minimum.
    assert!(failures("0.1.8", &uses_old).is_empty());
    assert!(failures("0.1.7", &uses_old).is_empty());
    // A release newer than every snapshot but not newer than the tree is not checked yet; one
    // older than the first cannot be; one newer than the tree does not exist.
    assert!(failures("0.1.9", &uses_new).is_empty());
    assert_eq!(failures("0.1.6", &uses_new).len(), 1);
    assert_eq!(failures("0.1.10", &uses_new).len(), 1);
    assert_eq!(failures("latest", &uses_new).len(), 1);
}
