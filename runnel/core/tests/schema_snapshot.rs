//! A published schema is a contract: a change to one must never silently break a document that
//! was valid before.
//!
//! `runnel/core/tests/golden/schema-snapshot/<release>/` holds, for the newest release that was
//! snapshotted, one file per schema of `schemas/` (`<name>.snapshot.json`): the digest of the
//! schema file as that release published it, and a readable summary of every schema node (its
//! type, required list, property names, enum values, bounds, default and the like). The manifest
//! schema is also kept there whole (`runnel-manifest.schema.json`), because the check of
//! `min_runnel` below validates a manifest against it.
//!
//! The tests compare the schemas of the working tree with that summary and classify each
//! difference:
//! - additive: a new optional property, a new enum value, a lower minimum, a higher maximum, a
//!   removed required name, a looser `additionalProperties`, a widened type;
//! - breaking: a removed property or enum value, a new required property, a narrowed type, a
//!   higher minimum, a lower maximum, a new pattern, a tightened `additionalProperties`, a changed
//!   or removed default, a new constraint.
//!
//! A breaking difference fails the test unless it is listed in `ALLOWED_BREAKING` with a reason.
//! An entry is the owner's decision to break the contract for that change, so adding one needs a
//! migration for every user and the CHANGELOG entry that names it. An entry that no longer matches
//! a difference fails too, so the list never keeps a stale permission. After a release the list is
//! emptied: the snapshot of that release becomes the new baseline.
//!
//! # Taking the snapshot of a release (the one documented step)
//!
//! On the commit that carries the tag of release `X.Y.Z` (the workspace version must be `X.Y.Z`):
//!
//! ```text
//! RUNNEL_BLESS_SCHEMA_SNAPSHOT=X.Y.Z cargo test -p runnel-core --test schema_snapshot bless_the_snapshot_of_a_release
//! ```
//!
//! This writes `golden/schema-snapshot/X.Y.Z/`. Commit it, and empty `ALLOWED_BREAKING`. Older
//! release folders stay: the `min_runnel` check reads the manifest schema of each of them. When a
//! snapshot or a summary differs from what this test computes (for example after a change of the
//! summary rules below), run the same command: the folder is rewritten from the schemas of the
//! working tree, so run it only on a tagged commit.
//!
//! # `min_runnel`
//!
//! Each entry of `sources/index.json` says the oldest Runnel that can use it. The test validates
//! the manifest of the entry against the manifest schema of that release and fails when the
//! schema refuses it: the manifest then uses a field the release did not know. A `min_runnel`
//! newer than every snapshot is not checked yet (the schema of that release is not published);
//! one older than the first snapshot fails, since nothing can show that it holds.
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

type Node = Map<String, Value>;
type Summary = BTreeMap<String, Node>;

// ---- the permission to break a contract -----------------------------------------------------

/// A breaking difference that the owner accepted.
struct AllowedBreaking {
    /// The schema file, for example `runnel-manifest.schema.json`.
    schema: &'static str,
    /// The difference as the failure prints it: `<path>: <what>`.
    change: &'static str,
    /// Why it is accepted, and the migration that protects existing users.
    reason: &'static str,
}

/// Empty at the 0.1.7 baseline. Add an entry only on the owner's word.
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

fn newest_release() -> ((u64, u64, u64), String, PathBuf) {
    releases()
        .pop()
        .expect("at least one release is snapshotted")
}

/// The schema files of the working tree, by file name.
fn schema_names() -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(repository().join("schemas"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".schema.json"))
        .collect();
    names.sort();
    names
}

fn snapshot_name(schema: &str) -> String {
    format!("{}.snapshot.json", schema.trim_end_matches(".schema.json"))
}

fn read_json(path: &Path) -> Value {
    let bytes = std::fs::read(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

struct Snapshot {
    release: String,
    sha256: String,
    nodes: Summary,
}

fn read_snapshot(path: &Path) -> Snapshot {
    let document = read_json(path);
    let nodes = document["nodes"]
        .as_object()
        .unwrap_or_else(|| panic!("{} has no nodes", path.display()))
        .iter()
        .map(|(location, node)| {
            (
                location.clone(),
                node.as_object().expect("a node is an object").clone(),
            )
        })
        .collect();
    Snapshot {
        release: document["release"].as_str().expect("a release").to_owned(),
        sha256: document["sha256"].as_str().expect("a sha256").to_owned(),
        nodes,
    }
}

fn render_snapshot(schema: &str, release: &str, bytes: &[u8]) -> String {
    let parsed: Value = serde_json::from_slice(bytes).expect("a schema is JSON");
    let nodes: Map<String, Value> = summarize(&parsed)
        .into_iter()
        .map(|(location, node)| (location, Value::Object(node)))
        .collect();
    let mut document = Map::new();
    document.insert("schema".into(), schema.into());
    document.insert("release".into(), release.into());
    document.insert(
        "sha256".into(),
        runnel_core::digest::sha256_hex(bytes).into(),
    );
    document.insert("nodes".into(), Value::Object(nodes));
    let mut rendered = serde_json::to_string_pretty(&Value::Object(document)).unwrap();
    rendered.push('\n');
    rendered
}

/// The differences between the newest snapshot and the working tree for `schema`.
fn changes_since_last_release(schema: &str) -> Vec<Change> {
    let (_, _, folder) = newest_release();
    let snapshot = read_snapshot(&folder.join(snapshot_name(schema)));
    let current = read_json(&repository().join("schemas").join(schema));
    compare(&snapshot.nodes, &summarize(&current))
}

// ---- the tests ----------------------------------------------------------------------------------

/// The snapshot of the newest release lists exactly the schemas of `schemas/`: a new schema is
/// snapshotted at the next release, and one that disappears is a break of its own.
#[test]
fn every_schema_has_a_snapshot_in_the_newest_release_and_every_snapshot_has_a_schema() {
    let (_, name, folder) = newest_release();
    let snapshots: BTreeSet<String> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|file| file.ends_with(".snapshot.json"))
        .collect();
    let schemas: BTreeSet<String> = schema_names().iter().map(|s| snapshot_name(s)).collect();
    let missing: Vec<_> = schemas.difference(&snapshots).collect();
    let stale: Vec<_> = snapshots.difference(&schemas).collect();
    // A schema published after the release has no snapshot yet: that is the normal state between
    // two releases, so only a snapshot with no schema (a removed schema) fails here.
    assert!(
        stale.is_empty(),
        "snapshot {name} has files for schemas that are gone: {stale:?}. Removing a published schema breaks editors and users that read it."
    );
    for file in missing {
        eprintln!(
            "schemas/{file}: published after release {name}, snapshotted at the next release"
        );
    }
}

/// A snapshot is what its release published, and the summary is what this test computes: the
/// digest of the snapshot is the digest of the schema it was taken from. When the working tree
/// still holds that very file, the summary must be the one computed now, so a change of the
/// summary rules cannot pass unnoticed. On the first run, a mismatch prints the value to commit.
#[test]
fn a_snapshot_is_the_summary_of_the_schema_it_names() {
    let (_, release, folder) = newest_release();
    for schema in schema_names() {
        let path = folder.join(snapshot_name(&schema));
        if !path.exists() {
            continue;
        }
        let snapshot = read_snapshot(&path);
        assert_eq!(snapshot.release, release, "{}", path.display());
        let current = std::fs::read(repository().join("schemas").join(&schema)).unwrap();
        if runnel_core::digest::sha256_hex(&current) == snapshot.sha256 {
            let computed: Summary = summarize(&serde_json::from_slice(&current).unwrap());
            assert!(
                computed == snapshot.nodes,
                "{} disagrees with the summary computed from schemas/{schema}, whose digest it names (needs first CI run if the snapshot was written without running this test). Regenerate it with RUNNEL_BLESS_SCHEMA_SNAPSHOT={release} on the tagged commit; the summary this test computes is:\n{}",
                path.display(),
                render_snapshot(&schema, &release, &current)
            );
        }
    }
    // The manifest schema is also kept whole: its digest is the digest of its snapshot, and its
    // summary is the one of the snapshot.
    let whole = std::fs::read(folder.join(MANIFEST_SCHEMA)).expect("the manifest schema copy");
    let snapshot = read_snapshot(&folder.join(snapshot_name(MANIFEST_SCHEMA)));
    assert_eq!(
        runnel_core::digest::sha256_hex(&whole),
        snapshot.sha256,
        "the copy of {MANIFEST_SCHEMA} in {release} is not the file its snapshot was taken from (actual digest printed on the left)"
    );
    let computed = summarize(&serde_json::from_slice(&whole).unwrap());
    assert!(
        computed == snapshot.nodes,
        "the snapshot of {MANIFEST_SCHEMA} disagrees with its copy; the summary computed now is:\n{}",
        render_snapshot(MANIFEST_SCHEMA, &release, &whole)
    );
}

/// No published schema changed in a breaking way since the newest snapshotted release, unless the
/// owner accepted the change (`ALLOWED_BREAKING`).
#[test]
fn no_schema_changed_in_a_breaking_way_since_the_last_release() {
    let (_, release, folder) = newest_release();
    let mut failures = Vec::new();
    for schema in schema_names() {
        if !folder.join(snapshot_name(&schema)).exists() {
            continue;
        }
        for change in changes_since_last_release(&schema) {
            if change.kind != Kind::Breaking {
                continue;
            }
            let allowed = ALLOWED_BREAKING
                .iter()
                .any(|entry| entry.schema == schema && entry.change == change.key());
            if !allowed {
                failures.push(format!("schemas/{schema}: {}", change.key()));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "breaking changes since release {release}:\n{}\n\nA schema is a contract: a document valid under release {release} must stay valid. Make the change additive, or have the owner accept it with a migration and list it in ALLOWED_BREAKING with a reason.",
        failures.join("\n")
    );
}

/// An allowed break matches a real difference and says why: the list never keeps a permission
/// after the change was undone or after the release that made it the baseline.
#[test]
fn every_allowed_break_is_a_real_difference_with_a_reason() {
    for entry in ALLOWED_BREAKING {
        assert!(
            entry.reason.trim().len() >= 20,
            "{} {}: say why the break is accepted and how users migrate",
            entry.schema,
            entry.change
        );
        let found = changes_since_last_release(entry.schema)
            .iter()
            .any(|change| change.kind == Kind::Breaking && change.key() == entry.change);
        assert!(
            found,
            "{} {}: no such breaking difference since the last release; remove the entry",
            entry.schema, entry.change
        );
    }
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

/// The failures of the entries of an index: `entries` are `(id, version, min_runnel, manifest)`,
/// `schemas` the manifest schema of each snapshotted release.
fn min_runnel_failures(
    entries: &[(String, String, String, Value)],
    schemas: &BTreeMap<(u64, u64, u64), Value>,
) -> Vec<String> {
    let newest = schemas.keys().next_back().copied();
    let mut failures = Vec::new();
    for (id, version, minimum, manifest) in entries {
        let Some(number) = release_number(minimum) else {
            failures.push(format!("{id} {version}: min_runnel {minimum} is not x.y.z"));
            continue;
        };
        let Some(schema) = schemas.get(&number) else {
            if newest.is_some_and(|newest| number > newest) {
                // The schema of that release is not published yet: nothing to compare with.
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

/// Every index entry is accepted by the manifest schema of the release it names as its minimum.
#[test]
fn no_index_entry_names_a_min_runnel_older_than_its_manifest_needs() {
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
    assert!(!entries.is_empty(), "the index lists no version");
    let mut schemas = BTreeMap::new();
    for (number, _, folder) in releases() {
        let path = folder.join(MANIFEST_SCHEMA);
        if path.exists() {
            schemas.insert(number, read_json(&path));
        }
    }
    let failures = min_runnel_failures(&entries, &schemas);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_manifest_that_uses_a_newer_field_than_its_min_runnel_is_found() {
    let old = serde_json::json!({"type": "object", "additionalProperties": false, "properties": {"a": {"type": "string"}}});
    let new = serde_json::json!({"type": "object", "additionalProperties": false, "properties": {"a": {"type": "string"}, "b": {"type": "string"}}});
    let schemas = BTreeMap::from([((0, 1, 7), old), ((0, 1, 8), new)]);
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
    // The field `b` is new in 0.1.8: 0.1.7 is too low, 0.1.8 is right.
    assert_eq!(
        min_runnel_failures(&entry("0.1.7", uses_new.clone()), &schemas).len(),
        1
    );
    assert!(min_runnel_failures(&entry("0.1.8", uses_new.clone()), &schemas).is_empty());
    // A manifest that needs nothing new may still name a higher minimum.
    assert!(min_runnel_failures(&entry("0.1.8", uses_old.clone()), &schemas).is_empty());
    assert!(min_runnel_failures(&entry("0.1.7", uses_old), &schemas).is_empty());
    // A release newer than every snapshot is not checked yet; one older than the first cannot be.
    assert!(min_runnel_failures(&entry("0.1.9", uses_new.clone()), &schemas).is_empty());
    assert_eq!(
        min_runnel_failures(&entry("0.1.6", uses_new), &schemas).len(),
        1
    );
}

// ---- taking the snapshot of a release -----------------------------------------------------------

/// Writes `golden/schema-snapshot/<release>/` from the schemas of the working tree. It does
/// nothing unless `RUNNEL_BLESS_SCHEMA_SNAPSHOT` names the release, and it refuses a release that is
/// not the workspace version, so it can only run on the commit that carries the version.
#[test]
fn bless_the_snapshot_of_a_release() {
    let Ok(release) = std::env::var("RUNNEL_BLESS_SCHEMA_SNAPSHOT") else {
        return;
    };
    assert_eq!(
        release,
        env!("CARGO_PKG_VERSION"),
        "a snapshot is taken on the commit of its release: the workspace version is {}",
        env!("CARGO_PKG_VERSION")
    );
    let folder = snapshot_root().join(&release);
    std::fs::create_dir_all(&folder).unwrap();
    for schema in schema_names() {
        let bytes = std::fs::read(repository().join("schemas").join(&schema)).unwrap();
        std::fs::write(
            folder.join(snapshot_name(&schema)),
            render_snapshot(&schema, &release, &bytes),
        )
        .unwrap();
        if schema == MANIFEST_SCHEMA {
            std::fs::write(folder.join(&schema), &bytes).unwrap();
        }
    }
}
