//! Reconciliation by id: what the source has against what the destination keeps. It replaces the
//! Python reconciliation script.
//!
//! It reads the commit pointer, each Parquet object of the stream's view (the view segments
//! plus the pointer's inline list) and every staged object, and reports rows, distinct ids,
//! repeated rows, missing ids, ids without the current version, view objects that are missing
//! or whose generation or SHA-256 differ, staged objects that nothing references, and whether
//! the checkpoint is past the data: an expected row with a cursor value below the committed
//! cursor that the view does not hold.

use super::source::{Phase, dataset};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// The objects of a destination, by name: generation and body.
pub struct Store {
    pub objects: BTreeMap<String, (i64, Vec<u8>)>,
    /// The prefix of the control records.
    control: String,
}

impl Store {
    /// A `local` destination directory: one file per object under `objects/`, each with a
    /// header of generation (u64), name length (u32) and body length (u64), big-endian.
    pub fn local(root: &Path) -> Self {
        let mut objects = BTreeMap::new();
        if let Ok(entries) = std::fs::read_dir(root.join("objects")) {
            for entry in entries.flatten() {
                // The temporary file of a write that was killed before its rename (`.runnel-tmp`)
                // is complete and carries the name of the object it was to replace, but it is not
                // the object: the store never reads it and its listing skips every name that
                // starts with a dot.
                if entry.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let Ok(bytes) = std::fs::read(entry.path()) else {
                    continue;
                };
                if let Some((name, generation, body)) = parse_local_object(&bytes) {
                    objects.insert(name, (generation, body));
                }
            }
        }
        Self {
            objects,
            control: String::new(),
        }
    }

    /// The objects of a fake GCS bucket under destination prefix `prefix`.
    pub fn gcs(all: BTreeMap<String, (i64, Vec<u8>)>, prefix: &str) -> Self {
        let data_prefix = format!("{}/", prefix.trim_matches('/'));
        Self {
            objects: all
                .into_iter()
                .filter(|(name, _)| name.starts_with(&data_prefix))
                .collect(),
            control: format!("{data_prefix}_runnel/control/"),
        }
    }

    /// The parsed commit pointer of `pipeline`, when there is one.
    pub fn pointer(&self, pipeline: &str) -> Option<(i64, Value)> {
        let name = format!("{}pipelines/{pipeline}/commit-pointer.json", self.control);
        let (generation, body) = self.objects.get(&name)?;
        Some((
            *generation,
            serde_json::from_slice(body).expect("the pointer is JSON"),
        ))
    }
}

/// The name, generation and body of a local object file, or `None` when its size does not
/// agree with its header.
pub fn parse_local_object(bytes: &[u8]) -> Option<(String, i64, Vec<u8>)> {
    if bytes.len() < 20 {
        return None;
    }
    let generation = u64::from_be_bytes(bytes[0..8].try_into().ok()?);
    let name_len = u32::from_be_bytes(bytes[8..12].try_into().ok()?) as usize;
    let body_len = u64::from_be_bytes(bytes[12..20].try_into().ok()?) as usize;
    if 20 + name_len + body_len != bytes.len() {
        return None;
    }
    let name = String::from_utf8(bytes[20..20 + name_len].to_vec()).ok()?;
    Some((name, generation as i64, bytes[20 + name_len..].to_vec()))
}

#[derive(Debug, Default)]
pub struct Recon {
    pub pointer_exists: bool,
    pub fencing_epoch: Option<i64>,
    /// The lease: an `active_run` in the pointer.
    pub active: bool,
    pub cursor: Option<String>,
    pub history: usize,
    pub view_objects: usize,
    pub rows: usize,
    pub distinct_ids: usize,
    /// How many times each repeated id appears.
    pub duplicates: BTreeMap<i64, usize>,
    /// Rows beyond one per id.
    pub excess_rows: usize,
    /// View objects (or view segments) that are missing or differ from what the pointer says.
    pub integrity: Vec<String>,
    pub missing: Vec<i64>,
    pub unexpected: Vec<i64>,
    /// Expected ids the view holds without their current version.
    pub stale: Vec<i64>,
    /// Missing or stale ids whose cursor value is below the committed cursor.
    pub checkpoint_past_data: Vec<i64>,
    pub staged_objects: usize,
    /// Staged objects that no view, history entry or archived history references.
    pub orphans: Vec<String>,
}

impl Recon {
    /// No expected id is missing or stale, every view object is intact and the checkpoint is
    /// not past the data.
    #[track_caller]
    pub fn assert_no_loss(&self, context: &str) {
        assert!(self.missing.is_empty(), "{context}: missing ids: {self:?}");
        assert!(self.stale.is_empty(), "{context}: stale ids: {self:?}");
        assert!(
            self.unexpected.is_empty(),
            "{context}: unexpected ids: {self:?}"
        );
        self.assert_sound(context);
    }

    /// Every view object is intact and the checkpoint is not past the data.
    #[track_caller]
    pub fn assert_sound(&self, context: &str) {
        assert!(
            self.integrity.is_empty(),
            "{context}: view integrity: {self:?}"
        );
        assert!(
            self.checkpoint_past_data.is_empty(),
            "{context}: checkpoint past the data: {self:?}"
        );
    }
}

fn staging_paths(value: &Value, out: &mut BTreeSet<String>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                match value.as_str() {
                    Some(path) if key == "path" && path.contains("/staging/") => {
                        out.insert(path.to_owned());
                    }
                    _ => staging_paths(value, out),
                }
            }
        }
        Value::Array(list) => list.iter().for_each(|value| staging_paths(value, out)),
        _ => {}
    }
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Reconcile stream `items` of `pipeline` in `store` against the rows of `expected`.
pub fn reconcile(store: &Store, pipeline: &str, expected: Phase) -> Recon {
    let stream_key = "[null,\"items\"]";
    let mut out = Recon::default();
    let pointer = match store.pointer(pipeline) {
        Some((_, pointer)) => {
            out.pointer_exists = true;
            out.fencing_epoch = pointer["fencing_epoch"].as_i64();
            out.active = !pointer["active_run"].is_null();
            out.cursor = pointer["cursor_states"][stream_key]["value"]
                .as_str()
                .map(str::to_owned);
            out.history = pointer["history"].as_array().map_or(0, Vec::len);
            pointer
        }
        None => Value::Null,
    };
    let stream_view = &pointer["streams"][stream_key];
    let mut view: Vec<Value> = Vec::new();
    for segment in stream_view["segments"].as_array().into_iter().flatten() {
        let path = segment["path"].as_str().unwrap_or("");
        match store.objects.get(&format!("{}{path}", store.control)) {
            Some((_, body)) if Some(sha256(body).as_str()) == segment["sha256"].as_str() => {
                let document: Value = serde_json::from_slice(body).expect("a view segment is JSON");
                view.extend(document["objects"].as_array().cloned().unwrap_or_default());
            }
            _ => out
                .integrity
                .push(format!("{path}: view segment missing or changed")),
        }
    }
    view.extend(
        stream_view["objects"]
            .as_array()
            .cloned()
            .unwrap_or_default(),
    );
    out.view_objects = view.len();

    let mut counts: BTreeMap<i64, usize> = BTreeMap::new();
    let mut versions: BTreeMap<i64, BTreeSet<(String, Option<String>)>> = BTreeMap::new();
    let mut has_cursor = false;
    for object in &view {
        let path = object["path"].as_str().unwrap_or("");
        let Some((generation, body)) = store.objects.get(path) else {
            out.integrity.push(format!("{path}: missing"));
            continue;
        };
        if Some(*generation) != object["generation"].as_i64() {
            out.integrity.push(format!(
                "{path}: generation {generation} != {}",
                object["generation"]
            ));
        }
        if Some(sha256(body).as_str()) != object["sha256"].as_str() {
            out.integrity.push(format!("{path}: sha256 differs"));
        }
        let rows = match runnel_formats::decode_parquet_records(body, 64 << 20, 1_000_000) {
            Ok(rows) => rows,
            Err(error) => {
                out.integrity
                    .push(format!("{path}: unreadable Parquet: {error:?}"));
                continue;
            }
        };
        if Some(rows.len() as u64) != object["records"].as_u64() {
            out.integrity.push(format!(
                "{path}: {} rows != {}",
                rows.len(),
                object["records"]
            ));
        }
        for row in rows {
            let id = row["id"].as_i64().expect("a row has an integer id");
            let updated_at = row["updated_at"].as_str().map(str::to_owned);
            has_cursor |= updated_at.is_some();
            *counts.entry(id).or_default() += 1;
            versions
                .entry(id)
                .or_default()
                .insert((row["name"].as_str().unwrap_or("").to_owned(), updated_at));
            out.rows += 1;
        }
    }
    out.distinct_ids = counts.len();
    out.duplicates = counts
        .iter()
        .filter(|(_, count)| **count > 1)
        .map(|(id, count)| (*id, *count))
        .collect();
    out.excess_rows = out.duplicates.values().map(|count| count - 1).sum();

    let expected = dataset(expected);
    for (id, row) in &expected {
        let updated_at = row["updated_at"].as_str().unwrap_or("");
        let behind = out
            .cursor
            .as_deref()
            .is_some_and(|cursor| updated_at < cursor);
        let Some(seen) = versions.get(id) else {
            out.missing.push(*id);
            if behind {
                out.checkpoint_past_data.push(*id);
            }
            continue;
        };
        // The overwrite fixtures do not write `updated_at`.
        let current = (
            row["name"].as_str().unwrap_or("").to_owned(),
            has_cursor.then(|| updated_at.to_owned()),
        );
        if !seen.contains(&current) {
            out.stale.push(*id);
            if behind {
                out.checkpoint_past_data.push(*id);
            }
        }
    }
    out.unexpected = counts
        .keys()
        .filter(|id| !expected.contains_key(id))
        .copied()
        .collect();

    // Referenced data objects: every stream view, the inline history and the archived history.
    let mut referenced: BTreeSet<String> = view
        .iter()
        .filter_map(|object| object["path"].as_str().map(str::to_owned))
        .collect();
    staging_paths(&pointer["streams"], &mut referenced);
    staging_paths(&pointer["history"], &mut referenced);
    let mut head = pointer["archive_head"].clone();
    for _ in 0..10_000 {
        let Some(path) = head["path"].as_str() else {
            break;
        };
        let Some((_, body)) = store.objects.get(&format!("{}{path}", store.control)) else {
            break;
        };
        let segment: Value = serde_json::from_slice(body).expect("an archive segment is JSON");
        staging_paths(&segment, &mut referenced);
        head = if segment["parent"].is_null() {
            segment["previous"].clone()
        } else {
            segment["parent"].clone()
        };
    }
    let marker = format!("_runnel/staging/{pipeline}/");
    let staged: Vec<&String> = store
        .objects
        .keys()
        .filter(|name| name.contains(&marker))
        .collect();
    out.staged_objects = staged.len();
    out.orphans = staged
        .into_iter()
        .filter(|name| !referenced.contains(*name))
        .cloned()
        .collect();
    out
}
