//! Test-only: makes the destination of a store what the release before the version record left.
//!
//! The destination is first written by real runs of this build (version 3). This turns it into a
//! faithful version 2: every part of every view is written again, at the path the run gave it,
//! under the retired payload column; the schema document and identity are the ones the retired
//! mapping policy hashes to; every control object that names a part or another control object (the
//! commit record and the manifest of each run, a repartition record and its segments, the archive
//! segments, the pointer) names it as the release wrote it, with the generation, digest and size
//! the release recorded; the cursor a pipeline took over the view of another names the parts as
//! they were; and no version record is left. A migration then deletes parts that those records
//! still name, as it does in a real destination.
//!
//! The control objects are found by following the references from the pointer, so the store needs
//! no listing. A control object that changes gets a new generation, so the objects that name it
//! change in turn: the rewriting runs until nothing changes.

// Integration test binaries each use a subset of these helpers.
#![allow(dead_code)]

use std::collections::BTreeSet;
use std::time::Duration;

use runnel_core::commit::{
    CasResult, CommitControlPort, CommitPointer, ObjectRef, RunManifest, STEPS, ViewCursor,
    output_contract_version_path, parse_pointer_object, pointer_path, read_schema_document,
    record_output_schema, run_manifest_path, view_objects, view_segment_path,
};
use runnel_core::execution::{Compression, ObjectPort};
use runnel_core::mapping::{OutputIdentity, schema_document_identity};
use serde_json::{Value, json};

/// An object that was written again: the generation it had, and what it is now. `to` is the path
/// it has now, which is `path` except for a view segment: its path is the digest of its content,
/// so a segment with other content is another object.
struct Moved {
    path: String,
    to: String,
    from: u64,
    generation: u64,
    sha256: String,
    bytes: u64,
}

/// The same text with the policy of every identity document in it the retired one.
pub fn retire(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, inner) in map.iter_mut() {
                if key == "mapping_policy"
                    && let Some(policy) = inner.as_str()
                    && let Some(rest) = policy.strip_prefix(STEPS[0].policy.1)
                {
                    let (old, new) = STEPS[0].renames[0];
                    *inner =
                        Value::String(format!("{}{}", STEPS[0].policy.0, rest.replace(new, old)));
                } else {
                    retire(inner);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(retire),
        _ => {}
    }
}

/// In `value`, every reference that names `moved` (by path and generation, or by the uri a
/// manifest gives it and its generation) names what it is now.
fn rename_references(value: &mut Value, moved: &Moved) {
    match value {
        Value::Object(map) => {
            let generation = map.get("generation").and_then(Value::as_u64);
            let named = map.get("path").and_then(Value::as_str) == Some(moved.path.as_str())
                || map
                    .get("uri")
                    .and_then(Value::as_str)
                    .is_some_and(|uri| uri.ends_with(&moved.path));
            if named && generation == Some(moved.from) {
                if map.get("path").and_then(Value::as_str) == Some(moved.path.as_str()) {
                    map.insert("path".into(), json!(moved.to));
                }
                map.insert("generation".into(), json!(moved.generation));
                map.insert("sha256".into(), json!(moved.sha256));
                map.insert("bytes".into(), json!(moved.bytes));
            } else {
                map.values_mut()
                    .for_each(|inner| rename_references(inner, moved));
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| rename_references(item, moved)),
        _ => {}
    }
}

/// In `value`, every output identity `old` is `new`.
fn rename_identity(value: &mut Value, old: &Value, new: &Value) {
    if value == old {
        *value = new.clone();
        return;
    }
    match value {
        Value::Object(map) => map
            .values_mut()
            .for_each(|inner| rename_identity(inner, old, new)),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| rename_identity(item, old, new)),
        _ => {}
    }
}

/// The digest a view cursor holds over the objects it consumed, as the reader computes it.
fn consumed_digest(objects: &[ObjectRef]) -> String {
    let mut digest = runnel_core::digest::BodyDigest::new();
    for object in objects {
        digest.update(object.path.as_bytes());
        digest.update(&[0]);
        digest.update(&object.generation.to_be_bytes());
        digest.update(object.sha256.as_bytes());
        digest.update(&[0]);
    }
    digest.finalize_hex()
}

/// In `value`, every view cursor consumed the first objects of `origin`, named as they were.
fn retarget_cursors(value: &mut Value, origin: &[ObjectRef]) {
    match value {
        Value::Object(map) => {
            for (key, inner) in map.iter_mut() {
                if key == "token"
                    && let Some(text) = inner.as_str()
                    && let Ok(mut cursor) = serde_json::from_str::<ViewCursor>(text)
                    && let Some(consumed) = origin.get(..cursor.consumed_objects as usize)
                {
                    cursor.consumed_sha256 = consumed_digest(consumed);
                    *inner =
                        Value::String(serde_json::to_string(&cursor).expect("encode a cursor"));
                } else {
                    retarget_cursors(inner, origin);
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| retarget_cursors(item, origin)),
        _ => {}
    }
}

/// The digest in the name of a view segment (`pipelines/<id>/view-segments/<digest>.json`), or the
/// empty text for any other path.
fn digest_of_path(path: &str) -> String {
    path.rsplit_once("/view-segments/")
        .and_then(|(_, name)| name.strip_suffix(".json"))
        .unwrap_or_default()
        .to_owned()
}

/// The path of every reference to an object in `value`: a map with a path, a generation and a
/// digest.
fn collect_references(value: &Value, into: &mut BTreeSet<String>) {
    match value {
        Value::Object(map) => {
            if let (Some(path), Some(_), Some(_)) = (
                map.get("path").and_then(Value::as_str),
                map.get("generation").and_then(Value::as_u64),
                map.get("sha256").and_then(Value::as_str),
            ) {
                into.insert(path.to_owned());
            }
            map.values()
                .for_each(|inner| collect_references(inner, into));
        }
        Value::Array(items) => items.iter().for_each(|item| collect_references(item, into)),
        _ => {}
    }
}

/// Makes the destination in `store` that holds the pipelines `pipelines` what the release before
/// the version record left, and returns each part of their views as the run wrote it and as it is
/// now (the same path, another generation, digest and size).
///
/// `origin` is the view of the pipeline that the cursors of `pipelines` were taken over, in view
/// order, as it is named now: pass the second element of each pair this function returned for the
/// origin, or nothing when no pipeline of `pipelines` reads another's view.
///
/// # Panics
/// On any store or format failure: the fake is part of the test.
pub fn make_version_two<S: CommitControlPort + ObjectPort>(
    store: &mut S,
    pipelines: &[&str],
    origin: &[ObjectRef],
    timeout: Duration,
) -> Vec<(ObjectRef, ObjectRef)> {
    let mut moves: Vec<Moved> = Vec::new();
    let mut parts: Vec<(ObjectRef, ObjectRef)> = Vec::new();
    let mut identities: Vec<(Value, Value)> = Vec::new();

    // 1. The parts of every view and the identity they were written under.
    for id in pipelines {
        let Some(current) = store
            .read(&pointer_path(id), timeout)
            .expect("read the commit pointer")
        else {
            continue;
        };
        let pointer: CommitPointer = parse_pointer_object(&current).expect("decode the pointer");
        for (stream, view) in &pointer.streams {
            let mut document =
                read_schema_document(&mut *store, id, &view.identity.schema, timeout)
                    .expect("read the schema document")
                    .expect("the schema document is recorded");
            retire(&mut document);
            let identity = OutputIdentity {
                schema: schema_document_identity(&document).expect("the identity of the document"),
                format: view.identity.format.clone(),
            };
            record_output_schema(&mut *store, id, &identity, &document, timeout)
                .expect("record the retired schema document");
            identities.push((
                serde_json::to_value(&view.identity).expect("encode the identity"),
                serde_json::to_value(&identity).expect("encode the identity"),
            ));
            let objects = view_objects(&mut *store, id, stream, view, timeout)
                .expect("read the objects of the view");
            for object in &objects {
                let bytes = store
                    .read_output(object, 64 << 20, timeout)
                    .expect("read a part");
                let (old, new) = STEPS[0].renames[0];
                let (rewritten, records) = runnel_formats::rename_columns(
                    &object.path,
                    &bytes,
                    &[(new, old)],
                    STEPS[0].from,
                    Compression::Default,
                )
                .expect("write the part under the retired column");
                // The release wrote the part once, under the name the run gave it.
                assert!(
                    store
                        .delete_object_generation(&object.path, object.generation, timeout)
                        .expect("delete the part of the run"),
                    "the part {} is gone already",
                    object.path
                );
                let generation = store
                    .put(&object.path, rewritten.clone(), timeout)
                    .expect("store the version 2 part");
                let written = ObjectRef {
                    path: object.path.clone(),
                    generation,
                    sha256: runnel_core::digest::sha256_hex(&rewritten),
                    bytes: rewritten.len() as u64,
                    records,
                };
                moves.push(Moved {
                    path: object.path.clone(),
                    to: object.path.clone(),
                    from: object.generation,
                    generation,
                    sha256: written.sha256.clone(),
                    bytes: written.bytes,
                });
                parts.push((object.clone(), written));
            }
        }
    }
    assert!(!parts.is_empty(), "the runs wrote no part");
    let part_paths: BTreeSet<String> = parts
        .iter()
        .map(|(object, _)| object.path.clone())
        .collect();

    // 2. The control objects that name those parts, and the ones that name them in turn.
    let mut control: BTreeSet<String> = BTreeSet::new();
    for id in pipelines {
        let Some(current) = store
            .read(&pointer_path(id), timeout)
            .expect("read the commit pointer")
        else {
            continue;
        };
        let pointer: CommitPointer = parse_pointer_object(&current).expect("decode the pointer");
        let document: Value = serde_json::from_slice(&current.bytes).expect("the pointer is JSON");
        collect_references(&document, &mut control);
        // The manifest of a run is a projection of its record, named by the run, not by a
        // reference.
        for run in &pointer.history {
            control.insert(run_manifest_path(id, &run.run_id));
        }
    }
    let pointers: BTreeSet<String> = pipelines.iter().map(|id| pointer_path(id)).collect();
    let rewrite = |value: &mut Value, moves: &[Moved]| {
        for moved in moves {
            rename_references(value, moved);
        }
        for (old, new) in &identities {
            rename_identity(value, old, new);
        }
        retarget_cursors(value, origin);
    };
    for _ in 0..16 {
        let mut changed = false;
        // The set grows as the objects found name more objects.
        let mut seen: BTreeSet<String> = BTreeSet::new();
        let mut queue: Vec<String> = control.iter().cloned().collect();
        while let Some(path) = queue.pop() {
            if !seen.insert(path.clone()) || part_paths.contains(&path) || pointers.contains(&path)
            {
                continue;
            }
            let Ok(Some(object)) = store.read(&path, timeout) else {
                continue;
            };
            let Ok(mut value) = serde_json::from_slice::<Value>(&object.bytes) else {
                continue;
            };
            if !value.is_object() {
                continue;
            }
            let mut found = BTreeSet::new();
            collect_references(&value, &mut found);
            queue.extend(found.into_iter().filter(|path| !seen.contains(path)));
            let before = value.clone();
            rewrite(&mut value, &moves);
            if value == before {
                continue;
            }
            // The manifest of a run is the projection of its record, and a run that is replayed
            // compares it byte for byte with the projection it computes again: it is written in
            // the field order of its type, as the release wrote it, not in the order of a map.
            let bytes = if path.starts_with("runs/") {
                let manifest: RunManifest = serde_json::from_value(value.clone())
                    .expect("the manifest of a run is a manifest");
                serde_json::to_vec(&manifest).expect("encode a run manifest")
            } else {
                serde_json::to_vec(&value).expect("encode a control object")
            };
            let sha256 = runnel_core::digest::sha256_hex(&bytes);
            let segment_of = value
                .get("pipeline_id")
                .and_then(Value::as_str)
                .filter(|id| path == view_segment_path(id, &digest_of_path(&path)));
            let (to, generation) = if let Some(id) = segment_of {
                // The release wrote this segment under the digest of what it held then: the
                // segment as it was is replaced by one at the path of its new content.
                let to = view_segment_path(id, &sha256);
                let generation = store
                    .create_immutable(&to, bytes.clone(), timeout)
                    .expect("write a view segment again");
                assert!(
                    store
                        .delete_object_generation(&path, object.generation, timeout)
                        .expect("delete the view segment as it was"),
                    "the view segment {path} is gone already"
                );
                (to, generation)
            } else {
                let written = store
                    .compare_and_swap(&path, Some(object.generation), bytes.clone(), timeout)
                    .expect("write a control object again");
                let CasResult::Written { generation } = written else {
                    panic!("{path} changed while the fake was made");
                };
                (path.clone(), generation)
            };
            moves.push(Moved {
                path: path.clone(),
                to,
                from: object.generation,
                generation,
                sha256,
                bytes: bytes.len() as u64,
            });
            changed = true;
        }
        control.extend(seen);
        if !changed {
            break;
        }
    }

    // 3. The pointers are rewritten last: until then they name records that no longer hold their
    // digest.
    for id in pipelines {
        let path = pointer_path(id);
        let Some(current) = store.read(&path, timeout).expect("read the commit pointer") else {
            continue;
        };
        let mut document: Value =
            serde_json::from_slice(&current.bytes).expect("the pointer is JSON");
        rewrite(&mut document, &moves);
        let written = store
            .compare_and_swap(
                &path,
                Some(current.generation),
                serde_json::to_vec(&document).expect("encode the commit pointer"),
                timeout,
            )
            .expect("swap the commit pointer");
        assert!(matches!(written, CasResult::Written { .. }), "{written:?}");
    }

    // 4. The release before the version record kept none: remove the one the runs wrote.
    for id in pipelines {
        let marker_path = output_contract_version_path(id, 3);
        if let Some(marker) = store
            .read(&marker_path, timeout)
            .expect("read the version record")
        {
            assert!(
                store
                    .delete_object_generation(&marker_path, marker.generation, timeout)
                    .expect("delete the version record"),
                "the version record is gone already"
            );
        }
    }
    parts
}
