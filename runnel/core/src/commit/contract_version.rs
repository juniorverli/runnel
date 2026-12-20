//! The output contract version a destination's data was written under, the refusal of a run
//! against data of an older version, and the in-place migration of that data to the current one.
//!
//! The version of a pipeline's data is recorded in its control store, one immutable object per
//! version (`pipelines/<id>/output-contract/v<N>.json`, see [`record_output_contract_version`]).
//! A run records the current version before it writes anything, so the highest recorded version is
//! the version of the newest data. A control store with a commit pointer that holds a view and no
//! record at all was written by a build that did not record the version (object stores did not
//! before contract version 3), and that data is version 2. A control store with no pointer, or a
//! pointer that holds nothing, is new.
//!
//! A run, a repair and a companion refuse to write into data of an older version, with
//! `RNL-CONTRACT-MIGRATION-REQUIRED`, and `runnel-ops migrate` moves the data one version at a time
//! ([`STEPS`]). Nothing written under an older version is lost: object parts are rewritten under a
//! new commit and the superseded parts are deleted only after the new pointer is published, and a
//! table is changed with the destination's own `ALTER TABLE ... RENAME COLUMN`.
use super::moved_parts::{MovedPart, write_moved_part};
use super::{
    CasResult, CommitControlPort, CommitError, CommitPointer, MAX_POINTER_BYTES, ObjectRef,
    RunFailure, archive, pointer_bytes_ok, valid_segment,
};
use crate::mapping::OutputIdentity;
use crate::output_contract::{CONTRACT_VERSION, PAYLOAD_COLUMN, RETIRED_PAYLOAD_COLUMN};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// The code a run, a repair or a companion reports when the destination holds data of an older
/// output contract version.
pub const MIGRATION_REQUIRED: &str = "RNL-CONTRACT-MIGRATION-REQUIRED";

/// The code a run, a repair or a companion reports when the destination holds data of a newer
/// output contract version than this build writes. Nothing is written and nothing is migrated: the
/// hint says to upgrade this binary to the release that wrote the destination. Releases 0.1.8 and
/// 0.1.9 refuse such data as `control_state_invalid`, which carries no such hint.
pub const VERSION_NEWER: &str = "RNL-CONTRACT-VERSION-NEWER";

/// The code of a migration of a destination type that holds rows or files Runnel cannot move to
/// the current contract version.
pub const MIGRATION_UNSUPPORTED: &str = "RNL-CONTRACT-MIGRATION-UNSUPPORTED";

/// The code of a stream whose recorded output schema is missing, so its identity cannot be moved
/// to the current version without guessing.
pub const MIGRATION_IDENTITY_UNAVAILABLE: &str = "RNL-CONTRACT-MIGRATION-IDENTITY-UNAVAILABLE";

/// The command that migrates a destination, as the hint of [`MIGRATION_REQUIRED`] spells it.
pub const MIGRATION_COMMAND: &str = "runnel-ops migrate --pipeline <file>";

/// The most objects one stream's superseded record may name (`repair_replace`); a larger view is
/// migrated and its old parts stay, listed in the report as not deleted.
pub const MAX_DELETABLE_PARTS: usize = super::MAX_SUPERSEDED_OBJECTS;

/// One step of the migration path: how data written under contract version `from` becomes data of
/// version `to`. The path is the steps in order, so a later version is one more entry.
#[derive(Clone, Copy, Debug)]
pub struct Step {
    pub from: u32,
    pub to: u32,
    /// The columns the step renames, `(old name, new name)`.
    pub renames: &'static [(&'static str, &'static str)],
    /// The mapping policy of the output identity before the step and after it, by prefix. An
    /// identity document whose policy starts with the first is rewritten to start with the second.
    pub policy: (&'static str, &'static str),
}

/// Every step, oldest first. The last step ends at [`CONTRACT_VERSION`].
pub const STEPS: [Step; 1] = [Step {
    from: 2,
    to: 3,
    renames: &[(RETIRED_PAYLOAD_COLUMN, PAYLOAD_COLUMN)],
    policy: (
        "runnel-output-mapping-v9:",
        crate::mapping::MAPPING_POLICY_PREFIX,
    ),
}];

/// The step that starts at `version`, when there is one.
pub fn step_from(version: u32) -> Option<&'static Step> {
    STEPS.iter().find(|step| step.from == version)
}

/// What a control store says about the data it describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataVersion {
    /// No data has been written: the first run creates it under the current version.
    New,
    /// The data was written under this version.
    Version(u32),
}

/// `pipelines/<pipeline_id>/output-contract/v<version>.json`.
pub fn output_contract_version_path(pipeline_id: &str, version: u32) -> String {
    format!("pipelines/{pipeline_id}/output-contract/v{version}.json")
}

/// Read the version of the data of `pipeline_id`: the highest recorded version, else version 2 for
/// a pointer that holds a view of a build that recorded none, else [`DataVersion::New`].
///
/// # Errors
/// `InvalidPipelineId`, `InvalidPointer` for a pointer this build cannot read, and the store's
/// error for a read that failed.
pub fn read_data_version(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<DataVersion, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    // The version above the current one first, so data a newer build wrote is not taken for older
    // data: the highest recorded version is the version of the data. A destination this build
    // writes answers on the second read (the first misses), on every run.
    for version in (1..=CONTRACT_VERSION + 1).rev() {
        if store
            .read(&output_contract_version_path(pipeline_id, version), timeout)?
            .is_some()
        {
            return Ok(DataVersion::Version(version));
        }
    }
    let Some(pointer) = super::read_pointer_snapshot(store, pipeline_id, timeout)? else {
        return Ok(DataVersion::New);
    };
    let holds_data = !pointer.streams.is_empty()
        || !pointer.external_streams.is_empty()
        || !pointer.cursor_states.is_empty()
        || !pointer.history.is_empty()
        || pointer.archive_head.is_some()
        || !pointer.terminal_outcomes.is_empty();
    // Builds before contract version 3 recorded no version in an object store, and the version
    // they wrote is 2 (the baseline of 0.1.7).
    Ok(if holds_data {
        DataVersion::Version(2)
    } else {
        DataVersion::New
    })
}

/// Refuse to write into data of another version than [`CONTRACT_VERSION`], and record the current
/// version before the first write of a new destination. Called by every run path before it claims
/// the pipeline.
///
/// # Errors
/// `RunFailure::Execution(MIGRATION_REQUIRED)` for data of an older version,
/// `RunFailure::Execution(VERSION_NEWER)` for data of a newer one, and the store's errors.
pub fn require_current_contract(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), RunFailure> {
    match read_data_version(store, pipeline_id, timeout)? {
        DataVersion::New => {}
        DataVersion::Version(version) if version == CONTRACT_VERSION => return Ok(()),
        DataVersion::Version(version) if version < CONTRACT_VERSION => {
            let _ = version;
            return Err(RunFailure::Execution(MIGRATION_REQUIRED));
        }
        DataVersion::Version(_) => return Err(RunFailure::Execution(VERSION_NEWER)),
    }
    record_current_version(store, pipeline_id, timeout)?;
    Ok(())
}

/// The check of [`require_current_contract`] without its write: refuse data of another version
/// than [`CONTRACT_VERSION`], and record nothing, so a destination that holds nothing is left as
/// it is. A derived run (Runnel Transform, Runnel Enrich) calls it for its stage and for each
/// output pipeline `<stage>--<table>` before it reads, queries or calls a model, because the
/// nested run of an output reaches its own check only after that work is done.
///
/// # Errors
/// `RunFailure::Execution(MIGRATION_REQUIRED)` for data of an older version,
/// `RunFailure::Execution(VERSION_NEWER)` for data of a newer one, and the store's errors.
pub fn check_current_contract(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), RunFailure> {
    match read_data_version(store, pipeline_id, timeout)? {
        DataVersion::New => Ok(()),
        DataVersion::Version(version) if version == CONTRACT_VERSION => Ok(()),
        DataVersion::Version(version) if version < CONTRACT_VERSION => {
            Err(RunFailure::Execution(MIGRATION_REQUIRED))
        }
        DataVersion::Version(_) => Err(RunFailure::Execution(VERSION_NEWER)),
    }
}

fn record_current_version(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), CommitError> {
    record_version(store, pipeline_id, CONTRACT_VERSION, timeout)
}

/// Record `version` in the control store: one immutable object. A record that already exists is
/// left as it is. Unlike [`super::record_output_contract_version`] a record that cannot be written
/// is an error, because a destination whose version is not recorded would be read as version 2.
///
/// # Errors
/// `InvalidPipelineId` and `StoreFailure` when the record is neither written nor already there.
pub fn record_version(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    version: u32,
    timeout: Duration,
) -> Result<(), CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let path = output_contract_version_path(pipeline_id, version);
    if store.read(&path, timeout)?.is_some() {
        return Ok(());
    }
    let bytes = serde_json::to_vec(&serde_json::json!({"version": version}))
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    match store.create_immutable(&path, bytes, timeout) {
        Ok(_) => Ok(()),
        Err(_) => match store.read(&path, timeout)? {
            Some(_) => Ok(()),
            None => Err(CommitError::StoreFailure),
        },
    }
}

/// The file name without the `contract-<number>-` prefix of a rewritten part, `None` for a name
/// without it.
fn migrated_base(name: &str) -> Option<&str> {
    name.strip_prefix("contract-")
        .and_then(|rest| rest.split_once('-'))
        .filter(|(number, _)| !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        .map(|(_, rest)| rest)
}

/// Whether `path` names a part a migration wrote (see [`migrated_part_path`]). Such a part holds
/// the rows of the part it replaced under other column names, so its generation, digest and size
/// are not those the run that wrote the original recorded.
pub(crate) fn is_migrated_part(path: &str) -> bool {
    migrated_version(path).is_some()
}

/// Whether `uri`, the location a run's manifest names for an output, is where the part that a
/// migration replaced with `migrated_path` was: the uri ends with that part's path as it was
/// before any migration renamed it.
pub(crate) fn names_the_part_replaced_by(uri: &str, migrated_path: &str) -> bool {
    let (directory, name) = match migrated_path.rsplit_once('/') {
        Some((directory, name)) => (Some(directory), name),
        None => (None, migrated_path),
    };
    let Some(base) = migrated_base(name) else {
        return false;
    };
    match directory {
        Some(directory) => uri.ends_with(&format!("{directory}/{base}")),
        None => uri.ends_with(base),
    }
}

/// The paths the part at `path`, which a migration to `version` wrote, can have had before it, the
/// newest first: the name without the prefix, then the name an earlier migration gave it.
pub(crate) fn paths_before(path: &str, version: u32) -> Vec<String> {
    let (directory, name) = match path.rsplit_once('/') {
        Some((directory, name)) => (Some(directory), name),
        None => (None, path),
    };
    let base = migrated_base(name).unwrap_or(name);
    let place = |file: &str| match directory {
        Some(directory) => format!("{directory}/{file}"),
        None => file.to_owned(),
    };
    let mut paths: Vec<String> = STEPS
        .iter()
        .filter(|step| step.to < version)
        .rev()
        .map(|step| place(&format!("contract-{}-{base}", step.to)))
        .collect();
    paths.push(place(base));
    paths
}

/// The contract version a migration gave the part at `path` (`contract-<version>-...`), `None` for
/// a part no migration wrote.
pub(crate) fn migrated_version(path: &str) -> Option<u32> {
    let name = path.rsplit('/').next().unwrap_or(path);
    let (number, _) = name.strip_prefix("contract-")?.split_once('-')?;
    if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    number.parse().ok()
}

/// The name a rewritten part takes under `version`: the file name of `path` with the prefix
/// `contract-<version>-`, replacing the prefix of an earlier migration. The directory stays, so the
/// part keeps its place in the staging layout and its partition date.
pub fn migrated_part_path(path: &str, version: u32) -> String {
    let (directory, name) = match path.rsplit_once('/') {
        Some((directory, name)) => (Some(directory), name),
        None => (None, path),
    };
    let base = migrated_base(name).unwrap_or(name);
    match directory {
        Some(directory) => format!("{directory}/contract-{version}-{base}"),
        None => format!("contract-{version}-{base}"),
    }
}

/// The identity document `document` becomes under `step`: every `mapping_policy` that starts with
/// the step's old policy now starts with the new one, and names the renamed columns by their new
/// names. `None` when no policy of the document does,
/// that is when the document is not of the step's `from` version.
pub fn migrate_identity_document(document: &Value, step: &Step) -> Option<Value> {
    let mut changed = false;
    let migrated = rewrite_policy(document, step, &mut changed);
    changed.then_some(migrated)
}

fn rewrite_policy(value: &Value, step: &Step, changed: &mut bool) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| {
                    let rewritten = match (key.as_str(), value) {
                        ("mapping_policy", Value::String(policy))
                            if policy.starts_with(step.policy.0) =>
                        {
                            *changed = true;
                            // The policy text names the payload column, so a renamed column is
                            // renamed in it too: the result is the policy the new build writes.
                            let mut rest = policy[step.policy.0.len()..].to_owned();
                            for (from, to) in step.renames {
                                rest = rest.replace(from, to);
                            }
                            Value::String(format!("{}{rest}", step.policy.1))
                        }
                        _ => rewrite_policy(value, step, changed),
                    };
                    (key.clone(), rewritten)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| rewrite_policy(item, step, changed))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// How one stream of an object destination stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamMigration {
    pub stream: String,
    /// The view already holds the current version; nothing was or would be rewritten.
    pub already_current: bool,
    pub parts: u64,
    pub bytes: u64,
    pub records: u64,
    /// The parts that were written under the new names (zero on a dry run).
    pub parts_rewritten: u64,
    /// The superseded parts that were deleted after the new pointer was published.
    pub parts_deleted: u64,
    /// The superseded parts that stay because the view is larger than a deletion record holds.
    pub parts_kept: u64,
}

/// The result of [`migrate_object_streams`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectMigration {
    pub streams: Vec<StreamMigration>,
    /// The generation of the pointer after the swap; `None` when nothing was swapped.
    pub pointer_generation: Option<u64>,
    /// The superseded parts of an earlier attempt that this call deleted: an attempt that
    /// published the pointer and stopped before the deletion leaves them, and the streams of this
    /// call are all current by then, so no stream reports them.
    pub parts_settled: u64,
}

/// The rewrite of one part: the bytes of the part under the step and the rows they hold, or an
/// error that stops the migration with nothing published. `path` is the old path of the part, whose
/// extension names its format. A part that holds another number of rows than its reference names
/// stops the migration.
pub type PartRewrite<'a> =
    dyn FnMut(&str, &[u8], &Step) -> Result<(Vec<u8>, u64), CommitError> + 'a;

/// Move every object view of `pipeline_id` one step: rewrite each part, write the new parts under
/// their new names (`objects_port` writes data objects by their full names, `store` holds the
/// control records and reads, verifies and deletes data objects as a run does), move the view's identity, publish the pointer with one swap, then delete the
/// superseded parts. Resumable: the new names are fixed, a part that exists already is verified and
/// reused, and a view that already has the new identity is skipped.
///
/// With `dry_run` nothing is written or deleted and the counts are those of the view.
///
/// # Errors
/// `LeaseAlreadyHeld` while a run holds the pipeline, `InvalidPointer`, and the store's errors. A
/// stream whose recorded output schema is missing fails with `InvalidPreparedOutput` before any
/// write.
pub fn migrate_object_streams<S: CommitControlPort, O: crate::execution::ObjectPort>(
    store: &mut S,
    objects_port: &mut O,
    pipeline_id: &str,
    step: &Step,
    rewrite: &mut PartRewrite<'_>,
    dry_run: bool,
    timeout: Duration,
) -> Result<ObjectMigration, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let pointer_path = super::pointer_path(pipeline_id);
    for _ in 0..5 {
        let Some(observed) = store.read(&pointer_path, timeout)? else {
            return Ok(ObjectMigration::default());
        };
        if !pointer_bytes_ok(observed.generation, observed.bytes.len()) {
            return Err(CommitError::InvalidPointer);
        }
        let mut pointer = super::object_revision::decode_pointer_for_write(&observed.bytes, store)?;
        if pointer.active_run.is_some() {
            return Err(CommitError::LeaseAlreadyHeld);
        }
        let mut report = ObjectMigration::default();
        let mut identities: BTreeMap<String, OutputIdentity> = BTreeMap::new();
        let mut replaced: Vec<(String, Vec<ObjectRef>)> = Vec::new();
        // Each superseded part with the part that took its place.
        let mut moved: BTreeMap<String, ObjectRef> = BTreeMap::new();
        let streams = pointer.streams.keys().cloned().collect::<Vec<_>>();
        for stream in streams {
            let view = pointer.streams[&stream].clone();
            let Some(old_document) = read_unverified_schema_document(
                store,
                pipeline_id,
                &view.identity.schema,
                timeout,
            )?
            else {
                return Err(CommitError::InvalidPreparedOutput);
            };
            let Some(new_document) = migrate_identity_document(&old_document, step) else {
                // The recorded schema is already the new one: the view was migrated.
                let objects = super::view_objects(store, pipeline_id, &stream, &view, timeout)?;
                report.streams.push(StreamMigration {
                    stream,
                    already_current: true,
                    parts: objects.len() as u64,
                    bytes: objects.iter().map(|object| object.bytes).sum(),
                    records: objects.iter().map(|object| object.records).sum(),
                    parts_rewritten: 0,
                    parts_deleted: 0,
                    parts_kept: 0,
                });
                continue;
            };
            let Some(new_schema) = crate::mapping::schema_document_identity(&new_document) else {
                return Err(CommitError::InvalidPreparedOutput);
            };
            let new_identity = OutputIdentity {
                schema: new_schema,
                format: view.identity.format.clone(),
            };
            let old_objects = super::view_objects(store, pipeline_id, &stream, &view, timeout)?;
            let mut entry = StreamMigration {
                stream: stream.clone(),
                already_current: false,
                parts: old_objects.len() as u64,
                bytes: old_objects.iter().map(|object| object.bytes).sum(),
                records: old_objects.iter().map(|object| object.records).sum(),
                parts_rewritten: 0,
                parts_deleted: 0,
                parts_kept: 0,
            };
            if dry_run {
                report.streams.push(entry);
                continue;
            }
            let mut new_objects = Vec::with_capacity(old_objects.len());
            for old in &old_objects {
                let bytes = store.read_output(old, super::MAX_OBJECT_BYTES, timeout)?;
                let (rewritten, rows) = rewrite(&old.path, &bytes, step)?;
                drop(bytes);
                if rows != old.records {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                let new_path = migrated_part_path(&old.path, step.to);
                let new_part = write_part(
                    store,
                    objects_port,
                    new_path,
                    rewritten,
                    old.records,
                    timeout,
                )?;
                // Written for good before the pointer is published: the records written before
                // the migration name the old part, which is deleted, and find the new one here.
                write_moved_part(
                    store,
                    &MovedPart::new_record(
                        pipeline_id,
                        step.to,
                        &stream,
                        old,
                        &new_part,
                        (&view.identity, &new_identity),
                    ),
                    timeout,
                )?;
                new_objects.push(new_part);
                entry.parts_rewritten += 1;
            }
            super::record_output_schema(store, pipeline_id, &new_identity, &new_document, timeout)?;
            let mut next = view.clone();
            next.identity = new_identity.clone();
            next.objects = new_objects.clone();
            next.segments = Vec::new();
            identities.insert(stream.clone(), new_identity);
            pointer.streams.insert(stream.clone(), next);
            moved.extend(
                old_objects
                    .iter()
                    .map(|old| old.path.clone())
                    .zip(new_objects),
            );
            replaced.push((stream, old_objects));
            report.streams.push(entry);
        }
        if dry_run {
            return Ok(report);
        }
        if replaced.is_empty() {
            // Every view is current: an earlier attempt published the pointer, and may have
            // stopped before it deleted the parts it superseded, which its record still names.
            report.parts_settled =
                settle_superseded_parts(store, pipeline_id, step.to, timeout)?.len() as u64;
            return Ok(report);
        }
        // The superseded parts are written down before the swap and deleted after it, so a process
        // that stops between the two leaves the record and the next run finishes the deletion.
        // A reader of the history reads the parts of a run by their references, so the entries
        // that name a superseded part name the part that took its place.
        for run in &mut pointer.history {
            for object in &mut run.objects {
                if let Some(part) = moved.get(&object.path) {
                    *object = part.clone();
                }
            }
        }
        write_superseded_parts(store, pipeline_id, step.to, &replaced, timeout)?;
        segment_stream_views(store, pipeline_id, &mut pointer, timeout)?;
        archive::archive_overflow(store, pipeline_id, &mut pointer, timeout)?;
        let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        match store.compare_and_swap(&pointer_path, Some(observed.generation), bytes, timeout)? {
            CasResult::Written { generation } => {
                report.pointer_generation = Some(generation);
            }
            CasResult::Conflict => continue,
        }
        let gone = settle_superseded_parts(store, pipeline_id, step.to, timeout)?;
        for entry in &mut report.streams {
            let Some((_, old)) = replaced.iter().find(|(stream, _)| *stream == entry.stream) else {
                continue;
            };
            entry.parts_deleted = old
                .iter()
                .filter(|object| gone.contains(&object.path))
                .count() as u64;
            entry.parts_kept = old.len() as u64 - entry.parts_deleted;
        }
        // Parts an earlier attempt left, which no stream of this call replaced.
        let counted: u64 = report.streams.iter().map(|entry| entry.parts_deleted).sum();
        report.parts_settled = (gone.len() as u64).saturating_sub(counted);
        return Ok(report);
    }
    Err(CommitError::ConcurrentModification)
}

/// The streams of `pipeline_id` whose recorded output schema cannot be read, so their identity
/// cannot be moved to the next version without guessing. Reads only.
///
/// # Errors
/// `InvalidPipelineId`, `InvalidPointer` and the store's errors.
pub fn identity_unavailable_streams(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<Vec<String>, CommitError> {
    let Some(pointer) = super::read_pointer_snapshot(store, pipeline_id, timeout)? else {
        return Ok(Vec::new());
    };
    let mut missing = Vec::new();
    for (stream, view) in &pointer.streams {
        if read_unverified_schema_document(store, pipeline_id, &view.identity.schema, timeout)?
            .is_none()
        {
            missing.push(stream.clone());
        }
    }
    Ok(missing)
}

fn segment_stream_views(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    pointer: &mut CommitPointer,
    timeout: Duration,
) -> Result<(), CommitError> {
    super::segment_stream_views(store, pipeline_id, pointer, timeout)
}

/// The parts a migration superseded and has not yet deleted, outside the commit pointer.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct SupersededParts {
    schema_version: u32,
    pipeline_id: String,
    to_version: u32,
    objects: Vec<ObjectRef>,
}

fn superseded_parts_path(pipeline_id: &str, to_version: u32) -> String {
    format!("pipelines/{pipeline_id}/contract-migration-v{to_version}-superseded.json")
}

fn read_superseded_parts(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    to_version: u32,
    timeout: Duration,
) -> Result<Option<(SupersededParts, u64)>, CommitError> {
    let Some(object) = store.read(&superseded_parts_path(pipeline_id, to_version), timeout)? else {
        return Ok(None);
    };
    let record: SupersededParts =
        serde_json::from_slice(&object.bytes).map_err(|_| CommitError::InvalidManifest)?;
    if record.schema_version != 1
        || record.pipeline_id != pipeline_id
        || record.to_version != to_version
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok(Some((record, object.generation)))
}

/// Write the old parts down before the pointer swap. A view of more parts than a record may name
/// keeps its old parts, which no record lists.
fn write_superseded_parts(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    to_version: u32,
    replaced: &[(String, Vec<ObjectRef>)],
    timeout: Duration,
) -> Result<(), CommitError> {
    let existing = read_superseded_parts(store, pipeline_id, to_version, timeout)?;
    let expected = existing.as_ref().map(|(_, generation)| *generation);
    let mut record = existing.map_or_else(
        || SupersededParts {
            schema_version: 1,
            pipeline_id: pipeline_id.to_owned(),
            to_version,
            objects: Vec::new(),
        },
        |(record, _)| record,
    );
    let mut known = record
        .objects
        .iter()
        .map(|object| object.path.clone())
        .collect::<std::collections::HashSet<_>>();
    for (_, old_objects) in replaced {
        if record.objects.len() + old_objects.len() > MAX_DELETABLE_PARTS {
            continue;
        }
        for object in old_objects {
            if known.insert(object.path.clone()) {
                record.objects.push(object.clone());
            }
        }
    }
    if record.objects.is_empty() {
        return Ok(());
    }
    let bytes = serde_json::to_vec(&record).map_err(|_| CommitError::InvalidManifest)?;
    match store.compare_and_swap(
        &superseded_parts_path(pipeline_id, to_version),
        expected,
        bytes,
        timeout,
    )? {
        CasResult::Written { .. } => Ok(()),
        CasResult::Conflict => Err(CommitError::ConcurrentModification),
    }
}

/// Delete the parts of the record that no view of the pointer holds, then empty the record. The
/// paths whose parts are gone (deleted now or before) are returned. A store that cannot delete
/// objects leaves the record and returns nothing.
///
/// # Errors
/// The store's errors for a read, a delete or the write of the record.
pub fn settle_superseded_parts(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    to_version: u32,
    timeout: Duration,
) -> Result<std::collections::HashSet<String>, CommitError> {
    let mut gone = std::collections::HashSet::new();
    let Some((record, generation)) =
        read_superseded_parts(store, pipeline_id, to_version, timeout)?
    else {
        return Ok(gone);
    };
    if record.objects.is_empty() || !store.collects_objects() {
        return Ok(gone);
    }
    let held = match super::read_pointer_snapshot(store, pipeline_id, timeout)? {
        Some(pointer) => {
            let mut held = std::collections::HashSet::new();
            // The archived history names the parts of its runs and cannot be rewritten in place.
            // It does not hold the superseded parts: a reader that finds one gone follows the
            // record of the move (`moved_parts`) to the part that took its place.
            for (stream, view) in &pointer.streams {
                for object in super::view_objects(store, pipeline_id, stream, view, timeout)? {
                    held.insert(object.path);
                }
            }
            held
        }
        None => std::collections::HashSet::new(),
    };
    for object in &record.objects {
        if held.contains(&object.path) {
            continue;
        }
        store.delete_object_generation(&object.path, object.generation, timeout)?;
        gone.insert(object.path.clone());
    }
    let emptied = SupersededParts {
        objects: record
            .objects
            .iter()
            .filter(|object| held.contains(&object.path))
            .cloned()
            .collect(),
        ..record
    };
    let bytes = serde_json::to_vec(&emptied).map_err(|_| CommitError::InvalidManifest)?;
    match store.compare_and_swap(
        &superseded_parts_path(pipeline_id, to_version),
        Some(generation),
        bytes,
        timeout,
    )? {
        CasResult::Written { .. } => Ok(gone),
        CasResult::Conflict => Err(CommitError::ConcurrentModification),
    }
}

/// Write `data` at `path` and return its reference. A part already there (an earlier attempt that
/// stopped before the swap) is reused. The part is read back and verified against the bytes either
/// way, before anything is deleted.
fn write_part<S: CommitControlPort, O: crate::execution::ObjectPort>(
    store: &mut S,
    objects_port: &mut O,
    path: String,
    data: Vec<u8>,
    records: u64,
    timeout: Duration,
) -> Result<ObjectRef, CommitError> {
    let bytes = data.len() as u64;
    let sha256 = crate::digest::sha256_hex(&data);
    let generation = match objects_port.put(&path, data, timeout) {
        Ok(generation) if generation > 0 => generation,
        Ok(_) => return Err(CommitError::StoreFailure),
        Err(_) => {
            store
                .list_objects(&path, 8, timeout)?
                .into_iter()
                .find(|object| object.path == path && object.generation > 0)
                .ok_or(CommitError::StoreFailure)?
                .generation
        }
    };
    let reference = ObjectRef {
        path,
        generation,
        sha256,
        bytes,
        records,
    };
    // The old part is deleted once the pointer names this one, and no store's `put` hands back what
    // it stored: the part is read back and hashed, so that bytes a store altered, or lost, silently
    // are found while the old part is still there.
    store.verify_output(&reference, timeout)?;
    Ok(reference)
}

/// The recorded output schema document of `schema_identity`, read without checking that it hashes
/// to its name: a document recorded under an earlier contract version hashes by the rules of that
/// version.
fn read_unverified_schema_document(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    schema_identity: &str,
    timeout: Duration,
) -> Result<Option<Value>, CommitError> {
    super::read_schema_document_unverified(store, pipeline_id, schema_identity, timeout)
}

/// The result of [`adopt_external_identities`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExternalMigration {
    /// The streams whose table reference held another identity, and now hold the current one.
    pub streams: Vec<String>,
    /// The streams already at the current identity.
    pub already_current: Vec<String>,
    pub pointer_generation: Option<u64>,
}

/// Refuse while a run holds the pipeline. `runnel-ops migrate` of a table destination calls it
/// before it renames a column: the identities are moved only when no run holds the pipeline, and
/// a rename made first would leave the tables under a run that is still writing.
///
/// # Errors
/// `LeaseAlreadyHeld` while the pointer holds an active run, `InvalidPointer`, and the store's
/// errors. A pipeline with no pointer holds no run.
pub fn require_no_active_run(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let Some(observed) = store.read(&super::pointer_path(pipeline_id), timeout)? else {
        return Ok(());
    };
    if !pointer_bytes_ok(observed.generation, observed.bytes.len()) {
        return Err(CommitError::InvalidPointer);
    }
    let pointer = super::object_revision::decode_pointer_for_write(&observed.bytes, store)?;
    if pointer.active_run.is_some() {
        return Err(CommitError::LeaseAlreadyHeld);
    }
    Ok(())
}

/// The document `from` names, with the names of `renames` replaced, when it hashes to `to`: the
/// proof that the identity `to` differs from `from` by the rename of the step alone.
fn renamed_document(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    from: &str,
    to: &str,
    renames: &[(&str, &str)],
    timeout: Duration,
) -> Result<Option<Value>, CommitError> {
    let Some(mut document) = super::read_schema_document(store, pipeline_id, from, timeout)? else {
        return Ok(None);
    };
    rename_names(&mut document, renames);
    Ok(
        (crate::mapping::schema_document_identity(&document).as_deref() == Some(to))
            .then_some(document),
    )
}

/// Every key and every string value of `value` that is one of the old names of `renames`, renamed.
fn rename_names(value: &mut Value, renames: &[(&str, &str)]) {
    match value {
        Value::String(text) => {
            if let Some(pair) = renames.iter().find(|pair| pair.0 == text.as_str()) {
                *text = pair.1.to_owned();
            }
        }
        Value::Array(items) => {
            for item in items {
                rename_names(item, renames);
            }
        }
        Value::Object(map) => {
            let entries = std::mem::take(map);
            for (key, mut inner) in entries {
                rename_names(&mut inner, renames);
                let key = match renames.iter().find(|pair| pair.0 == key.as_str()) {
                    Some(pair) => pair.1.to_owned(),
                    None => key,
                };
                map.insert(key, inner);
            }
        }
        _ => {}
    }
}

/// Move the identity of every external table stream to the identity of the current contract
/// version. The format always moves: the typed columns are the same, so only the format changes.
/// The schema identity moves only for a destination whose identity hashes the control columns too
/// (a table destination whose identity is the hash of the output schema, which holds the payload
/// column), and only when the recorded schema document of the stream's identity, with the names of
/// `renames` replaced, hashes to the current schema identity. Any other difference leaves the
/// schema identity as it was, and the commit protocol's own evolution check decides. The renamed
/// document is recorded under the current identity. One swap of the pointer, refused while a run
/// holds the pipeline. With `dry_run` nothing is written.
///
/// # Errors
/// `LeaseAlreadyHeld`, `InvalidPointer`, `PointerTooLarge`, `ConcurrentModification` after five
/// lost swaps, and the store's errors.
pub fn adopt_external_identities(
    store: &mut (impl CommitControlPort + ?Sized),
    pipeline_id: &str,
    identity: &OutputIdentity,
    renames: &[(&str, &str)],
    dry_run: bool,
    timeout: Duration,
) -> Result<ExternalMigration, CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPipelineId);
    }
    let pointer_path = super::pointer_path(pipeline_id);
    for _ in 0..5 {
        let Some(observed) = store.read(&pointer_path, timeout)? else {
            return Ok(ExternalMigration::default());
        };
        if !pointer_bytes_ok(observed.generation, observed.bytes.len()) {
            return Err(CommitError::InvalidPointer);
        }
        let mut pointer = super::object_revision::decode_pointer_for_write(&observed.bytes, store)?;
        if pointer.active_run.is_some() {
            return Err(CommitError::LeaseAlreadyHeld);
        }
        let mut report = ExternalMigration::default();
        let mut documents: Vec<Value> = Vec::new();
        for (stream, view) in &mut pointer.external_streams {
            let document = if view.identity.schema == identity.schema {
                None
            } else {
                renamed_document(
                    store,
                    pipeline_id,
                    &view.identity.schema,
                    &identity.schema,
                    renames,
                    timeout,
                )?
            };
            if view.identity.format == identity.format && document.is_none() {
                report.already_current.push(stream.clone());
                continue;
            }
            view.identity.format.clone_from(&identity.format);
            if let Some(document) = document {
                view.identity.schema.clone_from(&identity.schema);
                documents.push(document);
            }
            report.streams.push(stream.clone());
        }
        if report.streams.is_empty() || dry_run {
            return Ok(report);
        }
        let bytes = serde_json::to_vec(&pointer).map_err(|_| CommitError::InvalidPointer)?;
        if bytes.len() > MAX_POINTER_BYTES {
            return Err(CommitError::PointerTooLarge);
        }
        // The documents first: the pointer then names an identity whose document is stored.
        for document in &documents {
            super::record_output_schema(store, pipeline_id, identity, document, timeout)?;
        }
        match store.compare_and_swap(&pointer_path, Some(observed.generation), bytes, timeout)? {
            CasResult::Written { generation } => {
                report.pointer_generation = Some(generation);
                return Ok(report);
            }
            CasResult::Conflict => {}
        }
    }
    Err(CommitError::ConcurrentModification)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/contract_version/tests.rs"]
mod tests;
