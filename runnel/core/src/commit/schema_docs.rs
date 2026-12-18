//! Output schema documents: the document each GCS output identity hashes, recorded under
//! `pipelines/<pipeline>/schemas/<schema identity>.json`, so a later run whose destination
//! schema only adds optional columns can show that it continues the same view.
use super::{
    CommitControlPort, CommitError, CommitPointer, PreparedStream, WriteMode, valid_segment,
};
use crate::mapping::OutputIdentity;
use serde_json::Value;

/// The largest schema document recorded.
const MAX_SCHEMA_DOCUMENT_BYTES: usize = 1024 * 1024;

fn schema_document_path(pipeline_id: &str, schema_identity: &str) -> Result<String, CommitError> {
    if !valid_segment(pipeline_id)
        || schema_identity.len() != 64
        || !schema_identity.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(format!(
        "pipelines/{pipeline_id}/schemas/{schema_identity}.json"
    ))
}

/// Record, in the pipeline's control store, that output was written under output contract
/// `version`. One immutable object per version, created at the first run of a build that writes
/// it, so a reader of the control store sees the versions a pipeline's data was written under
/// and when each began. Best effort like the schema documents: a store that cannot take it only
/// leaves the version unrecorded; the rows carry the same columns either way.
pub fn record_output_contract_version(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    version: u32,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    if !valid_segment(pipeline_id) {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let path = format!("pipelines/{pipeline_id}/output-contract/v{version}.json");
    if store.read(&path, timeout)?.is_some() {
        return Ok(());
    }
    let bytes = serde_json::to_vec(&serde_json::json!({"version": version}))
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    let _ = store.create_immutable(&path, bytes, timeout);
    Ok(())
}

/// Record the document `identity.schema` hashes (create-if-absent; an existing document must
/// be the same bytes). A document that does not hash to the identity is refused.
pub fn record_output_schema(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    identity: &OutputIdentity,
    document: &Value,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    if crate::mapping::schema_document_identity(document).as_deref()
        != Some(identity.schema.as_str())
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let path = schema_document_path(pipeline_id, &identity.schema)?;
    let bytes = crate::mapping::schema_document_bytes(document)
        .map_err(|_| CommitError::InvalidPreparedOutput)?;
    if bytes.len() > MAX_SCHEMA_DOCUMENT_BYTES {
        return Err(CommitError::InvalidPreparedOutput);
    }
    if store
        .read(&path, timeout)?
        .is_some_and(|existing| existing.bytes == bytes)
    {
        return Ok(());
    }
    match store.create_immutable(&path, bytes.clone(), timeout) {
        Ok(_) => Ok(()),
        Err(_) => match store.read(&path, timeout)? {
            Some(existing) if existing.bytes == bytes => Ok(()),
            _ => Err(CommitError::StoreFailure),
        },
    }
}

pub fn read_schema_document<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    schema_identity: &str,
    timeout: std::time::Duration,
) -> Result<Option<Value>, CommitError> {
    let path = schema_document_path(pipeline_id, schema_identity)?;
    let Some(object) = store.read(&path, timeout)? else {
        return Ok(None);
    };
    // A document that is too large, does not parse, or does not hash to its name is not this
    // identity's: evolution is then not shown, and the view stays strict.
    if object.bytes.len() > MAX_SCHEMA_DOCUMENT_BYTES {
        return Ok(None);
    }
    let Ok(document) = serde_json::from_slice::<Value>(&object.bytes) else {
        return Ok(None);
    };
    if crate::mapping::schema_document_identity(&document).as_deref() != Some(schema_identity) {
        return Ok(None);
    }
    Ok(Some(document))
}

// A one-time transition between the two fingerprints derived from the same configuration.
// The paths bind the full old and new output schemas. Both documents must still match their
// hashes and have identical physical output policy before the transition can be used.
const SCOPE_TUNING_TRANSITION: &[u8] = b"partition-scope-tuning-v1";

fn scope_tuning_transition_path(
    pipeline_id: &str,
    previous: &OutputIdentity,
    current: &OutputIdentity,
) -> Result<String, CommitError> {
    schema_document_path(pipeline_id, &previous.schema)?;
    let current = schema_document_path(pipeline_id, &current.schema)?;
    Ok(format!("{current}.from-{}", previous.schema))
}

fn record_scope_tuning_transition(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    previous: &OutputIdentity,
    current: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    let path = scope_tuning_transition_path(pipeline_id, previous, current)?;
    match store.create_immutable(&path, SCOPE_TUNING_TRANSITION.to_vec(), timeout) {
        Ok(_) => Ok(()),
        Err(_) => match store.read(&path, timeout)? {
            Some(existing) if existing.bytes == SCOPE_TUNING_TRANSITION => Ok(()),
            _ => Err(CommitError::StoreFailure),
        },
    }
}

/// `preflight` under `identity`; when the committed view was written under one of `predecessors`
/// (the forms of the same composition an earlier release wrote), the transition is recorded once
/// and `preflight` runs again under `identity`.
pub(crate) fn preflight_with_scope_tuning<S: CommitControlPort, T>(
    store: &mut S,
    pipeline_id: &str,
    identity: &OutputIdentity,
    predecessors: &[OutputIdentity],
    timeout: std::time::Duration,
    preflight: impl Fn(&mut S, &OutputIdentity) -> Result<T, CommitError>,
) -> Result<T, CommitError> {
    match preflight(store, identity) {
        Err(CommitError::AppendIdentityMismatch) if !predecessors.is_empty() => {
            for predecessor in predecessors {
                match preflight(store, predecessor) {
                    Ok(_) => {
                        record_scope_tuning_transition(
                            store,
                            pipeline_id,
                            predecessor,
                            identity,
                            timeout,
                        )?;
                        return preflight(store, identity);
                    }
                    Err(CommitError::AppendIdentityMismatch) => {}
                    Err(error) => return Err(error),
                }
            }
            Err(CommitError::AppendIdentityMismatch)
        }
        result => result,
    }
}

/// Whether a GCS view written under `previous` may be continued under `current`: the same
/// output format, both schema documents recorded, and either `current` only adds optional columns
/// ([`crate::mapping::additive_schema_change`]) or the store holds a verified tuning transition.
/// A missing document keeps the pipeline strict.
pub fn evolution_allowed<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    previous: &OutputIdentity,
    current: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<bool, CommitError> {
    let named =
        |identity: &OutputIdentity| schema_document_path(pipeline_id, &identity.schema).is_ok();
    if previous.format != current.format
        || previous.schema == current.schema
        || !named(previous)
        || !named(current)
    {
        return Ok(false);
    }
    let Some(old) = read_schema_document(store, pipeline_id, &previous.schema, timeout)? else {
        return Ok(false);
    };
    let Some(new) = read_schema_document(store, pipeline_id, &current.schema, timeout)? else {
        return Ok(false);
    };
    if crate::mapping::additive_schema_change(&old, &new) {
        return Ok(true);
    }
    if super::drift::drift_transition_approved(
        store,
        pipeline_id,
        previous,
        current,
        &old,
        &new,
        timeout,
    )? {
        return Ok(true);
    }
    if !same_columns_under_composition(&old, &new) || !tuning_policy(&old) || !tuning_policy(&new) {
        return Ok(false);
    }
    let path = scope_tuning_transition_path(pipeline_id, previous, current)?;
    Ok(store
        .read(&path, timeout)?
        .is_some_and(|proof| proof.bytes == SCOPE_TUNING_TRANSITION))
}

/// Whether the schema document is a partition composition whose identity an earlier release
/// computed another way: the policies a one-time transition may join.
fn tuning_policy(document: &Value) -> bool {
    matches!(
        document["composition"]["policy"].as_str(),
        Some(
            "partition-scope-composition-v3"
                | "partition-scope-composition-v4"
                | "partition-record-composition-v1"
        )
    )
}

/// Whether a view that an operator state reset released may continue under `current`. The
/// output format must match, both schema documents must be recorded, and both must be
/// partition-composed with the same `mapping_policy` and `base_output`: the columns and their
/// policy stay the same, and only the partition composition may differ (the scope, config and
/// definition a stream reads). That is the difference between a window backfill and its live
/// continuation. A missing or unreadable document refuses, so the view stays strict.
pub fn reset_adoption_allowed<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    released: &OutputIdentity,
    current: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<bool, CommitError> {
    let named =
        |identity: &OutputIdentity| schema_document_path(pipeline_id, &identity.schema).is_ok();
    if released.format != current.format
        || released.schema == current.schema
        || !named(released)
        || !named(current)
    {
        return Ok(false);
    }
    let Some(old) = read_schema_document(store, pipeline_id, &released.schema, timeout)? else {
        return Ok(false);
    };
    let Some(new) = read_schema_document(store, pipeline_id, &current.schema, timeout)? else {
        return Ok(false);
    };
    Ok(same_columns_under_composition(&old, &new))
}

/// Whether two schema documents are partition compositions (exactly `mapping_policy`,
/// `base_output` and `composition`) whose policy and base output are equal.
fn same_columns_under_composition(old: &Value, new: &Value) -> bool {
    const KEYS: [&str; 3] = ["mapping_policy", "base_output", "composition"];
    let composed = |document: &Value| {
        document.as_object().is_some_and(|map| {
            map.len() == KEYS.len() && KEYS.iter().all(|key| map.contains_key(*key))
        })
    };
    composed(old)
        && composed(new)
        && old["mapping_policy"] == new["mapping_policy"]
        && old["base_output"] == new["base_output"]
}

/// Record the schema document an external-table output's identity hashes, for the pipeline.
/// Best effort, as on the object path: a document that cannot be recorded (too large, a store
/// failure) only keeps the view strict. A document that does not hash to `identity` is refused.
pub fn record_external_output_schema(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    identity: &OutputIdentity,
    document: &Value,
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    if crate::mapping::schema_document_identity(document).as_deref()
        != Some(identity.schema.as_str())
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    let _ = record_output_schema(store, pipeline_id, identity, document, timeout);
    Ok(())
}

/// Proof that an external-table view written under `previous` may continue under `current`.
/// Only [`external_evolution_proof`] creates one, so a proof exists only where the store showed
/// the change additive. It is never persisted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EvolutionProof {
    from: OutputIdentity,
    to: OutputIdentity,
    changes: Vec<crate::schema_drift::Change>,
}

impl EvolutionProof {
    /// The identity of the view the change continues.
    pub fn from(&self) -> &OutputIdentity {
        &self.from
    }

    /// The identity the view continues under.
    pub fn to(&self) -> &OutputIdentity {
        &self.to
    }

    /// The changes of columns the continuation makes, in the order of the field names: new
    /// fields to add, removed fields whose columns stay, and widened types the destination
    /// applies. Empty when the recorded documents could not be compared.
    pub fn changes(&self) -> &[crate::schema_drift::Change] {
        &self.changes
    }
}

/// The proof for an external-table append that continues a view from `previous` to `current`:
/// `Some` exactly when [`evolution_allowed`] holds (the same format, both schema documents
/// recorded, and `current` only adds optional columns). `None` otherwise, which is never an
/// error; store failures propagate.
pub fn external_evolution_proof<S: CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline_id: &str,
    previous: &OutputIdentity,
    current: &OutputIdentity,
    timeout: std::time::Duration,
) -> Result<Option<EvolutionProof>, CommitError> {
    if !evolution_allowed(store, pipeline_id, previous, current, timeout)? {
        return Ok(None);
    }
    let shape = |store: &mut S, identity: &OutputIdentity| {
        read_schema_document(store, pipeline_id, &identity.schema, timeout)
            .map(|document| document.as_ref().and_then(crate::schema_drift::shape_of))
    };
    let changes = match (shape(store, previous)?, shape(store, current)?) {
        (Some(old), Some(new)) => crate::schema_drift::classify(&old, &new),
        _ => Vec::new(),
    };
    Ok(Some(EvolutionProof {
        from: previous.clone(),
        to: current.clone(),
        changes,
    }))
}

/// Whether `prepared` may join a view written under `previous`: the same identity, or the one
/// it declares it evolves from (checked against the recorded schemas before it is set).
pub(super) fn continues(
    previous: &crate::mapping::OutputIdentity,
    prepared: &PreparedStream,
) -> bool {
    previous == &prepared.identity || prepared.evolves_from.as_ref() == Some(previous)
}

/// Mark each prepared stream whose object view has another identity that its schema evolves into
/// additively; the transitions then accept it. Others are left to fail as before.
pub(super) fn mark_evolutions(
    store: &mut impl CommitControlPort,
    pointer: &CommitPointer,
    prepared: &mut [PreparedStream],
    timeout: std::time::Duration,
) -> Result<(), CommitError> {
    // One answer per pair of identities: streams writing under the same schema share one.
    let mut decided = Vec::<(
        crate::mapping::OutputIdentity,
        crate::mapping::OutputIdentity,
        bool,
    )>::new();
    for stream in prepared.iter_mut() {
        // Only this check may set it: a caller's own claim is not taken.
        stream.evolves_from = None;
        if !matches!(stream.mode, WriteMode::Append | WriteMode::AppendDeduped) {
            continue;
        }
        let Some(view) = pointer.streams.get(&stream.stream) else {
            continue;
        };
        if view.identity == stream.identity {
            continue;
        }
        let known = decided
            .iter()
            .find(|(previous, current, _)| {
                previous == &view.identity && current == &stream.identity
            })
            .map(|(_, _, allowed)| *allowed);
        let evolves = match known {
            Some(allowed) => allowed,
            None => {
                let allowed = super::evolution_allowed(
                    store,
                    &stream.pipeline_id,
                    &view.identity,
                    &stream.identity,
                    timeout,
                )?;
                decided.push((view.identity.clone(), stream.identity.clone(), allowed));
                allowed
            }
        };
        // A stream a state reset released is asked the reset question too, for its own view only.
        let allowed = evolves
            || (view.identity_reset
                && super::reset_adoption_allowed(
                    store,
                    &stream.pipeline_id,
                    &view.identity,
                    &stream.identity,
                    timeout,
                )?);
        if allowed {
            stream.evolves_from = Some(view.identity.clone());
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/commit/schema_docs/tests.rs"]
mod tests;
