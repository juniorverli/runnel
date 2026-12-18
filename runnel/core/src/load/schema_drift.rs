//! The `schema_drift` policy of a pipeline and of its streams: read from the merged
//! destination, checked against the pipeline schema's vocabulary and against what the
//! destination type declares it supports, and bound to the plan by stream index.
//!
//! The policy is not a destination value: it is taken out of the destination before any adapter
//! reads it, so it is in no identity and no adapter has to know it.
use super::*;
use crate::schema_drift::{
    ADDITIVE_VALUES, CODE_POLICY_INVALID, CODE_POLICY_UNSUPPORTED, DriftPolicies, DriftPolicy,
    POLICY_FIELD, REMOVAL_VALUES, UNDECLARED_VALUES, WIDENING_VALUES,
};

/// The policy values of a pipeline, taken out of the merged destination.
#[derive(Clone, Debug, Default)]
pub(super) struct DriftSettings {
    pipeline: Option<Value>,
    streams: Map<String, Value>,
}

impl DriftSettings {
    pub(super) fn is_empty(&self) -> bool {
        self.pipeline.is_none() && self.streams.is_empty()
    }
}

/// Remove the policy from `destination`, so that no adapter validates or hashes it.
pub(super) fn take(destination: &mut Value) -> DriftSettings {
    let Some(object) = destination.as_object_mut() else {
        return DriftSettings::default();
    };
    DriftSettings {
        pipeline: object.remove(POLICY_FIELD),
        streams: match object.remove("stream_schema_drift") {
            Some(Value::Object(streams)) => streams,
            _ => Map::new(),
        },
    }
}

fn invalid(path: String) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(
        CODE_POLICY_INVALID,
        "pipeline",
        path,
        "schema_drift is a mapping of additive (apply or refuse), removal (keep or refuse), widening (refuse or apply) and undeclared (ignore, warn or refuse). A change of a primary key, a cursor or a type that loses data is always refused and has no setting.",
    )])
}

/// What the destination type declares it supports, for each policy key: the values it honours.
/// `None` when no manifest is found, which only a destination type missing from the catalog has.
fn declared_support(destination_type: &str) -> Option<Value> {
    let entry = destinations::catalog_entry(destination_type)?;
    entry.manifest.get(POLICY_FIELD).cloned()
}

/// Check one policy value written at `path`: the keys and values are those of the vocabulary, and
/// every key it names is a value the destination type honours.
fn check(value: &Value, path: &str, support: Option<&Value>) -> Result<(), ValidationFailure> {
    DriftPolicy::overlay(DriftPolicy::default(), value).map_err(|error| {
        invalid(
            format!("{path}/{}", error.key)
                .trim_end_matches('/')
                .to_owned(),
        )
    })?;
    for (key, allowed) in [
        ("additive", ADDITIVE_VALUES.as_slice()),
        ("removal", REMOVAL_VALUES.as_slice()),
        ("widening", WIDENING_VALUES.as_slice()),
    ] {
        let Some(requested) = value.get(key).and_then(Value::as_str) else {
            continue;
        };
        debug_assert!(allowed.contains(&requested));
        let honoured = support
            .and_then(|support| support.get(key))
            .and_then(Value::as_array)
            .is_some_and(|values| values.iter().any(|value| value.as_str() == Some(requested)));
        if !honoured {
            return Err(unsupported(format!("{path}/{key}")));
        }
    }
    // The core judges the records the source sent, so the destination takes no part in
    // `undeclared`; only one that writes no typed columns has no column a field could be missing
    // from, and refuses a value that asks for the check.
    if let Some(requested) = value.get("undeclared").and_then(Value::as_str) {
        debug_assert!(UNDECLARED_VALUES.contains(&requested));
        let typed = support
            .and_then(|support| support.get("typed_columns"))
            .and_then(Value::as_bool)
            == Some(true);
        if requested != "ignore" && !typed {
            return Err(unsupported(format!("{path}/undeclared")));
        }
    }
    Ok(())
}

fn unsupported(path: String) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(
        CODE_POLICY_UNSUPPORTED,
        "pipeline",
        path,
        "The destination type does not support this schema_drift value. docs/reference/schema-drift.md lists the values each destination supports.",
    )])
}

/// Check the policy and bind it to the plan: the pipeline's policy for every stream, and each
/// stream's own over it.
pub(super) fn bind(
    plan: &mut execution::ExecutionPlan,
    stream_names: &[Option<String>],
    pipeline: &Value,
    destination_type: &str,
    settings: &DriftSettings,
) -> Result<(), ValidationFailure> {
    let support = declared_support(destination_type);
    // What a pipeline that names no policy gets: the engine default where the destination
    // honours it, and a refusal where it does not.
    let base = support
        .as_ref()
        .map(DriftPolicy::within)
        .unwrap_or_default();
    let unchecked = support
        .as_ref()
        .and_then(|support| support.get("typed_columns"))
        .and_then(Value::as_bool)
        == Some(false);
    if settings.is_empty() && base == DriftPolicy::default() && !unchecked {
        return Ok(());
    }
    let mut policies = DriftPolicies {
        pipeline: base,
        unchecked,
        ..DriftPolicies::default()
    };
    if let Some(value) = &settings.pipeline {
        check(value, "/output/schema_drift", support.as_ref())?;
        policies.pipeline = DriftPolicy::overlay(base, value)
            .map_err(|error| invalid(format!("/output/schema_drift/{}", error.key)))?;
    }
    let selected = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for (name, value) in &settings.streams {
        let position = selected
            .iter()
            .position(|stream| stream.get("name").and_then(Value::as_str) == Some(name.as_str()))
            .unwrap_or_default();
        check(
            value,
            &format!("/streams/{position}/schema_drift"),
            support.as_ref(),
        )?;
        let policy = DriftPolicy::overlay(policies.pipeline, value)
            .map_err(|error| invalid(format!("/streams/{position}/schema_drift/{}", error.key)))?;
        for (index, stream) in stream_names.iter().enumerate() {
            if stream.as_deref() == Some(name.as_str()) {
                policies.streams.insert(index, policy);
            }
        }
    }
    plan.set_schema_drift(policies);
    Ok(())
}

/// The name of each stream of a source document, by source index.
pub(super) fn names_of(source: &Value) -> Vec<Option<String>> {
    source
        .get("streams")
        .and_then(Value::as_array)
        .map(|streams| {
            streams
                .iter()
                .map(|stream| crate::stream_descriptor(stream).map(|descriptor| descriptor.name))
                .collect()
        })
        .unwrap_or_default()
}
