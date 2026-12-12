//! The connection's secret references, keyed by the config path each one fills.
use super::{ExecutionError, Result};
use crate::secrets::SecretRef;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Path to secret reference. A key is a config field (`api_key`) or a dotted path
/// into an object field (`credentials.client_secret`).
///
/// `contains_key` is the question every "must not read a secret" check asks about a config
/// key, so it answers true for a reference, each object that holds one, and reads inside one.
/// Iteration and `get` see the exact paths.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SecretRefs(BTreeMap<String, SecretRef>);

impl SecretRefs {
    pub(crate) fn from_connection(connection: &Value, config: &Map<String, Value>) -> Result<Self> {
        let references: BTreeMap<String, SecretRef> = connection
            .get("secrets")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .map(|(path, resource)| {
                if !crate::secret_paths::valid_reference_key(path) {
                    return Err(ExecutionError::Configuration);
                }
                // The text was accepted by `reference_is_valid` during validation.
                Ok((
                    path.clone(),
                    SecretRef::from_backend(
                        resource
                            .as_str()
                            .ok_or(ExecutionError::Configuration)?
                            .to_owned(),
                    ),
                ))
            })
            .collect::<Result<_>>()?;
        if references.len() > crate::secret_paths::MAX_REFERENCES
            || crate::secret_paths::has_prefix_conflict(references.keys())
        {
            return Err(ExecutionError::Configuration);
        }
        // A literal at the same path, or a literal where the path needs an object.
        if references
            .keys()
            .any(|path| crate::secret_paths::collides(config, path))
        {
            return Err(ExecutionError::Collision);
        }
        Ok(Self(references))
    }

    /// The references as the compiler holds them, from the validator's set of names: the leaves
    /// only, since that set also names each object that holds a leaf (`credentials` beside
    /// `credentials.client_secret`).
    pub(crate) fn from_reference_set(names: &std::collections::BTreeSet<String>) -> Self {
        Self(
            names
                .iter()
                .filter(|name| {
                    !names.iter().any(|other| {
                        other
                            .strip_prefix(name.as_str())
                            .is_some_and(|rest| rest.starts_with('.'))
                    })
                })
                .map(|name| (name.clone(), SecretRef::from_backend(String::new())))
                .collect(),
        )
    }

    /// Single-field references a native source adapter supplies, already checked there.
    pub(crate) fn from_map(references: BTreeMap<String, String>) -> Self {
        Self(
            references
                .into_iter()
                .map(|(path, reference)| (path, SecretRef::from_backend(reference)))
                .collect(),
        )
    }

    /// Whether `key` is a reference, an object that holds one, or a read inside a reference.
    pub(crate) fn contains_key(&self, key: &str) -> bool {
        self.0.keys().any(|path| {
            path == key
                || key
                    .strip_prefix(path.as_str())
                    .is_some_and(|rest| rest.starts_with('.'))
                || path
                    .strip_prefix(key)
                    .is_some_and(|rest| rest.starts_with('.'))
        })
    }

    /// The exact reference paths, never a first key: a test that asks "may this config key
    /// carry a secret" must use `contains_key`.
    pub(crate) fn paths(&self) -> impl Iterator<Item = &String> {
        self.0.keys()
    }

    /// The secret reference of one exact path.
    pub(crate) fn resource(&self, path: &str) -> Option<&SecretRef> {
        self.0.get(path)
    }

    /// The exact references.
    pub(crate) fn as_map(&self) -> &BTreeMap<String, SecretRef> {
        &self.0
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/secret_refs/tests.rs"]
mod tests;
