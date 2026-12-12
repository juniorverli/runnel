//! Reading and parsing configuration documents: bounded reads, strict JSON
//! or budgeted YAML, unknown-field checks, and exact and canonical digests.
use crate::diagnostics::{Diagnostic, ValidationFailure, diagnostic};
use crate::parse_strict_json;
use serde_json::Value;
use std::collections::BTreeSet;
use std::{io::Read, path::Path};

/// An Airbyte `stream_descriptor`: the optional namespace and the stream name.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct StreamDescriptor {
    pub namespace: Option<String>,
    pub name: String,
}

/// Read a stream descriptor. A namespace that is present must be a string; a name must be a string.
pub fn stream_descriptor(value: &Value) -> Option<StreamDescriptor> {
    if value
        .get("namespace")
        .is_some_and(|namespace| !namespace.is_string())
    {
        return None;
    }
    Some(StreamDescriptor {
        namespace: value
            .get("namespace")
            .and_then(Value::as_str)
            .map(str::to_owned),
        name: value.get("name")?.as_str()?.to_owned(),
    })
}

pub(crate) fn resolve_local_ref<'a>(source: &'a Value, value: &'a Value) -> Option<&'a Value> {
    let mut current = value;
    let mut seen = BTreeSet::new();
    while let Some(reference) = current.get("$ref").and_then(Value::as_str) {
        if !reference.starts_with("#/") || !seen.insert(reference) {
            return None;
        }
        current = source.pointer(&reference[1..])?;
    }
    Some(current)
}

#[cfg(test)]
#[path = "../tests/unit/document/property_tests.rs"]
mod property_tests;

const MAX_CONFIG_BYTES: usize = 16 * 1024 * 1024;

pub(crate) fn reject_unknown_fields(
    value: &Value,
    document: &'static str,
    path: &str,
    allowed: &[&str],
    errors: &mut Vec<Diagnostic>,
) {
    if let Some(object) = value.as_object() {
        for key in object.keys().filter(|key| !allowed.contains(&key.as_str())) {
            errors.push(diagnostic(
                "RNL-DOCUMENT-UNKNOWN-FIELD",
                document,
                format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                "Document contains an unknown field; remove it or use a supported field.",
            ));
        }
    }
}

pub(crate) fn parse_document(
    bytes: &[u8],
    document: &'static str,
    path: &Path,
) -> Result<Value, Diagnostic> {
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(diagnostic(
            "RNL-DOCUMENT-TOO-LARGE",
            document,
            "",
            "Document exceeds the 16 MiB validation limit.",
        ));
    }
    std::str::from_utf8(bytes).map_err(|_| {
        diagnostic(
            "RNL-DOCUMENT-INVALID-UTF8",
            document,
            "",
            "Document must be valid UTF-8.",
        )
    })?;
    let json_only = path
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("json"));
    if json_only {
        return parse_strict_json(bytes).map_err(|_| {
            diagnostic(
                "RNL-DOCUMENT-MALFORMED",
                document,
                "",
                "Document is not valid JSON.",
            )
        });
    }
    if let Ok(value) = parse_strict_json(bytes) {
        return Ok(value);
    }
    let malformed = || {
        diagnostic(
            "RNL-DOCUMENT-MALFORMED",
            document,
            "",
            "Document is not valid supported YAML.",
        )
    };
    match parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::Error) {
        Ok(value) => Ok(value),
        // The CDK reads a repeated key without complaint. It is accepted only when keeping the
        // first and keeping the last give the same document, so no parser can read it two ways.
        Err(_) => {
            let first = parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::FirstWins)
                .map_err(|_| malformed())?;
            let last = parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::LastWins)
                .map_err(|_| malformed())?;
            if first == last {
                Ok(first)
            } else {
                Err(malformed())
            }
        }
    }
}

/// Parse an externally loaded YAML configuration with duplicate and merge keys disabled.
pub fn parse_config_yaml(bytes: &[u8]) -> Result<Value, Diagnostic> {
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(diagnostic(
            "RNL-DOCUMENT-TOO-LARGE",
            "configuration",
            "",
            "Document exceeds the 16 MiB validation limit.",
        ));
    }
    parse_yaml(bytes, serde_saphyr::DuplicateKeyPolicy::Error).map_err(|_| {
        diagnostic(
            "RNL-DOCUMENT-MALFORMED",
            "configuration",
            "",
            "Document is not valid supported YAML.",
        )
    })
}

fn parse_yaml(
    bytes: &[u8],
    policy: serde_saphyr::DuplicateKeyPolicy,
) -> Result<Value, serde_saphyr::Error> {
    let mut options = serde_saphyr::Options::default();
    options.duplicate_keys = policy;
    options.merge_keys = serde_saphyr::MergeKeyPolicy::Error;
    options.budget = serde_saphyr::budget! {
        max_events: 200_000,
        max_aliases: 10_000,
        max_anchors: 10_000,
        max_recorded_anchor_events: 200_000,
        max_recorded_anchor_bytes: 16 * 1024 * 1024,
    };
    options.alias_limits = serde_saphyr::alias_limits! {
        max_total_replayed_events: 100_000,
        max_replay_stack_depth: 32,
        max_alias_expansions_per_anchor: 1_000,
    };
    serde_saphyr::from_slice_with_options::<crate::strict_json::YamlValue>(bytes, options)
        .map(|value| value.0)
}

/// Lowercase hex SHA-256 of `bytes`. A concrete slice parameter keeps existing
/// `&Vec<u8>` callers free of `needless_borrows_for_generic_args`.
pub(crate) fn sha256(bytes: &[u8]) -> String {
    crate::digest::sha256_hex(bytes)
}

pub(crate) fn semantic_sha256(value: &Value) -> Result<String, Diagnostic> {
    crate::digest::canonical_sha256_hex(value).map_err(|_| {
        diagnostic(
            "RNL-DOCUMENT-CANONICALIZATION",
            "configuration",
            "",
            "Document cannot be represented as canonical JSON.",
        )
    })
}

pub(crate) fn read_config_file(
    path: &Path,
    document: &'static str,
) -> Result<Vec<u8>, ValidationFailure> {
    let failure = |code, message| ValidationFailure(vec![diagnostic(code, document, "", message)]);
    let mut file = std::fs::File::open(path)
        .map_err(|_| failure("RNL-FILE-READ", "Document file could not be read."))?;
    if file
        .metadata()
        .is_ok_and(|metadata| metadata.len() > MAX_CONFIG_BYTES as u64)
    {
        return Err(failure(
            "RNL-DOCUMENT-TOO-LARGE",
            "Document exceeds the 16 MiB validation limit.",
        ));
    }
    let mut bytes = Vec::new();
    file.by_ref()
        .take((MAX_CONFIG_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| failure("RNL-FILE-READ", "Document file could not be read."))?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(failure(
            "RNL-DOCUMENT-TOO-LARGE",
            "Document exceeds the 16 MiB validation limit.",
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
#[path = "../tests/unit/document/tests.rs"]
mod tests;
