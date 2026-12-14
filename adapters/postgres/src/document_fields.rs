//! Reading the fields of a source document, and the diagnostics a malformed one raises.

use serde_json::Value;

pub(crate) fn string<'a>(
    value: &'a Value,
    key: &str,
    path: &str,
) -> Result<&'a str, runnel_core::Diagnostic> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            diag(
                "RNL-POSTGRES-STREAM-INVALID",
                "source",
                path,
                "Required string field is missing or invalid.",
            )
        })
}

pub(crate) fn string_array(
    value: &Value,
    key: &str,
    path: &str,
) -> Result<Vec<String>, runnel_core::Diagnostic> {
    value
        .get(key)
        .and_then(Value::as_array)
        .and_then(|items| {
            items
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()
        })
        .filter(|items| !items.is_empty())
        .ok_or_else(|| {
            diag(
                "RNL-POSTGRES-PRIMARY-KEY-INVALID",
                "source",
                path,
                "primary_key must be a non-empty array of strings.",
            )
        })
}

pub(crate) fn reject_unknown(
    value: &Value,
    allowed: &[&str],
    section: &'static str,
    path: &str,
    code: &'static str,
) -> Result<(), runnel_core::Diagnostic> {
    if let Some(object) = value.as_object() {
        if object.keys().any(|key| !allowed.contains(&key.as_str())) {
            return Err(diag(
                code,
                section,
                path,
                "Unknown fields are not accepted.",
            ));
        }
        Ok(())
    } else {
        Err(diag(code, section, path, "Expected an object."))
    }
}

pub(crate) fn diag(
    code: &'static str,
    section: &'static str,
    path: impl Into<String>,
    message: &'static str,
) -> runnel_core::Diagnostic {
    runnel_core::diagnostic(code, section, path, message)
}
