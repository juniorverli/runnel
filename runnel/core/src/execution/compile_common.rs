//! Shared bounded field and option parsing for manifest compilation.
use super::request::{OptionField, header_name_ok};
use super::{ExecutionError, Result};
use serde_json::Value;

pub(super) fn string(v: &Value, key: &str) -> Result<String> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(ExecutionError::Configuration)
}
pub(super) fn fields(v: &Value, allowed: &[&str]) -> Result<()> {
    let o = v.as_object().ok_or(ExecutionError::Configuration)?;
    if o.iter().any(|(k, v)| {
        k != "type"
            && !allowed.contains(&k.as_str())
            && !crate::manifest::inert_stray_field(k, v)
            && !crate::manifest::inert_metadata(k)
    }) {
        return Err(ExecutionError::Unsupported);
    }
    // The manifest audit reads the shared registry; a field the compiler
    // accepts but the registry lacks would pass compile and fail `validate`.
    if let Ok(Some(registered)) =
        crate::manifest::component_fields(v.get("type").and_then(Value::as_str), "")
        && o.iter().any(|(k, v)| {
            !matches!(k.as_str(), "type" | "$parameters")
                && !registered.contains(&k.as_str())
                && !crate::manifest::inert_stray_field(k, v)
                && !crate::manifest::inert_metadata(k)
        })
    {
        return Err(ExecutionError::Unsupported);
    }
    Ok(())
}
/// Check `v` against the registry list of `component`, with the same checks as [`fields`].
pub(super) fn fields_of(v: &Value, component: &str) -> Result<()> {
    let allowed = crate::manifest::component_fields(Some(component), "")
        .ok()
        .flatten()
        .ok_or(ExecutionError::Unsupported)?;
    fields(v, allowed)
}

pub(super) fn source_contains_refresh_token_updater(value: &Value) -> bool {
    match value {
        Value::Object(object) => {
            object.contains_key("refresh_token_updater")
                || object.values().any(source_contains_refresh_token_updater)
        }
        Value::Array(items) => items.iter().any(source_contains_refresh_token_updater),
        _ => false,
    }
}
pub(super) fn option(v: &Value) -> Result<OptionField> {
    fields_of(v, "RequestOption")?;
    match v["inject_into"].as_str() {
        Some("body_json") => return body_option(v),
        // The CDK's form-body injection names one top-level field.
        Some("body_data") if v.get("field_path").is_none() => {
            return body_option(v).map(|o| OptionField { form: true, ..o });
        }
        _ => {}
    }
    // A nested `field_path` only means something in a JSON body. Beside a `field_name` on a
    // parameter or a header it is a stream's `$parameters.field_path` copied on (workable):
    // the option is the named parameter.
    if v.get("field_path").is_some() && v.get("field_name").is_none() {
        return Err(ExecutionError::Unsupported);
    }
    let header = match v["inject_into"].as_str() {
        Some("header") => true,
        Some("request_parameter") => false,
        _ => return Err(ExecutionError::Unsupported),
    };
    let name = string(v, "field_name")?;
    if name.is_empty()
        || name.contains(['{', '}', '\r', '\n'])
        || (header && !header_name_ok(&name.to_ascii_lowercase()))
    {
        return Err(ExecutionError::UnsafeRequest);
    }
    Ok(OptionField {
        header,
        name,
        ..Default::default()
    })
}
/// A field of the JSON body, named by `field_name` or by a `field_path` of up to eight static
/// names (`["selector", "pagination", "limit"]`).
fn body_option(v: &Value) -> Result<OptionField> {
    let path: Vec<String> = match (v.get("field_path"), v.get("field_name")) {
        (Some(Value::Array(parts)), None) if (1..=8).contains(&parts.len()) => parts
            .iter()
            .map(|part| {
                part.as_str()
                    .map(str::to_owned)
                    .ok_or(ExecutionError::Configuration)
            })
            .collect::<Result<_>>()?,
        (None, Some(_)) => vec![string(v, "field_name")?],
        _ => return Err(ExecutionError::Configuration),
    };
    if path
        .iter()
        .any(|part| part.is_empty() || part.len() > 128 || part.contains(['{', '}', '\r', '\n']))
    {
        return Err(ExecutionError::UnsafeRequest);
    }
    Ok(OptionField {
        name: path.join("."),
        body: path,
        ..Default::default()
    })
}
pub(super) fn optional_option(v: &Value, key: &str) -> Result<Option<OptionField>> {
    v.get(key).map(option).transpose()
}
pub(super) fn static_name(v: &Value, key: &str) -> Result<String> {
    let s = string(v, key)?;
    if s.is_empty() || s.contains(['{', '}']) {
        Err(ExecutionError::Unsupported)
    } else {
        Ok(s)
    }
}

/// Whether a URL opens with a literal `https://host/` (or `http://host/`, which only a listed
/// `insecure_http_hosts` host may use): whatever a template reads after that stays in the path or
/// the query and cannot choose the host.
pub(crate) fn literal_origin(url: &str) -> bool {
    url.split("{{")
        .next()
        .and_then(|head| {
            head.strip_prefix("https://")
                .or_else(|| head.strip_prefix("http://"))
        })
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(host, _)| {
            !host.is_empty() && !host.contains(['{', '}', '@', '?', '#', '\\'])
        })
}

/// Whether the requester's own `Content-Type` header contradicts its body format. A vendor type
/// with a `+json` suffix (`application/vnd.x.v4+json`) is JSON as much as `application/json` is.
pub(super) fn content_type_conflicts(q: &Value, expected: &str, json: bool) -> bool {
    q.get("request_headers")
        .and_then(Value::as_object)
        .and_then(|headers| {
            headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
        })
        .is_some_and(|(_, value)| {
            crate::expression::scalar(value)
                .map(|value| {
                    let json_suffix = json
                        && value.split(';').next().is_some_and(|media| {
                            media.trim().to_ascii_lowercase().ends_with("+json")
                        });
                    !json_suffix && !value.eq_ignore_ascii_case(expected)
                })
                .unwrap_or(true)
        })
}

/// An API key in a form puts the body in form encoding; beside a JSON or text body it is a
/// conflict the CDK would also have (the key would be in the wrong format).
pub(super) fn form_key_format(
    auth: &Option<super::auth::Authenticator>,
    has_body: bool,
    format: super::request::BodyFormat,
) -> Result<super::request::BodyFormat> {
    use super::request::BodyFormat;
    match auth {
        Some(super::auth::Authenticator::ApiKeyBody { form: true, .. }) if !has_body => {
            Ok(BodyFormat::UrlEncodedForm)
        }
        Some(super::auth::Authenticator::ApiKeyBody { form: true, .. })
            if format != BodyFormat::UrlEncodedForm =>
        {
            Err(ExecutionError::Unsupported)
        }
        _ => Ok(format),
    }
}

/// The secrets a URL template reads, with whether it also reads a literal sibling of one, or an
/// error when it reads a secret in a form that could hand on more than the value (see
/// `Template::plain_secret_reads`).
pub(super) fn secret_reads(
    template: &crate::expression::Template,
    secrets: &super::SecretRefs,
) -> Result<crate::expression::SecretReads> {
    template
        .plain_secret_reads(secrets)
        .ok_or(ExecutionError::UnsafeRequest)
}

#[cfg(test)]
#[path = "../../tests/unit/execution/compile_common/tests.rs"]
mod tests;
