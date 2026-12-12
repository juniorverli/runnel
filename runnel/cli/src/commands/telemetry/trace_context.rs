//! W3C context admitted by the service and carried to its run child.
use opentelemetry::Context;
pub(crate) use runnel_runtime::telemetry::{child_parent, configure_child, remote_context};

/// A present HTTP header wins even when invalid; only an absent header permits the push fallback.
pub(crate) fn request_context(headers: &hyper::header::HeaderMap, body: Option<&[u8]>) -> Context {
    let text =
        |value: &hyper::header::HeaderValue| String::from_utf8_lossy(value.as_bytes()).into_owned();
    let mut parents = headers.get_all("traceparent").iter();
    if let Some(parent) = parents.next() {
        if parents.next().is_some() {
            return Context::new();
        }
        let state = headers
            .get_all("tracestate")
            .iter()
            .map(text)
            .collect::<Vec<_>>()
            .join(",");
        return remote_context(Some(&text(parent)), Some(&state));
    }
    let envelope = body.and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok());
    let attributes = envelope
        .as_ref()
        .and_then(|value| value.get("message")?.get("attributes"));
    remote_context(
        attributes.and_then(|value| value.get("traceparent")?.as_str()),
        attributes.and_then(|value| value.get("tracestate")?.as_str()),
    )
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/telemetry/trace_context.rs"]
mod tests;
