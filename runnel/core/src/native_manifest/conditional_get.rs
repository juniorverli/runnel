//! Translation of a native stream's `conditional_get` flag: the stream sends the validators of its
//! last committed response and a `304 Not Modified` ends its read with no record. The flag
//! travels on to the compiler as the retriever's `conditional_get` key (see
//! `execution::conditional_get`), which makes the same checks again for a manifest that reaches
//! it another way.
use super::*;

/// What a conditional stream does not combine with: each reads more than one request, or reads a
/// request whose answer the validators of one response cannot stand for.
const EXCLUSIVE: &[&str] = &[
    "pagination",
    "partitions",
    "job",
    "files",
    "streaming",
    "body",
    "query_properties",
];

/// The schema takes only `true` for the flag, so `lower` runs for a stream that asked for it.
pub(super) fn lower(stream: &Value, lowered: &mut Value, path: &str) -> Result<(), Diagnostic> {
    for key in EXCLUSIVE {
        if stream.get(key).is_some() {
            return Err(invalid(
                format!("{path}/{key}"),
                "A conditional_get stream is one request: it does not take this field.",
            ));
        }
    }
    if stream.get("method").and_then(Value::as_str) == Some("POST") {
        return Err(invalid(
            format!("{path}/method"),
            "A conditional_get stream is a GET: a server answers 304 to the validators of a resource it can read again.",
        ));
    }
    if stream.pointer("/incremental/type").and_then(Value::as_str) != Some("incrementing_count") {
        return Err(invalid(
            format!("{path}/conditional_get"),
            "conditional_get needs an incrementing_count cursor: the validators are stored in the same checkpoint as its value.",
        ));
    }
    lowered["retriever"]["conditional_get"] = Value::Bool(true);
    Ok(())
}
