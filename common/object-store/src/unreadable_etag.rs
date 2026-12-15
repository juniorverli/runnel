//! The log line for an ETag a provider could not read as a generation.
//!
//! The port's store failure carries no message, so a client that refuses an ETag logs the reason
//! itself, then fails the call with `StoreFailure`. The line is one JSON object on stderr at
//! `ERROR`, the level a failed run logs at, so it prints at every `--log-level`. It names the
//! provider, the operation, the object's name, and why the ETag was refused. The name is the
//! object's path, never a URL, so no signed query reaches the line.
//!
//! The line goes to the process's event sink, the one the run index warnings use, so it passes the
//! level filter, carries the trace context and reaches the log export. A process that set no sink
//! writes the line to stderr.

/// Logs one refused ETag. `etag` is the text the service returned, or `None` when it sent none.
pub fn log_unreadable_etag(provider: &str, operation: &str, object: &str, etag: Option<&str>) {
    let reason = refusal_reason(etag);
    runnel_core::commit::emit_process_event_line(&etag_line(provider, operation, object, reason));
}

/// The one JSON line that names a refused ETag.
fn etag_line(provider: &str, operation: &str, object: &str, reason: &str) -> String {
    format!(
        "{{\"severity\":\"ERROR\",\"level\":\"ERROR\",\"message\":\"runnel_store_etag_unreadable\",\
         \"provider\":{},\"operation\":{},\"object\":{},\"reason\":{}}}",
        json_string(provider),
        json_string(operation),
        json_string(object),
        json_string(reason),
    )
}

/// Why an ETag was refused: `missing` when absent or empty, `weak` for a `W/` validator, and
/// `unknown form` for any other text that is not a quoted or bare token.
fn refusal_reason(etag: Option<&str>) -> &'static str {
    match etag.map(str::trim) {
        None | Some("") => "missing",
        Some(text) if text.starts_with("W/") => "weak",
        Some(_) => "unknown form",
    }
}

/// A JSON string literal for `text`, with quotes, backslashes and control characters escaped.
fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasons_name_missing_weak_and_unknown_forms() {
        assert_eq!(refusal_reason(None), "missing");
        assert_eq!(refusal_reason(Some("  ")), "missing");
        assert_eq!(refusal_reason(Some("W/\"abc\"")), "weak");
        assert_eq!(refusal_reason(Some("\"abc")), "unknown form");
        assert_eq!(refusal_reason(Some("a b")), "unknown form");
    }

    #[test]
    fn the_line_is_one_json_object_with_the_closed_fields() {
        let line = etag_line("s3", "list_all", "a/b\"c", "weak");
        assert!(!line.contains('\n'), "{line}");
        assert!(line.starts_with("{\"severity\":\"ERROR\""), "{line}");
        assert!(line.contains("\"message\":\"runnel_store_etag_unreadable\""));
        assert!(line.contains("\"provider\":\"s3\""));
        assert!(line.contains("\"operation\":\"list_all\""));
        assert!(line.contains("\"object\":\"a/b\\\"c\""), "{line}");
        assert!(line.contains("\"reason\":\"weak\""));
    }

    #[test]
    fn object_names_are_escaped_as_json_strings() {
        assert_eq!(json_string("a\"b\\c\nd"), "\"a\\\"b\\\\c\\nd\"");
        assert_eq!(json_string("\u{1}"), "\"\\u0001\"");
    }
}
