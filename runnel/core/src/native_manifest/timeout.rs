//! Translation of the request time limits: `timeout_seconds` (the total of one attempt) or the
//! `timeout` object (`connect_seconds`, `read_seconds`, `total_seconds`). They lower to the
//! requester's transport fields, which the engine reads at each attempt.
use super::*;

/// Write the requester's time limits. A stream that declares either key uses its own and ignores
/// the document's default; otherwise the document's default applies. The schema refuses both
/// keys together.
pub(super) fn lower(document: &Value, stream: &Value, requester: &mut Value) {
    let declared =
        |value: &Value| value.get("timeout_seconds").is_some() || value.get("timeout").is_some();
    let source = if declared(stream) { stream } else { document };
    copy_fields(
        source,
        requester,
        &[("timeout_seconds", "total_timeout_in_seconds")],
    );
    if let Some(timeout) = source.get("timeout") {
        copy_fields(
            timeout,
            requester,
            &[
                ("connect_seconds", "connect_timeout_in_seconds"),
                ("read_seconds", "read_timeout_in_seconds"),
                ("total_seconds", "total_timeout_in_seconds"),
            ],
        );
    }
}
