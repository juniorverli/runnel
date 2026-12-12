//! Translation of a native stream's `streaming` block: the stream is read as a stream the
//! server keeps open. The stream's own requester opens the connection, the resumption position
//! is a sync token (so the commit protocol, the state format and the destination checks are the
//! ones every incremental stream already has), and the block itself travels on to the compiler
//! (see `streaming::StreamingSettings`).
use serde_json::{Value, json};

use super::{copy_fields, invalid, request_option};
use crate::Diagnostic;

/// What a streaming stream does not combine with: each is a way of reading, or of continuing
/// to read, that a stream the server keeps open replaces.
const EXCLUSIVE: &[&str] = &[
    "pagination",
    "partitions",
    "incremental",
    "job",
    "files",
    "decoder",
    "records_path",
    "query_properties",
    "schema_normalization",
    "transform_before_filtering",
];

/// What a gRPC stream does not take: an HTTP request's path, query, body and method.
const GRPC_EXCLUSIVE: &[&str] = &["path", "params", "body", "method"];

/// The field the run puts the position of a batch in, and the one the records are in: the
/// streaming read hands the record pipeline one page shaped
/// `{"records": [...], "position": "..."}`.
pub(super) const RECORDS_FIELD: &str = "records";
pub(super) const POSITION_FIELD: &str = "position";

pub(super) fn check_stream(stream: &Value, path: &str) -> Result<(), Diagnostic> {
    for key in EXCLUSIVE {
        if stream.get(key).is_some() {
            return Err(invalid(
                format!("{path}/{key}"),
                "A streaming stream does not take this field: the server keeps the connection open and the streaming block says how records are read.",
            ));
        }
    }
    // A gRPC stream is addressed by its `url` alone; the method is in the streaming block.
    if stream["streaming"]["form"] == "grpc" {
        for key in GRPC_EXCLUSIVE {
            if stream.get(key).is_some() {
                return Err(invalid(
                    format!("{path}/{key}"),
                    "A gRPC stream does not take this field: its url names the endpoint and the streaming.grpc block names the method and the request message.",
                ));
            }
        }
    }
    if let Some(streaming) = stream.get("streaming")
        && crate::streaming::StreamingSettings::parse(streaming).is_err()
    {
        if streaming["form"] == "webhook"
            && crate::streaming::webhook::request_timeout_too_short(streaming)
        {
            return Err(invalid(
                format!("{path}/streaming/webhook/request_timeout_seconds"),
                "A webhook request waits for its batch to commit: webhook.request_timeout_seconds (default 30) must be at least batch.window_seconds (default 5) plus 10 seconds, or a request is answered with the retry status although its records are committed, and the sender's resend repeats them.",
            ));
        }
        return Err(invalid(
            format!("{path}/streaming"),
            "The streaming block is invalid: check form, position (event_id for event_stream only, or field; send_as and name for every form except grpc), event_types (event_stream only), grpc (for the grpc form only, with exactly one of descriptor_file and reflection), for a webhook the webhook block (path, auth, handshake, responses), and that batch.max_bytes is at least max_event_bytes.",
        ));
    }
    Ok(())
}

/// The cursor of a streaming stream: the position is a sync token the run reads from the page
/// it builds, and sends back where the block says.
pub(super) fn lower_cursor(streaming: &Value, path: &str) -> Result<Value, Diagnostic> {
    // A webhook has no connection to resume: its position (when the sender has one) is only
    // stored, so the option below is never sent anywhere.
    if streaming["form"] == "webhook" {
        return Ok(json!({
            "type": "SyncTokenCursor",
            "token_path": [POSITION_FIELD],
            "token_option": request_option(&json!("X-Runnel-Webhook-Position"), "header"),
        }));
    }
    let position = &streaming["position"];
    if streaming["form"] == "grpc" {
        // The position goes into the request message, not into an HTTP request. The cursor still
        // needs somewhere to inject it; the gRPC call uses only the origin of the stream's url, so
        // this parameter is never sent.
        return Ok(json!({
            "type": "SyncTokenCursor",
            "token_path": [POSITION_FIELD],
            "token_option": request_option(&json!("runnel_position"), "request_parameter"),
        }));
    }
    let location = position["send_as"].as_str().unwrap_or("header");
    let Some(name) = position.get("name") else {
        return Err(invalid(
            format!("{path}/streaming/position/name"),
            "Name the header or the query parameter that carries the position.",
        ));
    };
    let mut cursor = json!({
        "type": "SyncTokenCursor",
        "token_path": [POSITION_FIELD],
        "token_option": request_option(name, location),
    });
    copy_fields(position, &mut cursor, &[("start", "initial_token")]);
    Ok(cursor)
}
