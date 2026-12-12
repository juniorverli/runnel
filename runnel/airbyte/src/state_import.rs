//! Airbyte STATE envelopes: reads the state messages of an export into the core's
//! `StreamStateInput`s. Matching them to a plan's selected streams is
//! `ExecutionPlan::import_stream_states` in the core.
use runnel_core::execution::{ExecutionError, StreamStateInput};
use serde_json::Value;

/// The envelope a state export uses. Mirrors `runnel_core::execution::StateEnvelope`; the
/// CLI maps one to the other with a plain `match`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Envelope {
    /// Airbyte Protocol messages: `state_type` or `type` is `STREAM`, and the cursor object
    /// sits under `stream.stream_state`.
    Protocol,
    /// The declarative family envelope: `stream_state` sits at the top level of each
    /// message, and the descriptor under `stream.stream_descriptor`.
    Family,
}

/// Read one export's state messages, a single message or an array, in message order.
/// Checks the envelope only. Stream selection, cursor kinds and counts against the plan
/// are the core's checks. `allow_partial` lets the protocol envelope accept an empty
/// array; the family envelope rejects one either way.
pub fn parse_stream_states(
    state: &Value,
    envelope: Envelope,
    allow_partial: bool,
) -> std::result::Result<Vec<StreamStateInput>, ExecutionError> {
    match envelope {
        Envelope::Protocol => parse_protocol(state, allow_partial),
        Envelope::Family => parse_family(state),
    }
}

fn parse_protocol(
    state: &Value,
    allow_partial: bool,
) -> std::result::Result<Vec<StreamStateInput>, ExecutionError> {
    let messages = messages(state);
    if !allow_partial && messages.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    messages
        .iter()
        .map(|message| {
            let message_type = message
                .get("state_type")
                .or_else(|| message.get("type"))
                .and_then(Value::as_str);
            if message_type != Some("STREAM") {
                return Err(ExecutionError::Unsupported);
            }
            let stream = message.get("stream").ok_or(ExecutionError::Configuration)?;
            let descriptor = stream
                .get("stream_descriptor")
                .and_then(runnel_core::stream_descriptor)
                .ok_or(ExecutionError::Configuration)?;
            let cursor_state = stream
                .get("stream_state")
                .and_then(Value::as_object)
                .ok_or(ExecutionError::Configuration)?;
            Ok(StreamStateInput {
                namespace: descriptor.namespace,
                name: descriptor.name,
                cursor_state: cursor_state.clone(),
            })
        })
        .collect()
}

fn parse_family(state: &Value) -> std::result::Result<Vec<StreamStateInput>, ExecutionError> {
    let messages = messages(state);
    if messages.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    messages
        .iter()
        .map(|message| {
            let cursor_state = message
                .get("stream_state")
                .and_then(Value::as_object)
                .ok_or(ExecutionError::Configuration)?;
            let descriptor = message
                .get("stream")
                .and_then(|stream| stream.get("stream_descriptor"))
                .and_then(runnel_core::stream_descriptor)
                .ok_or(ExecutionError::Configuration)?;
            Ok(StreamStateInput {
                namespace: descriptor.namespace,
                name: descriptor.name,
                cursor_state: cursor_state.clone(),
            })
        })
        .collect()
}

/// The messages of a state value: its array elements, or the value itself as one message.
fn messages(state: &Value) -> &[Value] {
    state
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(std::slice::from_ref(state))
}

#[cfg(test)]
#[path = "../tests/unit/state_import/tests.rs"]
mod tests;
