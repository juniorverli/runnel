//! What a command printed, as the structured content of a tool: its standard output in the shape
//! the tool asks for, and the diagnostics, log events and messages of its standard error.
use serde_json::{Map, Value, json};

use crate::child::Captured;
use crate::tools::Reply;

/// How the standard output of a command is handed back.
pub(crate) enum Shape {
    /// One JSON value, under `output`.
    Json,
    /// The lines of `runnel read`: records, then the state.
    Records { returned: usize },
    /// Text, under this key.
    Text(&'static str),
}

/// The leading diagnostic code of a text line such as `RNL-RUN-BUDGET: ...`.
fn leading_code(line: &str) -> Option<&str> {
    let end = line
        .find(|c: char| !(c.is_ascii_uppercase() || c.is_ascii_digit() || c == '-'))
        .unwrap_or(line.len());
    let code = line[..end].trim_end_matches('-');
    (runnel_core::product::diagnostic::has_prefix(code)
        && code.len() > runnel_core::product::diagnostic::PREFIX.len())
    .then_some(code)
}

/// The codes in the error object a failed command wrote to standard output, which the tool returns
/// as `output`: its `code` and the `code` of each of its `diagnostics`. (Its `http_error` and
/// `history_error` carry a status, a category and counters, no code.) Only a string that has the
/// shape of a code is taken, so no text of a message can pass for one. A command that succeeded
/// has none: the `code` of an output that is no failure, such as the one `explain` prints, is not a
/// diagnostic.
pub(crate) fn output_codes(body: &Value) -> Vec<&str> {
    let output = &body["output"];
    if !output.is_object() {
        return Vec::new();
    }
    let nested = output["diagnostics"].as_array().into_iter().flatten();
    let mut codes: Vec<&str> = Vec::new();
    for code in std::iter::once(output)
        .chain(nested)
        .filter_map(|object| object["code"].as_str())
    {
        if code_shaped(code) && !codes.contains(&code) {
            codes.push(code);
        }
    }
    codes
}

/// Whether `text` is shaped like a diagnostic code: 1 to 64 ASCII letters, digits, `-` or `_`.
fn code_shaped(text: &str) -> bool {
    (1..=64).contains(&text.len())
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// What a command printed, as the structured content of the tool.
///
/// Standard error holds the diagnostics. A JSON line there is a diagnostic or a list of them, or,
/// when it carries no `code`, a structured log event; a text line that starts with a code is kept
/// as `{code, message}`; any other line is a message for a person, such as the plain HTTP warning.
pub(crate) fn report(captured: Captured, shape: Shape) -> Reply {
    let complete = |bytes: Vec<u8>, cut| {
        if cut {
            let end = bytes
                .iter()
                .rposition(|byte| *byte == b'\n')
                .map_or(0, |i| i + 1);
            String::from_utf8_lossy(&bytes[..end]).into_owned()
        } else {
            String::from_utf8_lossy(&bytes).into_owned()
        }
    };
    let stdout = complete(captured.stdout, captured.stdout_cut);
    let stderr = complete(captured.stderr, captured.stderr_cut);
    let mut body = Map::new();
    body.insert("exit_code".to_owned(), json!(captured.exit_code));
    match shape {
        Shape::Json => {
            let text = stdout.trim();
            if !text.is_empty() {
                let value = serde_json::from_str(text).unwrap_or_else(|_| Value::from(text));
                body.insert("output".to_owned(), value);
            }
        }
        Shape::Text(key) => {
            if !stdout.trim().is_empty() {
                body.insert(key.to_owned(), Value::from(stdout));
            }
        }
        Shape::Records { returned } => {
            let mut records = Vec::new();
            let mut read = 0usize;
            for line in stdout.lines() {
                let Ok(mut value) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if let Some(record) = value.get_mut("record") {
                    read += 1;
                    if records.len() < returned {
                        records.push(record.take());
                    }
                } else if let Some(state) = value.get_mut("state") {
                    body.insert("state".to_owned(), state.take());
                }
            }
            body.insert("records_read".to_owned(), json!(read));
            body.insert("records".to_owned(), Value::Array(records));
        }
    }
    let mut diagnostics = Vec::new();
    let mut events = Vec::new();
    let mut messages = Vec::new();
    for line in stderr.lines().map(str::trim_end) {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<Value>(line) {
            Ok(Value::Array(items)) => diagnostics.extend(items),
            Ok(value @ Value::Object(_)) if value.get("code").is_some_and(Value::is_string) => {
                diagnostics.push(value);
            }
            Ok(value @ Value::Object(_)) => events.push(value),
            _ => match leading_code(line) {
                Some(code) => diagnostics.push(json!({"code": code, "message": line})),
                None => messages.push(Value::from(line)),
            },
        }
    }
    if !diagnostics.is_empty() {
        body.insert("diagnostics".to_owned(), Value::Array(diagnostics));
    }
    if !events.is_empty() {
        body.insert("events".to_owned(), Value::Array(events));
    }
    if !messages.is_empty() {
        body.insert("messages".to_owned(), Value::Array(messages));
    }
    if captured.stdout_cut || captured.stderr_cut {
        body.insert("truncated".to_owned(), Value::Bool(true));
    }
    if captured.timed_out {
        body.insert("timed_out".to_owned(), Value::Bool(true));
    }
    Reply {
        is_error: captured.timed_out || captured.exit_code != Some(0),
        body: Value::Object(body),
    }
}
