//! Translation of a native stream's `incremental` block into the cursor the engine reads.
use serde_json::{Value, json};

use super::{allow_fields, copy_fields, invalid, refuse_fields, request_option, require_fields};
use crate::Diagnostic;

pub(super) fn lower_incremental(incremental: &Value, path: &str) -> Result<Value, Diagnostic> {
    match incremental.get("type").and_then(Value::as_str) {
        Some("incrementing_count") => {
            allow_fields(
                incremental,
                path,
                &[
                    "cursor_field",
                    "start",
                    "start_param",
                    "start_offset",
                    "inject_into",
                ],
            )?;
            require_fields(incremental, path, &["cursor_field"])?;
            if incremental.get("start").is_some_and(Value::is_object) {
                return Err(invalid(
                    format!("{path}/start"),
                    "An incrementing_count cursor starts at a number.",
                ));
            }
            if incremental.get("inject_into").is_some() && incremental.get("start_param").is_none()
            {
                return Err(invalid(
                    format!("{path}/inject_into"),
                    "inject_into applies to start_param; set start_param.",
                ));
            }
            let start_offset = match incremental.get("start_offset") {
                None => 0,
                Some(offset) => match offset.as_u64() {
                    Some(offset @ (0 | 1)) => offset,
                    _ => {
                        return Err(invalid(
                            format!("{path}/start_offset"),
                            "start_offset is 0 (the API filter includes the value sent) or 1 (it excludes it).",
                        ));
                    }
                },
            };
            if start_offset != 0 && incremental.get("start_param").is_none() {
                return Err(invalid(
                    format!("{path}/start_offset"),
                    "start_offset applies to start_param; set start_param.",
                ));
            }
            let mut cursor = json!({"type": "IncrementingCountCursor"});
            // Zero is the default and stays out of the lowered cursor, so a manifest that spells
            // it keeps the cursor identity of one that does not.
            if start_offset != 0 {
                cursor["start_offset"] = json!(start_offset);
            }
            copy_fields(
                incremental,
                &mut cursor,
                &[("cursor_field", "cursor_field"), ("start", "start_value")],
            );
            if let Some(param) = incremental.get("start_param") {
                let location = incremental["inject_into"]
                    .as_str()
                    .unwrap_or("request_parameter");
                cursor["start_value_option"] = request_option(param, location);
            }
            return Ok(cursor);
        }
        Some("sync_token") => {
            allow_fields(
                incremental,
                path,
                &[
                    "cursor_field",
                    "token_path",
                    "token_param",
                    "completion_condition",
                    "initial_token",
                    "inject_into",
                ],
            )?;
            require_fields(incremental, path, &["token_path", "token_param"])?;
            let location = incremental["inject_into"]
                .as_str()
                .unwrap_or("request_parameter");
            let mut cursor = json!({
                "type": "SyncTokenCursor",
                "token_option": request_option(&incremental["token_param"], location),
            });
            copy_fields(
                incremental,
                &mut cursor,
                &[
                    ("cursor_field", "cursor_field"),
                    ("token_path", "token_path"),
                    ("completion_condition", "completion_condition"),
                    ("initial_token", "initial_token"),
                ],
            );
            return Ok(cursor);
        }
        _ => {}
    }
    require_fields(incremental, path, &["cursor_field", "format", "start"])?;
    refuse_fields(
        incremental,
        path,
        &[
            "token_path",
            "token_param",
            "completion_condition",
            "initial_token",
            "start_offset",
        ],
    )?;
    let mut cursor = json!({"type": "DatetimeBasedCursor"});
    copy_fields(
        incremental,
        &mut cursor,
        &[
            ("cursor_field", "cursor_field"),
            ("format", "datetime_format"),
            ("read_formats", "cursor_datetime_formats"),
            ("step", "step"),
            ("granularity", "cursor_granularity"),
            ("lookback", "lookback_window"),
            ("beyond", "beyond"),
            ("is_data_feed", "is_data_feed"),
            ("is_client_side_incremental", "is_client_side_incremental"),
        ],
    );
    for (field, target) in [("start", "start_datetime"), ("end", "end_datetime")] {
        if let Some(bound) = incremental.get(field) {
            if bound.is_number() {
                return Err(invalid(
                    format!("{path}/{field}"),
                    "A datetime cursor takes a date string or template; a number is for an incrementing_count cursor.",
                ));
            }
            cursor[target] = if let Some(template) = bound.get("template") {
                template.clone()
            } else if bound.is_object() {
                let mut definition =
                    json!({"type": "MinMaxDatetime", "datetime": bound["datetime"]});
                copy_fields(bound, &mut definition, &[("format", "datetime_format")]);
                definition
            } else {
                json!({
                    "type": "MinMaxDatetime", "datetime": bound, "datetime_format": incremental["format"]
                })
            };
        }
    }
    let location = incremental["inject_into"]
        .as_str()
        .unwrap_or("request_parameter");
    for (field, target) in [
        ("start_param", "start_time_option"),
        ("end_param", "end_time_option"),
    ] {
        if let Some(param) = incremental.get(field) {
            cursor[target] = request_option(param, location);
        }
    }
    Ok(cursor)
}
