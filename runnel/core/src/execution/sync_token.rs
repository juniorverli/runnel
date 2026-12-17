//! Opaque sync tokens captured from the terminal response of a pagination pass.
//!
//! This module only selects a candidate; the runner owns pass completion and durable publication.
use super::compile::{fields_of, option};
use super::request::{OptionField, header_value_ok};
use super::{ExecutionError, MemoryBudget, Result, retained_value_bytes};
use crate::expression::{Context, Page, Template, python_literal, truthy};
use serde_json::{Map, Value};
use std::sync::Arc;

/// The same limit applies to response candidates, bootstrap tokens and persisted state.
use crate::commit::MAX_SYNC_TOKEN_BYTES as MAX_TOKEN_BYTES;
const MAX_PATH_PARTS: usize = 32;

/// Compile the appropriate cursor while keeping the ordinary cursor implementation unchanged.
pub(super) fn compile_cursor(
    value: &Value,
    context: &Context<'_>,
    is_secret: &dyn Fn(&str) -> bool,
) -> Result<super::cursor::Cursor> {
    if value.get("type").and_then(Value::as_str) == Some("SyncTokenCursor") {
        super::cursor::sync_token_cursor(compile(value, context, is_secret)?)
    } else {
        super::cursor::cursor(value, context)
    }
}

/// Partial-pass recovery and multi-window streams cannot safely commit an opaque token.
pub(super) fn validate_stream(stream: &super::Stream, delegated: bool) -> Result<()> {
    use super::cursor::CursorKind;
    use super::request::QueryParameter;
    if stream
        .cursor
        .as_ref()
        .is_some_and(|cursor| cursor.kind == CursorKind::SyncToken)
        && (stream.partition.is_some()
            || stream.async_retriever.is_some()
            || !stream.decoder.selects()
            || stream.query.iter().any(|(_, parameter)| {
                matches!(
                    parameter,
                    QueryParameter::PropertyChunks { .. }
                        | QueryParameter::DynamicProperties {
                            chunking: Some(_),
                            ..
                        }
                )
            })
            || stream.pagination_reset.is_some()
            || stream.request_window_splitting.is_some()
            || stream.rules.iter().any(|rule| {
                matches!(
                    rule.action.as_str(),
                    "IGNORE" | "RESET_PAGINATION" | "SPLIT_REQUEST_WINDOW"
                )
            })
            || delegated)
    {
        return Err(ExecutionError::Unsupported);
    }
    Ok(())
}

pub(super) fn validate_parent(stream: &super::Stream) -> Result<()> {
    if stream
        .cursor
        .as_ref()
        .is_some_and(|cursor| cursor.kind == super::cursor::CursorKind::SyncToken)
    {
        return Err(ExecutionError::Unsupported);
    }
    Ok(())
}

#[derive(Clone)]
pub(super) struct SyncTokenCursor {
    token_path: Vec<String>,
    pub(super) token_option: OptionField,
    completion: Option<Template>,
    pub(super) initial_token: Option<String>,
    pub(super) cursor_field: Option<String>,
    parameters: Value,
}

fn page<'a>(response: &'a Value, headers: &'a Value, parameters: &'a Value) -> Page<'a> {
    Page {
        response,
        headers,
        last_record: &Value::Null,
        record: &Value::Null,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters,
    }
}

fn render_config(
    value: &Value,
    context: &Context<'_>,
    parameters: &Value,
    is_secret: &dyn Fn(&str) -> bool,
) -> Result<String> {
    let text = value.as_str().ok_or(ExecutionError::Configuration)?;
    let template = Template::parse_sync_token_config(text)?;
    if template.sync_token_reads_secret(is_secret) {
        return Err(ExecutionError::UnsafeRequest);
    }
    let rendered =
        template.sync_token_render(context, &page(&Value::Null, &Value::Null, parameters))?;
    if rendered.len() > MAX_TOKEN_BYTES {
        return Err(ExecutionError::Budget);
    }
    // InterpolatedString applies Python literal evaluation. A parsed string is unquoted;
    // all other values remain text here, matching the initial token's valid_types=(str,).
    Ok(match python_literal(&rendered) {
        Some(Value::String(text)) => text,
        _ => rendered,
    })
}

pub(super) fn compile(
    value: &Value,
    context: &Context<'_>,
    is_secret: &dyn Fn(&str) -> bool,
) -> Result<SyncTokenCursor> {
    fields_of(value, "SyncTokenCursor")?;
    let parameters = match value.get("$parameters") {
        None => Value::Object(Map::new()),
        Some(Value::Object(bag))
            if bag.len() <= 64
                && serde_json::to_vec(bag).is_ok_and(|bytes| bytes.len() <= MAX_TOKEN_BYTES) =>
        {
            Value::Object(bag.clone())
        }
        Some(_) => return Err(ExecutionError::Configuration),
    };
    let path = value
        .get("token_path")
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?;
    if path.is_empty() || path.len() > MAX_PATH_PARTS {
        return Err(ExecutionError::Unsupported);
    }
    let token_path = path
        .iter()
        .map(|part| render_config(part, context, &parameters, is_secret))
        .collect::<Result<Vec<_>>>()?;
    // Glob paths select multiple values in dpath, which this bounded subset does not implement.
    if token_path
        .iter()
        .any(|part| part.contains(['*', '?', '[', ']']))
    {
        return Err(ExecutionError::Unsupported);
    }
    let token_option = option(
        value
            .get("token_option")
            .ok_or(ExecutionError::Configuration)?,
    )?;
    let completion = value
        .get("completion_condition")
        .map(|value| {
            let text = value.as_str().ok_or(ExecutionError::Configuration)?;
            let template = Template::parse_sync_token_completion(text)?;
            if template.sync_token_reads_secret(is_secret) {
                return Err(ExecutionError::UnsafeRequest);
            }
            Ok(template)
        })
        .transpose()?;
    let initial_token = value
        .get("initial_token")
        .map(|value| render_config(value, context, &parameters, is_secret))
        .transpose()?;
    let cursor_field = value
        .get("cursor_field")
        .map(|value| render_config(value, context, &parameters, is_secret))
        .transpose()?;
    let cursor = SyncTokenCursor {
        token_path,
        token_option,
        completion,
        initial_token,
        cursor_field,
        parameters,
    };
    if let Some(token) = &cursor.initial_token {
        cursor.validate_token(token)?;
    }
    Ok(cursor)
}

impl SyncTokenCursor {
    /// Refuse a token that cannot be safely sent on a later pass.
    pub(super) fn validate_token(&self, token: &str) -> Result<()> {
        if token.len() > MAX_TOKEN_BYTES {
            return Err(ExecutionError::Budget);
        }
        if self.token_option.header && !header_value_ok(token) {
            return Err(ExecutionError::UnsafeRequest);
        }
        Ok(())
    }

    /// Select a terminal response's token only after the completion condition passes.
    pub(super) fn candidate(
        &self,
        context: &Context<'_>,
        response: &Value,
        headers: &Value,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<String>> {
        if let Some(completion) = &self.completion {
            // The engine adapter builds JSON and engine copies. Reserve them against the
            // shared budget before cloning, then hold a separate bounded evaluation workspace.
            // Only configuration actually read is bound, and a header-only condition never
            // converts the response (which can contain a wide opaque integer token).
            let keys = completion.config_keys();
            let map_bytes = |map: &Map<String, Value>| {
                map.iter().fold(0usize, |size, (key, value)| {
                    size.saturating_add(key.len())
                        .saturating_add(256)
                        .saturating_add(retained_value_bytes(value))
                })
            };
            let config_bytes = keys.iter().fold(0usize, |size, key| {
                context.config.get(key).map_or(size, |value| {
                    size.saturating_add(key.len())
                        .saturating_add(256)
                        .saturating_add(retained_value_bytes(value))
                })
            });
            let body = if completion.may_read_response() {
                response
            } else {
                &Value::Null
            };
            let inputs = config_bytes
                .saturating_add(map_bytes(context.partition))
                .saturating_add(map_bytes(context.interval))
                .saturating_add(retained_value_bytes(body))
                .saturating_add(retained_value_bytes(headers))
                .saturating_add(retained_value_bytes(&self.parameters))
                .saturating_add(1024)
                .saturating_mul(4);
            let _inputs = memory.reserve_or_fail(inputs)?;
            let config = keys
                .iter()
                .filter_map(|key| {
                    context
                        .config
                        .get(key)
                        .map(|value| (key.clone(), value.clone()))
                })
                .collect();
            let empty = Map::new();
            let safe_context = Context {
                config: &config,
                partition: context.partition,
                interval: context.interval,
                state: &empty,
                now: context.now,
            };
            let allowance = memory
                .limit()
                .saturating_sub(memory.used())
                .min(4 * 1024 * 1024);
            if allowance == 0 {
                return Err(ExecutionError::Budget);
            }
            let _workspace = memory.reserve_or_fail(allowance)?;
            let result = completion.page_value_bounded(
                &safe_context,
                &page(body, headers, &self.parameters),
                allowance,
            )?;
            let result = match result {
                Value::String(text) => python_literal(&text).unwrap_or(Value::String(text)),
                value => value,
            };
            let falsy_text = matches!(&result, Value::String(s) if matches!(s.as_str(), "False" | "false" | "{}" | "[]" | "()" | "" | "0" | "0.0"));
            if falsy_text || !truthy(&result) {
                return Ok(None);
            }
        }
        let mut value = response;
        for part in &self.token_path {
            value = match value {
                Value::Object(map) => match map.get(part) {
                    Some(value) => value,
                    None => return Ok(None),
                },
                Value::Array(items) => match part
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| items.get(index))
                {
                    Some(value) => value,
                    None => return Ok(None),
                },
                _ => return Ok(None),
            };
        }
        let token = match value {
            Value::Null => return Ok(None),
            Value::String(token) if token.is_empty() => return Ok(None),
            Value::String(token) if token.len() > MAX_TOKEN_BYTES => {
                return Err(ExecutionError::Budget);
            }
            Value::String(token) => token.clone(),
            Value::Number(number) => {
                let text = number.to_string();
                let digits = text.strip_prefix('-').unwrap_or(&text);
                if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(ExecutionError::Configuration);
                }
                if text == "-0" { "0".to_owned() } else { text }
            }
            _ => return Err(ExecutionError::Configuration),
        };
        self.validate_token(&token)?;
        Ok(Some(token))
    }

    #[cfg(test)]
    fn candidate_unbudgeted(
        &self,
        context: &Context<'_>,
        response: &Value,
        headers: &Value,
    ) -> Result<Option<String>> {
        self.candidate(
            context,
            response,
            headers,
            &MemoryBudget::new(64 * 1024 * 1024),
        )
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/sync_token/tests.rs"]
mod tests;
