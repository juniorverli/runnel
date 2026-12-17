//! Response-derived waits share the engine and the ordinary retry supervisor.
use super::{BackoffIssue, HttpResponse, reads_secret};
use crate::execution::{ExecutionError, MemoryBudget, Result, retained_value_bytes};
use crate::expression::{Context, Page, Template, python_literal, python_scalar_literal};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::sync::Arc;

#[derive(Clone)]
pub(in crate::execution) struct ResponseWait {
    template: Template,
    config: Map<String, Value>,
    parameters: Value,
    pub(super) maximum: Option<f64>,
}

impl ResponseWait {
    pub(super) fn compile(
        object: &Map<String, Value>,
        config: &Map<String, Value>,
        is_secret: &dyn Fn(&str) -> bool,
    ) -> std::result::Result<Self, BackoffIssue> {
        let template = object
            .get("wait_time_in_seconds")
            .and_then(Value::as_str)
            .and_then(|text| Template::parse_response_backoff(text).ok())
            .ok_or(BackoffIssue::ResponseTemplate)?;
        if reads_secret(&template, is_secret) {
            return Err(BackoffIssue::ResponseTemplate);
        }
        let parameters = match object.get("$parameters") {
            Some(Value::Object(bag))
                if bag.len() <= 64
                    && serde_json::to_vec(bag).is_ok_and(|bytes| bytes.len() <= 16_384) =>
            {
                Value::Object(bag.clone())
            }
            None => Value::Object(Map::new()),
            _ => return Err(BackoffIssue::ResponseTemplate),
        };
        let maximum = object
            .get("max_waiting_time_in_seconds")
            .map(|value| {
                let seconds = match value {
                    Value::String(text) => {
                        let limit = Template::parse_backoff_limit(text)
                            .map_err(|_| BackoffIssue::ResponseTemplate)?;
                        if reads_secret(&limit, is_secret) {
                            return Err(BackoffIssue::ResponseTemplate);
                        }
                        let config = selected_config(&limit, config);
                        evaluate(
                            &limit,
                            &config,
                            &parameters,
                            None,
                            DateTime::UNIX_EPOCH,
                            None,
                        )
                        .map_err(|_| BackoffIssue::ResponseTemplate)?
                        .ok_or(BackoffIssue::ResponseTemplate)?
                    }
                    Value::Number(number) => number.as_f64().ok_or(BackoffIssue::Unsupported)?,
                    _ => return Err(BackoffIssue::Unsupported),
                };
                super::declared_seconds(seconds)
            })
            .transpose()?;
        let config = selected_config(&template, config);
        Ok(Self {
            template,
            config,
            parameters,
            maximum,
        })
    }

    pub(super) fn reads_body(&self) -> bool {
        self.template.may_read_response()
    }

    pub(super) fn seconds(
        &self,
        response: Option<&HttpResponse>,
        now: DateTime<Utc>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<f64>> {
        let seconds = evaluate(
            &self.template,
            &self.config,
            &self.parameters,
            response,
            now,
            Some(memory),
        )?;
        Ok(seconds.filter(|seconds| seconds.is_finite() && *seconds > 0.0))
    }
}

fn selected_config(template: &Template, config: &Map<String, Value>) -> Map<String, Value> {
    template
        .config_keys()
        .into_iter()
        .filter_map(|key| config.get(&key).map(|value| (key, value.clone())))
        .collect()
}

fn evaluate(
    template: &Template,
    config: &Map<String, Value>,
    parameters: &Value,
    response: Option<&HttpResponse>,
    now: DateTime<Utc>,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<Option<f64>> {
    use crate::strict_json::{ParseFailure, RetainedGuard, parse_strict_json_guarded};
    // Cover the input contexts and conversion/lookup/result copies with the same
    // retained-size model as buffered pages. This is an estimate, not a process-RSS cap.
    let context_bytes = config
        .iter()
        .fold(retained_value_bytes(parameters), |bytes, (key, value)| {
            bytes
                .saturating_add(key.len())
                .saturating_add(256)
                .saturating_add(retained_value_bytes(value))
        })
        .saturating_add(response.map_or(0, |response| {
            response.headers.iter().fold(0usize, |bytes, (key, value)| {
                bytes
                    .saturating_add(key.len())
                    .saturating_add(value.len())
                    .saturating_add(256)
            })
        }));
    let wire_bytes = response
        .filter(|_| template.may_read_response())
        .map_or(0, |response| response.body.capacity());
    let _contexts = memory
        .map(|memory| {
            memory.reserve_or_fail(wire_bytes.saturating_add(context_bytes.saturating_mul(4)))
        })
        .transpose()?;
    let guard = match memory {
        Some(memory) => RetainedGuard::budgeted(memory, memory.limit())?,
        None => RetainedGuard::capped(64 * 1024 * 1024),
    };
    let body = match response.filter(|_| template.may_read_response()) {
        Some(response) => match parse_strict_json_guarded(&response.body, &guard) {
            Ok(body) => body,
            Err(ParseFailure::Invalid) => Value::Object(Map::new()),
            Err(ParseFailure::Budget) => return Err(ExecutionError::Budget),
        },
        None => Value::Object(Map::new()),
    };
    let _body = guard.into_permit()?;
    let _engine = memory
        .map(|memory| memory.reserve_or_fail(retained_value_bytes(&body).saturating_mul(4)))
        .transpose()?;
    let headers = response
        .and_then(|response| serde_json::to_value(&response.headers).ok())
        .unwrap_or_else(|| Value::Object(Map::new()));
    let empty = Map::new();
    let context = Context {
        config,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now,
    };
    let page = Page {
        response: &body,
        headers: &headers,
        last_record: &Value::Null,
        record: &Value::Null,
        last_page_size: 0,
        last_page_token_value: None,
        page_size: None,
        parameters,
    };
    // The shared evaluator charges allocations inside this reserved workspace. Keep
    // every permit alive until the result has become a scalar wait.
    const MAX_EVALUATION_BYTES: usize = 4 * 1024 * 1024;
    let allowance = memory.map_or(MAX_EVALUATION_BYTES, |memory| {
        memory
            .limit()
            .saturating_sub(memory.used())
            .min(MAX_EVALUATION_BYTES)
    });
    let _evaluation = memory
        .map(|memory| memory.reserve_or_fail(allowance))
        .transpose()?;
    match template.page_value_bounded(&context, &page, allowance) {
        Ok(value) => Ok(number(value)),
        Err(ExecutionError::Budget) => Err(ExecutionError::Budget),
        Err(_) => Ok(None),
    }
}

fn number(value: Value) -> Option<f64> {
    // The header template renders, is literal-evaluated when possible, then goes through Python float().
    let value = match value {
        Value::String(text) => python_literal(text.trim())
            .or_else(|| python_scalar_literal(text.trim()))
            .unwrap_or(Value::String(text)),
        other => other,
    };
    match &value {
        Value::Number(number) => number.as_f64(),
        Value::Bool(_) | Value::String(_) => crate::pycompat::to_float(&value),
        _ => None,
    }
}
