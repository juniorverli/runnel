//! Conversion of Airbyte error handlers, backoff strategies and the API budget.

use super::*;

pub(super) fn convert_retry(handler: &Value, path: &str) -> Result<Value, Diagnostic> {
    if handler["type"] != "CompositeErrorHandler" {
        return convert_retry_handler(handler, path);
    }
    let handlers = handler["error_handlers"]
        .as_array()
        .filter(|handlers| !handlers.is_empty())
        .ok_or_else(|| unsupported(format!("{path}/error_handlers")))?;
    let converted = handlers
        .iter()
        .enumerate()
        .map(|(index, inner)| {
            convert_retry_handler(inner, &format!("{path}/error_handlers/{index}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(json!({"handlers": converted}))
}

pub(super) fn convert_retry_handler(handler: &Value, path: &str) -> Result<Value, Diagnostic> {
    kind(handler, "DefaultErrorHandler", path)?;
    let mut native = json!({});
    if let Some(retries) = handler.get("max_retries") {
        native["max_attempts"] = json!(
            retries
                .as_u64()
                .and_then(|count| count.checked_add(1))
                .ok_or_else(|| unsupported(format!("{path}/max_retries")))?
        );
    }
    if let Some(strategies) = handler.get("backoff_strategies") {
        let strategies = strategies
            .as_array()
            .filter(|strategies| !strategies.is_empty())
            .ok_or_else(|| unsupported(format!("{path}/backoff_strategies")))?;
        native["backoff"] = Value::Array(
            strategies
                .iter()
                .enumerate()
                .map(|(index, strategy)| {
                    convert_backoff(strategy, &format!("{path}/backoff_strategies/{index}"))
                })
                .collect::<Result<_, _>>()?,
        );
    }
    if let Some(filters) = handler.get("response_filters") {
        let filters = filters
            .as_array()
            .filter(|filters| !filters.is_empty())
            .ok_or_else(|| unsupported(format!("{path}/response_filters")))?;
        native["rules"] = Value::Array(
            filters
                .iter()
                .enumerate()
                .map(|(index, filter)| {
                    convert_rule(filter, &format!("{path}/response_filters/{index}"))
                })
                .collect::<Result<_, _>>()?,
        );
    }
    Ok(native)
}

pub(super) fn convert_backoff(strategy: &Value, path: &str) -> Result<Value, Diagnostic> {
    let (name, renames): (&str, &[(&str, &str)]) = match strategy["type"].as_str() {
        Some("ConstantBackoffStrategy") => (
            "constant",
            &[
                ("backoff_time_in_seconds", "delay_seconds"),
                ("jitter_range_in_seconds", "jitter_seconds"),
            ],
        ),
        Some("ExponentialBackoffStrategy") => (
            "exponential",
            &[
                ("factor", "factor"),
                ("jitter_range_in_seconds", "jitter_seconds"),
            ],
        ),
        Some("WaitTimeFromHeader") => (
            "from_header",
            &[
                ("header", "header"),
                ("regex", "regex"),
                ("max_waiting_time_in_seconds", "max_wait_seconds"),
            ],
        ),
        Some("WaitUntilTimeFromHeader") => (
            "until_header",
            &[
                ("header", "header"),
                ("regex", "regex"),
                ("min_wait", "min_wait"),
                ("max_waiting_time_in_seconds", "max_wait_seconds"),
            ],
        ),
        Some("WaitTimeFromResponse") => (
            "from_response",
            &[
                ("wait_time_in_seconds", "wait_seconds"),
                ("max_waiting_time_in_seconds", "max_wait_seconds"),
            ],
        ),
        _ => return Err(unsupported(format!("{path}/type"))),
    };
    let mut fields = json!({});
    copy_fields(strategy, &mut fields, renames);
    Ok(json!({ name: fields }))
}

pub(super) fn convert_rule(filter: &Value, path: &str) -> Result<Value, Diagnostic> {
    kind(filter, "HttpResponseFilter", path)?;
    let action = filter["action"]
        .as_str()
        .ok_or_else(|| unsupported(format!("{path}/action")))?;
    let mut native = json!({"action": action.to_ascii_lowercase()});
    copy_fields(
        filter,
        &mut native,
        &[
            ("failure_type", "failure_type"),
            ("http_codes", "http_codes"),
            ("error_message_contains", "error_message_contains"),
            ("error_message", "error_message"),
            ("predicate", "predicate"),
        ],
    );
    Ok(native)
}

fn is_positive_integer(value: &Value) -> bool {
    value.as_u64().is_some_and(|number| number >= 1)
}

pub(super) fn convert_budget(budget: &Value) -> Result<Value, Diagnostic> {
    kind(budget, "HTTPAPIBudget", "/api_budget")?;
    let policies = budget["policies"]
        .as_array()
        .ok_or_else(|| unsupported("/api_budget/policies"))?;
    let mut converted = Vec::with_capacity(policies.len());
    for (index, policy) in policies.iter().enumerate() {
        let path = format!("/api_budget/policies/{index}");
        let mut native = match policy["type"].as_str() {
            Some("FixedWindowCallRatePolicy") => {
                if !is_positive_integer(&policy["call_limit"]) {
                    return Err(unsupported_integer(format!("{path}/call_limit")));
                }
                json!({"type": "fixed_window", "max_requests": policy["call_limit"], "window": policy["period"]})
            }
            Some("MovingWindowCallRatePolicy") => {
                let rates = policy["rates"]
                    .as_array()
                    .ok_or_else(|| unsupported(format!("{path}/rates")))?;
                let rates: Vec<Value> = rates
                    .iter()
                    .enumerate()
                    .map(|(rate_index, rate)| {
                        if !is_positive_integer(&rate["limit"]) {
                            return Err(unsupported_integer(format!(
                                "{path}/rates/{rate_index}/limit"
                            )));
                        }
                        Ok(json!({"limit": rate["limit"], "window": rate["interval"]}))
                    })
                    .collect::<Result<_, _>>()?;
                json!({"type": "moving_window", "rates": rates})
            }
            Some("UnlimitedCallRatePolicy") => json!({"type": "unlimited"}),
            _ => return Err(unsupported(format!("{path}/type"))),
        };
        let matchers = policy["matchers"]
            .as_array()
            .ok_or_else(|| unsupported(format!("{path}/matchers")))?;
        if !matchers.is_empty() {
            native["matchers"] = Value::Array(
                matchers
                    .iter()
                    .map(|matcher| {
                        let mut out = json!({});
                        copy_fields(
                            matcher,
                            &mut out,
                            &[
                                ("method", "method"),
                                ("url_base", "url_base"),
                                ("url_path_pattern", "path_pattern"),
                                ("params", "params"),
                                ("headers", "headers"),
                                ("weight", "weight"),
                            ],
                        );
                        out
                    })
                    .collect(),
            );
        }
        converted.push(native);
    }
    let mut native = json!({"policies": converted});
    copy_fields(
        budget,
        &mut native,
        &[
            ("ratelimit_reset_header", "reset_header"),
            ("ratelimit_remaining_header", "remaining_header"),
            ("status_codes_for_ratelimit_hit", "rate_limit_statuses"),
        ],
    );
    // The native list holds at least one status; an empty one is left out, so the default (429)
    // applies.
    if native["rate_limit_statuses"]
        .as_array()
        .is_some_and(Vec::is_empty)
    {
        native
            .as_object_mut()
            .expect("an object")
            .remove("rate_limit_statuses");
    }
    Ok(native)
}
