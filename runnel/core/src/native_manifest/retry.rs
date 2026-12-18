//! Lowering of retry handlers, backoff strategies and the request rate budget.

use super::*;

pub(super) fn lower_retry(retry: &Value, path: &str) -> Result<Value, Diagnostic> {
    let Some(handlers) = retry.get("handlers") else {
        return lower_retry_handler(retry, path);
    };
    for key in ["max_attempts", "max_total_wait_seconds", "backoff", "rules"] {
        if retry.get(key).is_some() {
            return Err(invalid(
                format!("{path}/{key}"),
                "retry.handlers replaces retry.max_attempts, retry.max_total_wait_seconds, retry.backoff and retry.rules; set them inside each handler.",
            ));
        }
    }
    let lowered = handlers
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, handler)| lower_retry_handler(handler, &format!("{path}/handlers/{index}")))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(json!({"type": "CompositeErrorHandler", "error_handlers": lowered}))
}

pub(super) fn lower_retry_handler(handler: &Value, path: &str) -> Result<Value, Diagnostic> {
    let mut lowered = json!({"type": "DefaultErrorHandler"});
    if let Some(attempts) = handler["max_attempts"].as_u64() {
        lowered["max_retries"] = json!(attempts - 1);
    }
    if let Some(seconds) = handler["max_total_wait_seconds"].as_u64() {
        lowered["max_total_wait_seconds"] = json!(seconds);
    }
    if let Some(strategies) = handler.get("backoff").and_then(Value::as_array) {
        lowered["backoff_strategies"] = Value::Array(
            strategies
                .iter()
                .map(lower_backoff)
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    if let Some(rules) = handler.get("rules").and_then(Value::as_array) {
        lowered["response_filters"] = Value::Array(
            rules
                .iter()
                .enumerate()
                .map(|(index, rule)| lower_rule(rule, &format!("{path}/rules/{index}")))
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    Ok(lowered)
}

pub(super) fn lower_rule(rule: &Value, path: &str) -> Result<Value, Diagnostic> {
    let action = rule["action"]
        .as_str()
        .ok_or_else(|| invalid(path, "A rule needs an action."))?;
    let mut filter = json!({"type": "HttpResponseFilter", "action": action.to_ascii_uppercase()});
    copy_fields(
        rule,
        &mut filter,
        &[
            ("failure_type", "failure_type"),
            ("http_codes", "http_codes"),
            ("error_message_contains", "error_message_contains"),
            ("error_message", "error_message"),
            ("predicate", "predicate"),
        ],
    );
    Ok(filter)
}

/// One backoff strategy: an object of exactly one key, named for the strategy.
pub(super) fn lower_backoff(strategy: &Value) -> Result<Value, Diagnostic> {
    let (name, fields) = strategy.as_object().unwrap().iter().next().unwrap();
    let (kind, renames): (&str, &[(&str, &str)]) = match name.as_str() {
        "constant" => (
            "ConstantBackoffStrategy",
            &[
                ("delay_seconds", "backoff_time_in_seconds"),
                ("jitter_seconds", "jitter_range_in_seconds"),
            ],
        ),
        "exponential" => (
            "ExponentialBackoffStrategy",
            &[
                ("factor", "factor"),
                ("jitter_seconds", "jitter_range_in_seconds"),
            ],
        ),
        "from_header" => (
            "WaitTimeFromHeader",
            &[
                ("header", "header"),
                ("regex", "regex"),
                ("max_wait_seconds", "max_waiting_time_in_seconds"),
            ],
        ),
        "until_header" => (
            "WaitUntilTimeFromHeader",
            &[
                ("header", "header"),
                ("regex", "regex"),
                ("min_wait", "min_wait"),
                ("max_wait_seconds", "max_waiting_time_in_seconds"),
            ],
        ),
        _ => (
            "WaitTimeFromResponse",
            &[
                ("wait_seconds", "wait_time_in_seconds"),
                ("max_wait_seconds", "max_waiting_time_in_seconds"),
            ],
        ),
    };
    let mut lowered = json!({"type": kind});
    copy_fields(fields, &mut lowered, renames);
    Ok(lowered)
}

pub(super) fn lower_budget(budget: &Value, source: &mut Value) -> Result<(), Diagnostic> {
    if let Some(maximum) = budget["max_concurrency"].as_u64() {
        source["concurrency_level"] = json!({
            "type": "ConcurrencyLevel", "default_concurrency": 1, "max_concurrency": maximum
        });
    }
    match (
        budget.get("max_requests"),
        budget["window_seconds"].as_u64(),
    ) {
        (Some(limit), Some(seconds)) => {
            if budget.get("policies").is_some() {
                return Err(invalid(
                    "/api_budget/policies",
                    "Set max_requests with window_seconds, or policies, not both.",
                ));
            }
            source["api_budget"] = json!({
                "type": "HTTPAPIBudget",
                "policies": [{
                    "type": "FixedWindowCallRatePolicy",
                    "call_limit": limit,
                    "period": format!("PT{seconds}S"),
                    "matchers": []
                }]
            });
        }
        (None, None) => {
            if let Some(policies) = budget.get("policies").and_then(Value::as_array) {
                let lowered = policies
                    .iter()
                    .enumerate()
                    .map(|(index, policy)| {
                        lower_policy(policy, &format!("/api_budget/policies/{index}"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                source["api_budget"] = json!({"type": "HTTPAPIBudget", "policies": lowered});
            }
        }
        _ => {
            return Err(invalid(
                "/api_budget",
                "Set max_requests and window_seconds together.",
            ));
        }
    }
    let extras = [
        ("reset_header", "ratelimit_reset_header"),
        ("remaining_header", "ratelimit_remaining_header"),
        ("rate_limit_statuses", "status_codes_for_ratelimit_hit"),
    ];
    match source.get_mut("api_budget") {
        Some(lowered) => copy_fields(budget, lowered, &extras),
        None => {
            if let Some((key, _)) = extras.iter().find(|(key, _)| budget.get(key).is_some()) {
                return Err(invalid(
                    format!("/api_budget/{key}"),
                    "Set policies, or max_requests with window_seconds, to use this field.",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn lower_policy(policy: &Value, path: &str) -> Result<Value, Diagnostic> {
    let matchers: Vec<Value> = policy["matchers"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|matcher| {
            let mut lowered = json!({"type": "HttpRequestRegexMatcher"});
            copy_fields(
                matcher,
                &mut lowered,
                &[
                    ("method", "method"),
                    ("url_base", "url_base"),
                    ("path_pattern", "url_path_pattern"),
                    ("params", "params"),
                    ("headers", "headers"),
                    ("weight", "weight"),
                ],
            );
            lowered
        })
        .collect();
    match policy["type"].as_str() {
        Some("fixed_window") => {
            require_fields(policy, path, &["max_requests"])?;
            let period = match (policy.get("window_seconds"), policy.get("window")) {
                (Some(seconds), None) => format!("PT{seconds}S"),
                (None, Some(window)) => window.as_str().unwrap().to_owned(),
                _ => {
                    return Err(invalid(
                        path,
                        "A fixed_window policy needs one of window_seconds or window.",
                    ));
                }
            };
            allow_fields(
                policy,
                path,
                &["max_requests", "window_seconds", "window", "matchers"],
            )?;
            Ok(json!({
                "type": "FixedWindowCallRatePolicy",
                "call_limit": policy["max_requests"],
                "period": period,
                "matchers": matchers,
            }))
        }
        Some("moving_window") => {
            require_fields(policy, path, &["rates"])?;
            allow_fields(policy, path, &["rates", "matchers"])?;
            let rates: Vec<Value> = policy["rates"]
                .as_array()
                .unwrap()
                .iter()
                .map(|rate| json!({"limit": rate["limit"], "interval": rate["window"]}))
                .collect();
            Ok(json!({"type": "MovingWindowCallRatePolicy", "rates": rates, "matchers": matchers}))
        }
        Some("unlimited") => {
            allow_fields(policy, path, &["matchers"])?;
            Ok(json!({"type": "UnlimitedCallRatePolicy", "matchers": matchers}))
        }
        _ => Err(invalid(
            format!("{path}/type"),
            "policy type must be fixed_window, moving_window, or unlimited.",
        )),
    }
}
