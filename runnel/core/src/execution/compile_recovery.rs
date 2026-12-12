//! Compilation of a retriever's request-recovery policies: the bounded
//! pagination reset and the datetime request-window splitting that a response
//! rule can ask for.
use super::compile::fields_of;
use super::cursor::{Cursor, CursorKind};
use super::plan::{PaginationResetPlan, RequestWindowSplittingPlan};
use super::{ExecutionError, Result};
use serde_json::Value;

/// `pagination_reset` of a retriever. The supported record-count limit requires
/// unfiltered records; cursor splitting additionally requires ascending delivery.
pub(super) fn pagination_reset_plan(
    retriever: &Value,
    cursor: Option<&Cursor>,
    record_filter_present: bool,
) -> Result<Option<PaginationResetPlan>> {
    retriever
        .get("pagination_reset")
        .map(|reset| {
            fields_of(reset, "PaginationReset")?;
            if reset.get("type").and_then(Value::as_str) != Some("PaginationReset") {
                return Err(ExecutionError::Unsupported);
            }
            let split_using_cursor = match reset.get("action").and_then(Value::as_str) {
                Some("RESET") => false,
                Some("SPLIT_USING_CURSOR") => true,
                _ => return Err(ExecutionError::Unsupported),
            };
            if split_using_cursor
                && !cursor.is_some_and(|cursor| {
                    cursor.kind == CursorKind::Datetime
                        && cursor.start_option.is_some()
                        && !cursor.data_feed
                })
            {
                return Err(ExecutionError::Unsupported);
            }
            let limit = reset
                .get("limits")
                .filter(|limits| !limits.is_null())
                .map(|limits| {
                    fields_of(limits, "PaginationResetLimits")?;
                    if limits.get("type").and_then(Value::as_str) != Some("PaginationResetLimits") {
                        return Err(ExecutionError::Unsupported);
                    }
                    limits["number_of_records"]
                        .as_u64()
                        .and_then(|value| usize::try_from(value).ok())
                        .filter(|value| *value > 0)
                        .ok_or(ExecutionError::Configuration)
                })
                .transpose()?;
            if limit.is_some()
                && (record_filter_present
                    || cursor.is_some_and(|cursor| cursor.client_side || cursor.data_feed))
            {
                return Err(ExecutionError::Unsupported);
            }
            Ok(PaginationResetPlan {
                split_using_cursor,
                limit,
            })
        })
        .transpose()
}

/// `request_window_splitting` of a retriever: it needs a stepped datetime
/// cursor that sends both bounds of its window.
pub(super) fn request_window_splitting_plan(
    retriever: &Value,
    cursor: Option<&Cursor>,
) -> Result<Option<RequestWindowSplittingPlan>> {
    retriever
        .get("request_window_splitting")
        .map(|policy| {
            fields_of(policy, "RequestWindowSplitting")?;
            if policy.get("type").and_then(Value::as_str) != Some("RequestWindowSplitting") {
                return Err(ExecutionError::Unsupported);
            }
            let failure_message = policy
                .get("failure_message")
                .map(|value| {
                    let message = value.as_str().ok_or(ExecutionError::Configuration)?;
                    if message.len() > 256 || message.contains(['\r', '\n', '{', '}']) {
                        return Err(ExecutionError::Unsupported);
                    }
                    Ok(message.to_owned())
                })
                .transpose()?;
            let min_split_window = policy
                .get("min_split_window")
                .map(|value| {
                    let duration = value.as_str().ok_or(ExecutionError::Configuration)?;
                    super::cursor::duration(duration, false)
                })
                .transpose()?;
            if !cursor.is_some_and(|cursor| {
                cursor.kind == CursorKind::Datetime
                    && cursor.step.is_some()
                    && cursor.start_option.is_some()
                    && cursor.end_option.is_some()
            }) {
                return Err(ExecutionError::Unsupported);
            }
            Ok(RequestWindowSplittingPlan {
                failure_message,
                min_split_window,
            })
        })
        .transpose()
}

#[cfg(test)]
#[path = "../../tests/unit/execution/compile_recovery/field_owner_tests.rs"]
mod field_owner_tests;
