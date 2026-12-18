use super::ExecutionReport;
use crate::execution::budget::{ApiBudget, BudgetState};
use crate::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, Limits, MemoryBudget, insecure_guard,
    requester_transport, retry,
};
use std::{sync::Arc, time::Duration};

pub(in crate::execution) struct AsyncCleanupRequest {
    #[cfg(feature = "otel")]
    pub(in crate::execution) stream: String,
    pub(in crate::execution) request: HttpRequest,
    pub(in crate::execution) rules: Vec<retry::Rule>,
    pub(in crate::execution) memory: Arc<MemoryBudget>,
}

/// Run provider cleanup after its owning operation succeeds. Source-only reads
/// have no publication step; committed runs call this only after publication.
/// Cleanup failures remain best-effort and do not change the owning outcome. A cleanup request
/// passes the pipeline's `insecure_http_hosts` like every other request of the run: one for an
/// unlisted `http://` host is refused here, and counts as a failed cleanup.
#[allow(clippy::too_many_arguments)]
pub(in crate::execution) fn run_async_cleanups(
    requests: Vec<AsyncCleanupRequest>,
    http: &mut dyn HttpPort,
    insecure_http_hosts: &crate::insecure_http::InsecureHttpHosts,
    clock: &mut dyn Clock,
    limits: &Limits,
    run_started_elapsed: Duration,
    prior_requests: usize,
    prior_bytes: usize,
    retry_delay_total: &mut Duration,
    budget: Option<&ApiBudget>,
    mut budget_state: Option<&mut BudgetState>,
    mut report: Option<&mut ExecutionReport>,
) {
    const CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);
    let mut guarded = insecure_guard::GuardedHttp::new(http, insecure_http_hosts.clone());
    let http: &mut dyn HttpPort = &mut guarded;
    let mut used_requests = prior_requests;
    let mut used_bytes = prior_bytes;
    for cleanup in requests {
        let request = cleanup.request;
        let mut retry_attempts = 0;
        'cleanup: loop {
            if requester_transport::ensure_supported(http, &request.transport).is_err() {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            }
            if used_requests >= limits.requests {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            }
            let max_bytes = limits
                .response_bytes
                .min(limits.total_bytes.saturating_sub(used_bytes));
            if max_bytes == 0 {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            }
            let mut waits = 0;
            let admitted = loop {
                let Some(remaining) = limits
                    .elapsed
                    .checked_sub(clock.elapsed().saturating_sub(run_started_elapsed))
                    .filter(|remaining| !remaining.is_zero())
                else {
                    break false;
                };
                let delay = match (budget, budget_state.as_deref_mut()) {
                    (Some(budget), Some(state)) => {
                        state.try_acquire_call(Some(budget), &request, clock.elapsed())
                    }
                    _ => None,
                };
                match delay {
                    None => break true,
                    Some(delay) if delay < remaining && waits < 8 => {
                        waits += 1;
                        clock.sleep(delay);
                    }
                    Some(_) => break false,
                }
            };
            if !admitted {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            }
            let Some(timeout) = limits
                .elapsed
                .checked_sub(clock.elapsed().saturating_sub(run_started_elapsed))
                .filter(|remaining| !remaining.is_zero())
                .map(|remaining| remaining.min(CLEANUP_TIMEOUT))
            else {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            };
            used_requests += 1;
            if let Some(report) = report.as_deref_mut() {
                report.requests += 1;
            }
            let send = || http.send(&request, max_bytes, timeout);
            #[cfg(feature = "otel")]
            let sent = crate::telemetry::request(
                &cleanup.stream,
                request.method.as_str(),
                send,
                |response| response.status,
            );
            #[cfg(not(feature = "otel"))]
            let sent = {
                let mut send = send;
                send()
            };
            let response = match sent {
                Ok(response) => Some(response),
                Err(ExecutionError::Http) => None,
                Err(_) => {
                    if let Some(report) = report.as_deref_mut() {
                        report.async_job_delete_failures += 1;
                    }
                    break 'cleanup;
                }
            };
            let rule = if let Some(response) = response.as_ref() {
                if let (Some(budget), Some(state)) = (budget, budget_state.as_deref_mut()) {
                    state.update_response(
                        Some(budget),
                        &request,
                        response,
                        clock.elapsed(),
                        clock.now().timestamp_millis(),
                    );
                }
                if response.body.len() > max_bytes {
                    if let Some(report) = report.as_deref_mut() {
                        report.async_job_delete_failures += 1;
                    }
                    break 'cleanup;
                }
                used_bytes = used_bytes.saturating_add(response.body.len());
                if let Some(report) = report.as_deref_mut() {
                    report.response_bytes =
                        report.response_bytes.saturating_add(response.body.len());
                }
                let resolution = retry::resolve_response(&cleanup.rules, response, &request.url);
                let action = resolution.map_or("FAIL", |resolution| resolution.action.as_str());
                if action == "SUCCESS"
                    || (action == "IGNORE" && (200..300).contains(&response.status))
                {
                    if let Some(report) = report.as_deref_mut() {
                        report.async_jobs_deleted += 1;
                    }
                    break 'cleanup;
                }
                if matches!(action, "RETRY" | "RATE_LIMITED") {
                    resolution.map(|resolution| resolution.rule)
                } else {
                    None
                }
            } else {
                cleanup.rules.iter().find(|rule| rule.transport)
            };
            let Some(rule) = rule else {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            };
            if retry_attempts >= limits.request_retries(rule.retries) {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            }
            let (delay, _constant) = match rule.retry_wait_drawing(
                retry_attempts,
                response.as_ref(),
                clock.now(),
                &cleanup.memory,
                &mut || clock.jitter_unit(),
            ) {
                Ok(wait) => wait,
                Err(_) => {
                    if let Some(report) = report.as_deref_mut() {
                        report.async_job_delete_failures += 1;
                    }
                    break 'cleanup;
                }
            };
            let Some(total_delay) = retry_delay_total.checked_add(delay) else {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            };
            if total_delay > limits.wait_budget(rule.wait_budget) {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            }
            let Some(remaining) = limits
                .elapsed
                .checked_sub(clock.elapsed().saturating_sub(run_started_elapsed))
                .filter(|remaining| !remaining.is_zero())
            else {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            };
            if delay >= remaining {
                if let Some(report) = report.as_deref_mut() {
                    report.async_job_delete_failures += 1;
                }
                break 'cleanup;
            }
            *retry_delay_total = total_delay;
            retry_attempts += 1;
            if let Some(report) = report.as_deref_mut() {
                report.retries += 1;
            }
            clock.sleep(delay);
        }
    }
}
