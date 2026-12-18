//! Shared bounded HTTP send and retry loop for asynchronous source jobs.
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn bounded_send<H: HttpPort + ?Sized, C: Clock + ?Sized>(
    #[cfg(feature = "otel")] stream: &str,
    observation: Option<(&dyn crate::execution::RequestObserver, &str)>,
    control: &mut dyn LeaseSupervisor,
    clock: &mut C,
    cancellation: Option<&dyn CancellationPort>,
    budget: Option<&crate::execution::budget::ApiBudget>,
    budget_state: &std::sync::Mutex<BudgetState>,
    http: &mut H,
    report: &mut ExecutionReport,
    usage: &crate::execution::concurrency::RunUsage,
    limits: &Limits,
    request: &HttpRequest,
    phase: AsyncRequestPhase,
    rules: &[crate::execution::retry::Rule],
    retry_delay_total: &std::sync::Mutex<Duration>,
    max_bytes: usize,
    timeout: Duration,
    auth_refresh_at: Option<DateTime<Utc>>,
) -> Result<HttpResponse> {
    // Each async phase retains only its own most recent failed attempt.
    let mut last_failure = None;
    let result = (|| {
        let started = clock.elapsed();
        let mut waits = 0;
        let mut group_waited = Duration::ZERO;
        let mut retries = 0;
        'request: loop {
            crate::execution::requester_transport::ensure_supported(http, &request.transport)?;
            let reservation = crate::execution::concurrency::wait_for_response_capacity(
                usage,
                max_bytes,
                limits.total_bytes,
                || {
                    if cancellation.is_some_and(CancellationPort::is_cancelled) {
                        return Err(ExecutionError::Cancelled);
                    }
                    control.before_effect(clock.now())?;
                    if auth_refresh_at.is_some_and(|at| clock.now() >= at) {
                        return Err(ExecutionError::AsyncTokenExpired);
                    }
                    let remaining = timeout
                        .checked_sub(clock.elapsed().saturating_sub(started))
                        .filter(|remaining| !remaining.is_zero())
                        .ok_or(ExecutionError::Deadline)?;
                    control.bound_timeout(clock.now(), remaining)?;
                    if usage.requests() >= limits.requests {
                        return Err(ExecutionError::Budget);
                    }
                    Ok(())
                },
            )?;
            loop {
                if cancellation.is_some_and(CancellationPort::is_cancelled) {
                    return Err(ExecutionError::Cancelled);
                }
                control.before_effect(clock.now())?;
                if auth_refresh_at.is_some_and(|at| clock.now() >= at) {
                    return Err(ExecutionError::AsyncTokenExpired);
                }
                let remaining = timeout
                    .checked_sub(clock.elapsed().saturating_sub(started))
                    .filter(|remaining| !remaining.is_zero())
                    .ok_or(ExecutionError::Deadline)?;
                control.bound_timeout(clock.now(), remaining)?;
                let (wait, grouped, wait_error, max_waits) = {
                    let mut state = budget_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let wait = state.try_acquire_call(budget, request, clock.elapsed());
                    (wait, state.grouped(), state.wait_error(), state.max_waits())
                };
                match wait {
                    None => break,
                    Some(wait) => {
                        if usage.requests() >= limits.requests {
                            return Err(ExecutionError::Budget);
                        }
                        let remaining = timeout
                            .checked_sub(clock.elapsed().saturating_sub(started))
                            .filter(|remaining| !remaining.is_zero())
                            .ok_or_else(|| wait_error.clone())?;
                        group_waited = group_waited.saturating_add(wait);
                        if wait >= remaining
                            || waits >= max_waits
                            || (grouped && group_waited > crate::execution::budget::MAX_GROUP_WAIT)
                        {
                            return Err(wait_error);
                        }
                        waits += 1;
                        let wake_at = clock.elapsed().saturating_add(wait);
                        while clock.elapsed() < wake_at {
                            if cancellation.is_some_and(CancellationPort::is_cancelled) {
                                return Err(ExecutionError::Cancelled);
                            }
                            control.before_effect(clock.now())?;
                            let wait_left = wake_at.saturating_sub(clock.elapsed());
                            let call_left = timeout
                                .checked_sub(clock.elapsed().saturating_sub(started))
                                .filter(|remaining| !remaining.is_zero())
                                .ok_or_else(|| wait_error.clone())?;
                            if wait_left >= call_left {
                                return Err(wait_error);
                            }
                            let slice = control.bound_timeout(
                                clock.now(),
                                wait_left.min(Duration::from_millis(100)),
                            )?;
                            if slice.is_zero() {
                                return Err(wait_error);
                            }
                            clock.sleep(slice);
                        }
                    }
                }
            }
            if cancellation.is_some_and(CancellationPort::is_cancelled) {
                return Err(ExecutionError::Cancelled);
            }
            control.before_effect(clock.now())?;
            if auth_refresh_at.is_some_and(|at| clock.now() >= at) {
                return Err(ExecutionError::AsyncTokenExpired);
            }
            let remaining = timeout
                .checked_sub(clock.elapsed().saturating_sub(started))
                .filter(|remaining| !remaining.is_zero())
                .ok_or(ExecutionError::Deadline)?;
            let timeout = control.bound_timeout(clock.now(), remaining)?;
            let reservation = reserve_async_request(usage, limits, reservation)?;
            let request_limit = reservation.amount();
            report.requests += 1;
            // Creation has no provider idempotency contract: a lost response or
            // retryable error must leave the durable Creating intent unresolved.
            // Other phases retain their compiled retry policy.
            let attempt_started = observation.map(|_| clock.elapsed());
            let send = || {
                http.send(
                    request,
                    request_limit,
                    timeout.min(crate::execution::limits::REQUEST_TIMEOUT),
                )
            };
            #[cfg(feature = "otel")]
            let sent =
                crate::telemetry::request(stream, request.method.as_str(), send, |response| {
                    response.status
                });
            #[cfg(not(feature = "otel"))]
            let sent = {
                let mut send = send;
                send()
            };
            if let (Some((observer, stream)), Some(started)) = (observation, attempt_started) {
                let status = match &sent {
                    Ok(response) => crate::execution::StatusClass::from_status(response.status),
                    Err(ExecutionError::HttpResponseBudget { status }) => {
                        crate::execution::StatusClass::from_status(*status)
                    }
                    Err(_) => crate::execution::StatusClass::TransportError,
                };
                observer.attempt_finished(stream, status, clock.elapsed().saturating_sub(started));
            }
            match &sent {
                Ok(response) if response.body.len() <= request_limit => {
                    reservation.consume(response.body.len());
                }
                _ => drop(reservation),
            }
            let transport = rules.iter().find(|rule| rule.transport);
            let answer = match sent {
                Ok(response) => Some(response),
                Err(error) => {
                    if let ExecutionError::HttpResponseBudget { status } = error {
                        last_failure = Some(crate::execution::retry::status_diagnostic(
                            status,
                            retries as u32 + 1,
                        ));
                        return Err(ExecutionError::Budget);
                    }
                    if error == ExecutionError::Http && phase == AsyncRequestPhase::Creation {
                        return Err(ExecutionError::SourceHttp(
                            crate::execution::retry::transport_diagnostic(1),
                        ));
                    }
                    if error != ExecutionError::Http || transport.is_none() {
                        return Err(error);
                    }
                    None
                }
            };
            let (rule, response, diagnostic) = if let Some(response) = answer {
                // Do not inspect response predicates until the byte bound has passed.
                last_failure = Some(
                    crate::execution::retry::status_diagnostic(response.status, retries as u32 + 1)
                        .with_request_id(&response.headers),
                );
                budget_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .update_response(
                        budget,
                        request,
                        &response,
                        clock.elapsed(),
                        clock.now().timestamp_millis(),
                    );
                if response.body.len() > request_limit {
                    return Err(ExecutionError::Budget);
                }
                report.response_bytes = report.response_bytes.saturating_add(response.body.len());
                let resolution =
                    crate::execution::retry::resolve_response(rules, &response, &request.url)
                        .ok_or(ExecutionError::Configuration)?;
                let diagnostic = resolution
                    .diagnostic(Some(response.status), retries as u32 + 1)
                    .with_request_id(&response.headers);
                match resolution.action.as_str() {
                    "SUCCESS" => return Ok(response),
                    // A good response remains readable even when an IGNORE filter matches.
                    "IGNORE" if (200..300).contains(&response.status) => {
                        return Ok(response);
                    }
                    // An absent report (a 404 the manifest ignores) is a job with no data.
                    "IGNORE" => return Err(ExecutionError::AsyncJobIgnored),
                    "RETRY" | "RATE_LIMITED" => (resolution.rule, Some(response), diagnostic),
                    "FAIL" | "REFRESH_TOKEN_THEN_RETRY" => {
                        return Err(ExecutionError::SourceHttp(diagnostic));
                    }
                    // Async jobs cannot reset pagination or split request windows here.
                    // Compiler guards reject these; keep defensive failures persistable.
                    _ => return Err(ExecutionError::Unsupported),
                }
            } else {
                (
                    transport.ok_or(ExecutionError::Http)?,
                    None,
                    crate::execution::retry::transport_diagnostic(retries as u32 + 1),
                )
            };
            last_failure = Some(diagnostic.clone());
            if phase == AsyncRequestPhase::Creation {
                return Err(ExecutionError::SourceHttp(diagnostic));
            }
            if retries >= limits.request_retries(rule.retries) {
                return Err(ExecutionError::SourceHttp(diagnostic.exhausted()));
            }
            usage
                .reserve_retry(limits.retries)
                .map_err(|_| ExecutionError::SourceHttp(diagnostic.exhausted()))?;
            let (delay, constant, reason) = rule.retry_wait_classified(
                retries,
                response.as_ref(),
                clock.now(),
                usage.memory(),
                &mut || clock.jitter_unit(),
            )?;
            let wait_budget = limits.wait_budget(rule.wait_budget);
            let mut retry_delay_total = retry_delay_total
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let total = retry_delay_total.checked_add(delay);
            if constant {
                let total = total.ok_or(ExecutionError::Budget)?;
                if total > wait_budget {
                    return Err(ExecutionError::Budget);
                }
                *retry_delay_total = total;
            } else {
                *retry_delay_total = total
                    .filter(|total| *total <= wait_budget)
                    .ok_or(ExecutionError::WaitExceedsBudget)?;
            }
            drop(retry_delay_total);
            let wake_at = clock.elapsed().saturating_add(delay);
            let time_stop = || ExecutionError::RetryWaitExceedsDeadline { wake_at, constant };
            let remaining = timeout
                .checked_sub(clock.elapsed().saturating_sub(started))
                .filter(|remaining| !remaining.is_zero())
                .ok_or_else(time_stop)?;
            if delay >= remaining {
                return Err(time_stop());
            }
            report.retries += 1;
            retries += 1;
            if let Some((observer, stream)) = observation {
                observer.retry_scheduled(
                    stream,
                    reason,
                    crate::execution::RetryAttempt::new(retries),
                );
            }
            let wait_started = observation.map(|_| clock.elapsed());
            let wait_result = (|| {
                while clock.elapsed() < wake_at {
                    if cancellation.is_some_and(CancellationPort::is_cancelled) {
                        return Err(ExecutionError::Cancelled);
                    }
                    control.before_effect(clock.now())?;
                    let wait_left = wake_at.saturating_sub(clock.elapsed());
                    let call_left = timeout
                        .checked_sub(clock.elapsed().saturating_sub(started))
                        .filter(|remaining| !remaining.is_zero())
                        .ok_or_else(time_stop)?;
                    if wait_left >= call_left {
                        return Err(time_stop());
                    }
                    let slice = control
                        .bound_timeout(clock.now(), wait_left.min(Duration::from_millis(100)))?;
                    if slice.is_zero() {
                        return Err(ExecutionError::RetryWaitExceedsDeadline {
                            wake_at,
                            constant: true,
                        });
                    }
                    clock.sleep(slice);
                }
                Ok(())
            })();
            if let (Some((observer, stream)), Some(started)) = (observation, wait_started) {
                observer.backoff_waited(stream, clock.elapsed().saturating_sub(started));
            }
            wait_result?;
            continue 'request;
        }
    })();
    result.map_err(|error| match last_failure {
        Some(diagnostic) => error.with_http_diagnostic(diagnostic),
        None => error,
    })
}
