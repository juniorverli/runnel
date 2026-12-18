//! Retry budget admission and supervised waits.
use super::*;

/// The longest sleep slice between cancellation and lease checks.
const MAX_SLEEP_SLICE: Duration = Duration::from_secs(1);

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Wait before retrying a request, within the run's retry budgets: the
    /// request's attempt cap (the rule's, the run's and the per-request ceiling), the run's
    /// retry count, the total retry delay, and the
    /// time left before the run deadline (minus the reserved commit tail).
    /// Exhausted budgets fail before sleeping: with `Budget` and `Deadline`
    /// for a constant wait, as before, and with `WaitExceedsBudget` for every
    /// other strategy's wait.
    pub(in crate::execution) fn back_off_source(
        &mut self,
        stream: Option<&str>,
        rule: &Rule,
        attempts: &mut usize,
        response: Option<&HttpResponse>,
        diagnostic: SourceHttpDiagnostic,
    ) -> Result<()> {
        self.back_off_with_diagnostic(stream, rule, attempts, response, Some(diagnostic.clone()))
            .map_err(|error| error.with_http_diagnostic(diagnostic))
    }

    fn back_off_with_diagnostic(
        &mut self,
        stream: Option<&str>,
        rule: &Rule,
        attempts: &mut usize,
        response: Option<&HttpResponse>,
        diagnostic: Option<SourceHttpDiagnostic>,
    ) -> Result<()> {
        // What the server asked for is kept before any budget can refuse the wait: a streaming
        // reconnect that follows a failed open honours it.
        self.usage.note_server_wait(
            response
                .and_then(|response| super::retry_after_seconds(response, self.clock.now()))
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok()),
        );
        let exhausted = || {
            diagnostic
                .clone()
                .map_or(ExecutionError::Budget, |diagnostic| {
                    ExecutionError::SourceHttp(diagnostic.exhausted())
                })
        };
        if *attempts >= self.limits.request_retries(rule.retries) {
            return Err(exhausted());
        }
        let (delay, constant, reason) = self.retry_wait(rule, *attempts, response)?;
        let budget = self.limits.wait_budget(rule.wait_budget);
        let mut retry_delay = self
            .retry_delay
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let total = retry_delay.checked_add(delay);
        if constant {
            let total = total.ok_or(ExecutionError::Budget)?;
            if total > budget {
                return Err(ExecutionError::Budget);
            }
            if delay >= self.work_remaining()? {
                return Err(ExecutionError::Deadline);
            }
            *retry_delay = total;
        } else {
            let total = total
                .filter(|total| *total <= budget)
                .ok_or(ExecutionError::WaitExceedsBudget)?;
            if delay >= self.work_remaining()? {
                return Err(ExecutionError::WaitExceedsBudget);
            }
            *retry_delay = total;
        }
        drop(retry_delay);
        *attempts += 1;
        self.usage
            .reserve_retry(self.limits.retries)
            .map_err(|_| exhausted())?;
        self.report.retries += 1;
        let observation = self.plan.request_observer.as_ref().zip(stream);
        if let Some((observer, stream)) = observation {
            observer.retry_scheduled(
                stream,
                reason,
                crate::execution::RetryAttempt::new(*attempts),
            );
        }
        let started = observation.map(|_| self.clock.elapsed());
        let result = self.sleep_within_run(delay);
        if let (Some((observer, stream)), Some(started)) = (observation, started) {
            observer.backoff_waited(stream, self.clock.elapsed().saturating_sub(started));
        }
        result
    }

    /// The time left before the run deadline minus the reserved commit tail
    /// (`Limits::elapsed`, which the commit entry points cap). Unlike
    /// [`Runner::remaining`], it is not bounded by the lease renewal point:
    /// a wait renews the lease between its slices instead.
    pub(in crate::execution) fn work_remaining(&self) -> Result<Duration> {
        self.limits
            .elapsed
            .checked_sub(self.clock.elapsed().saturating_sub(self.start))
            .filter(|d| !d.is_zero())
            .ok_or(ExecutionError::Deadline)
    }

    /// Sleep `wait` through the run's clock in slices of at most
    /// [`MAX_SLEEP_SLICE`] that never pass the lease renewal point. Before
    /// each slice the run observes cancellation and renews its lease when
    /// due, so a long wait neither outlives the lease nor ignores a cancel.
    /// Callers have already checked that `wait` fits [`Runner::work_remaining`].
    pub(in crate::execution) fn sleep_within_run(&mut self, wait: Duration) -> Result<()> {
        let mut left = wait;
        while !left.is_zero() {
            self.before_effect()?;
            let slice = match self.lease_supervisor.as_deref() {
                Some(supervisor) => supervisor.bound_timeout(self.clock.now(), left)?,
                None => left,
            }
            .min(MAX_SLEEP_SLICE);
            self.clock.sleep(slice);
            left = left.saturating_sub(slice);
        }
        Ok(())
    }

    /// The wait before retry number `attempts + 1`, and whether it is a
    /// constant one (`ConstantBackoffStrategy`). With no declared strategy,
    /// or none that yields, the default exponential backoff applies.
    fn retry_wait(
        &self,
        rule: &Rule,
        attempts: usize,
        response: Option<&HttpResponse>,
    ) -> Result<(Duration, bool, crate::execution::RetryReason)> {
        rule.retry_wait_classified(
            attempts,
            response,
            self.clock.now(),
            self.usage.memory(),
            &mut || self.clock.jitter_unit(),
        )
    }
}
