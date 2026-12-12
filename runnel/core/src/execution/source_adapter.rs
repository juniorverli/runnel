//! Bridge from a compiled Airbyte manifest to the family-neutral source port.
use super::{ExecutionError, ExecutionOutcome, ExecutionPlan};

impl crate::sources::SourceAdapter for ExecutionPlan {
    fn source_type(&self) -> &'static str {
        crate::sources::SourceType::API.as_str()
    }

    fn execute(
        &self,
        context: crate::sources::SourceRunContext<'_>,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        let started = context.clock.elapsed();
        let mode = context.mode;
        let mut outcome = self.execute_with_cursor_state(
            context.http,
            context.secrets,
            context.clock,
            context.sink,
            context.limits,
            context.mode,
            context.pins,
            context.committed_cursor_states,
            context.allow_incremental,
            context.lease_supervisor,
            context.cancellation,
        )?;

        // Source-only reads have no destination publication receipt to gate
        // provider-job cleanup. Once extraction succeeds, consume the export
        // job before returning records to the caller. Committed executions
        // still defer this same cleanup until their publication boundary.
        if matches!(mode, super::Mode::Read) {
            let prior_requests = outcome.report.requests;
            let prior_bytes = outcome.report.response_bytes;
            super::runner::run_async_cleanups(
                std::mem::take(&mut outcome.async_cleanup_requests),
                context.http,
                &self.insecure_http_hosts,
                context.clock,
                context.limits,
                started,
                prior_requests,
                prior_bytes,
                &mut outcome.async_cleanup_retry_delay,
                self.budget.as_ref(),
                outcome.async_cleanup_budget_state.as_mut(),
                Some(&mut outcome.report),
            );
        }
        Ok(outcome)
    }
}
