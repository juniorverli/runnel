//! Model calls, retries, billing and durable result settlement.

use super::estimate::{backoff, item_seed};
use super::*;
use crate::budget::{GlobalError, Refused};
use crate::cache::CacheError;
use crate::model::{Charge, ModelErrorKind, ModelRequest, ModelResponse};
use crate::prompt::CODE_INVALID_REQUEST;

impl Shared<'_, '_> {
    /// The input check, the budget reservation, the call and the settlement of one request.
    pub(super) fn priced(
        &self,
        model: &mut dyn Model,
        task: &Task,
        request: &ModelRequest,
        audio: Option<&AudioInput>,
        max_output: u64,
        sink: &Sink<'_>,
    ) -> Option<OpOutcome> {
        let exec = self.exec;
        let budget = exec.block.budget.as_ref();
        let input = self.input_tokens(model, request, audio)?;
        if budget
            .and_then(|b| b.max_input_tokens_per_item)
            .is_some_and(|cap| input.total_tokens > cap)
        {
            return Some(OpOutcome::TooLarge(KEY_MAX_INPUT));
        }
        let estimate = Estimate::of(input, max_output, exec.block.model.pricing.as_ref());
        self.call(model, task, request, estimate, sink)
    }

    /// Checks the call against the stage's limits and then the installation's, in that order, and
    /// reserves its estimate at each level. `false` means the run stopped.
    fn reserve(&self, estimate: Estimate, task: &Task) -> bool {
        let reserved = self.with(|state| {
            if state.stop.is_some() {
                return false;
            }
            match state.spend.reserve(estimate) {
                Ok(()) => {}
                Err(Refused::Calls(cap)) => {
                    state.stop(StopReason::CallsExhausted(cap));
                    self.wake.notify_all();
                    return false;
                }
                Err(Refused::Limit(reached)) => {
                    state.stop(StopReason::TokenLimit(reached));
                    self.wake.notify_all();
                    return false;
                }
            }
            state.stats.provider_calls += 1;
            state.operations[task.plan].provider_calls += 1;
            true
        });
        if !reserved {
            return false;
        }
        let Some(global) = self.exec.options.global.as_ref() else {
            return true;
        };
        // The ledger is read and written outside the lock: its latency must not hold the workers
        // that are settling their calls.
        let Err(error) = global.reserve(estimate.tokens) else {
            return true;
        };
        self.with(|state| {
            state.spend.release(estimate);
            state.stats.provider_calls -= 1;
            state.operations[task.plan].provider_calls -= 1;
            state.stop(match error {
                GlobalError::Over(reached) => StopReason::TokenLimit(reached),
                GlobalError::Unreachable(message) => StopReason::Ledger(message),
            });
        });
        self.wake.notify_all();
        false
    }

    fn settle(&self, task: &Task, estimate: Estimate, charged: u64, charge: Option<Charge>) {
        let actual = charge.map(Estimate::actual);
        if let Some(global) = self.exec.options.global.as_ref()
            && let Err(message) = global.settle(estimate.tokens, actual.map_or(0, |a| a.tokens))
        {
            // The answer of this call is still kept; no further call is made.
            self.stop(StopReason::Ledger(message));
        }
        self.tpm.settle(
            actual.map_or(0, |a| a.tokens) as i64 - charged as i64,
            self.ctx.clock,
        );
        self.with(|state| {
            state.spend.settle(estimate, actual);
            if let Some(charge) = charge {
                let input = charge.usage.input_tokens;
                let output = charge.usage.billed_output_tokens().unwrap_or(0);
                state.stats.cost_usd += charge.cost_usd;
                state.stats.input_tokens += input;
                state.stats.output_tokens += output;
                let paid = &mut state.operations[task.plan];
                paid.cost_usd += charge.cost_usd;
                paid.input_tokens += input;
                paid.output_tokens += output;
            }
        });
    }

    fn record_charge(&self, charge: Option<Charge>) -> bool {
        match self.ctx.spend.zip(charge) {
            Some((recorder, charge)) => match recorder.record(charge) {
                Ok(()) => true,
                Err(error) => {
                    self.stop(StopReason::Spend(error));
                    false
                }
            },
            None => true,
        }
    }

    /// The input size of `request`: `countTokens` when an item cap needs the real figure, an estimate
    /// from the text and the audio length otherwise. `None` means the run stopped.
    fn input_tokens(
        &self,
        model: &mut dyn Model,
        request: &ModelRequest,
        audio: Option<&AudioInput>,
    ) -> Option<crate::model::TokenCount> {
        let exec = self.exec;
        let needs_count = exec
            .block
            .budget
            .as_ref()
            .is_some_and(|b| b.max_input_tokens_per_item.is_some());
        if needs_count && !self.stopped() {
            self.rpm.acquire(1, self.ctx.clock);
            self.with(|state| state.stats.count_token_calls += 1);
            match model.count_tokens(request) {
                Ok(count) => return Some(count),
                Err(error) if error.kind == ModelErrorKind::Auth => {
                    self.stop(StopReason::Auth);
                    return None;
                }
                // Any other failure falls back to the estimate.
                Err(_) => {}
            }
        }
        Some(estimate_tokens(request, audio))
    }

    /// The call with its retries. `None` means the run stopped.
    fn call(
        &self,
        model: &mut dyn Model,
        task: &Task,
        request: &ModelRequest,
        estimate: Estimate,
        sink: &Sink<'_>,
    ) -> Option<OpOutcome> {
        let exec = self.exec;
        let clock = self.ctx.clock;
        let max_attempts = exec.block.rate.max_attempts.max(1);
        let mut attempts = 0u32;
        let mut recitations = 0u32;
        let mut invalid_answers = 0u32;
        loop {
            self.rpm.acquire(1, clock);
            let charged = self.tpm.acquire(estimate.tokens, clock);
            let permit = self.aimd.acquire();
            if self.stopped() || !self.reserve(estimate, task) {
                self.aimd.finished(permit);
                self.tpm.settle(-(charged as i64), clock);
                return None;
            }
            let response = model.generate(request);
            let charge = match &response {
                Ok(response) => Some(response.charge()),
                Err(error) => error.charge,
            };
            self.settle(task, estimate, charged, charge);
            let error = match response {
                Ok(response) => {
                    self.aimd.succeeded(permit);
                    self.with(|state| state.consecutive_failures = 0);
                    let accepted = sink.accept(&response);
                    let entries = if accepted.is_ok() {
                        sink.entries(self.ctx.cache, &response)
                    } else {
                        Ok(Vec::new())
                    };
                    let persisted = match entries {
                        Ok(entries) => match self.ctx.spend {
                            Some(recorder) => recorder.record_with_results(
                                response.charge(),
                                self.ctx.cache,
                                &entries,
                            ),
                            None => self
                                .ctx
                                .cache
                                .put_many(&entries)
                                .map_err(|error| StopReason::Cache(error.0)),
                        },
                        Err(error) => {
                            if !self.record_charge(charge) {
                                return None;
                            }
                            Err(StopReason::Cache(error.0))
                        }
                    };
                    if let Err(stop) = persisted {
                        self.stop(stop);
                        return None;
                    }
                    match accepted {
                        Ok(done) => {
                            return Some(OpOutcome::Done(Box::new(done)));
                        }
                        Err(error) => {
                            if invalid_answers < SPECIAL_RETRIES {
                                invalid_answers += 1;
                                self.with(|state| {
                                    state.stats.note_retry(RetryReason::InvalidOutput);
                                });
                                continue;
                            }
                            return Some(OpOutcome::Failed(error));
                        }
                    }
                }
                Err(error) => error,
            };
            if error.kind == ModelErrorKind::RateLimited {
                self.aimd.rate_limited(permit);
            } else {
                self.aimd.finished(permit);
            }
            if !self.record_charge(charge) {
                return None;
            }
            if error.kind == ModelErrorKind::Auth {
                self.stop(StopReason::Auth);
                return None;
            }
            if error.retryable() {
                let tripped = self.with(|state| {
                    state.consecutive_failures += 1;
                    state.consecutive_failures >= exec.options.breaker_threshold
                });
                if tripped {
                    self.stop(StopReason::CircuitOpen);
                    return None;
                }
                attempts += 1;
                if attempts >= max_attempts {
                    return Some(OpOutcome::Failed(ItemError {
                        code: error.code(),
                        retryable: true,
                    }));
                }
                let reason = RetryReason::of_kind(error.kind).unwrap_or(RetryReason::Transport);
                self.with(|state| state.stats.note_retry(reason));
                let wait = backoff(&item_seed(task, exec), attempts, error.retry_after);
                clock.sleep(wait);
                continue;
            }
            // The provider answered: it is up.
            self.with(|state| state.consecutive_failures = 0);
            let special = match error.kind {
                ModelErrorKind::Recitation => Some(&mut recitations),
                ModelErrorKind::InvalidOutput => Some(&mut invalid_answers),
                _ => None,
            };
            if let Some(count) = special
                && *count < SPECIAL_RETRIES
            {
                *count += 1;
                let reason = RetryReason::of_kind(error.kind).unwrap_or(RetryReason::InvalidOutput);
                self.with(|state| state.stats.note_retry(reason));
                continue;
            }
            let code = match error.kind {
                ModelErrorKind::InvalidRequest => CODE_INVALID_REQUEST,
                _ => error.code(),
            };
            return Some(OpOutcome::Failed(ItemError::permanent(code)));
        }
    }
}

/// Where the answer of a call goes: a whole operation under one key, or the units of an analysis,
/// each under its own key.
pub(super) enum Sink<'a> {
    Operation {
        plan: &'a PlannedOperation,
        key: &'a CacheKey,
    },
    Units {
        plan: &'a PlannedOperation,
        units: &'a [PlannedUnit],
        asked: &'a [usize],
        input: &'a str,
        stored_at: &'a str,
        /// The values the cache already had for the units that are not asked again.
        known: &'a Map<String, Value>,
    },
}

impl Sink<'_> {
    /// The row part of an answer that fits its schema; the error when it does not.
    fn accept(&self, response: &ModelResponse) -> Result<Done, ItemError> {
        match self {
            Self::Operation { plan, .. } => Ok(Done {
                output: response.output.clone(),
                columns: prompt::columns(plan, &response.output)?,
                model_version: response.model_version.clone(),
                usage: response.usage,
                cost_usd: response.cost_usd,
            }),
            Self::Units {
                plan,
                units,
                asked,
                known,
                ..
            } => {
                let fresh = analysis::check(units, asked, &response.output)?;
                let mut merged = (*known).clone();
                for (name, value) in fresh {
                    merged.entry(name).or_insert(value);
                }
                Ok(Done {
                    columns: analysis::columns(&plan.operation.name, units, &merged),
                    output: Value::Object(merged),
                    model_version: response.model_version.clone(),
                    usage: response.usage,
                    cost_usd: response.cost_usd,
                })
            }
        }
    }

    /// Keeps the answer: one entry for an operation; one per asked unit that the cache lacks.
    fn entries(
        &self,
        cache: &dyn ResultCache,
        response: &ModelResponse,
    ) -> Result<Vec<(CacheKey, CachedResult)>, CacheError> {
        match self {
            Self::Operation { key, .. } => Ok(vec![(
                (*key).clone(),
                CachedResult::from_response(response),
            )]),
            Self::Units {
                units,
                asked,
                input,
                stored_at,
                ..
            } => {
                let values = analysis::check(units, asked, &response.output).map_err(|_| {
                    CacheError("an answer that was checked is not checkable".to_owned())
                })?;
                let mut entries = Vec::new();
                for &index in *asked {
                    let unit = &units[index];
                    let key = analysis::field_key(&unit.digest, input);
                    if cache.get(&key)?.is_none() {
                        entries.push((key, analysis::stored(unit, &values, response, stored_at)));
                    }
                }
                Ok(entries)
            }
        }
    }
}
