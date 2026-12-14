//! The calls a batch job would carry: the walk of [`Executor::estimate`] with the requests kept.
//!
//! Batch mode asks the model in jobs, not one call at a time. Before a job is submitted the caller
//! needs the requests that the result cache cannot answer yet, each with the cache key its answer
//! belongs under. The walk is the executor's own, so a key found here is the key a run looks up:
//! when every answer of the window is in the cache, [`Executor::run`] finds nothing to ask and builds
//! the rows from the cache alone. An operation that reads the result of another one that is not
//! cached yet has no text to send: it becomes a call after the first one is answered.

use super::*;

/// A request that no cached result answers, with the cache key of its answer.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingCall {
    /// Where the answer is kept once it arrives. An analysis call keeps its answer per unit instead:
    /// see `units`.
    pub cache_key: CacheKey,
    /// The units an analysis call answers, each with its entry. Empty for every other operation.
    pub units: Vec<crate::analysis::PendingUnit>,
    pub request: ModelRequest,
    /// The input size of the request: an estimate from the text and the audio length.
    pub estimated_input_tokens: u64,
    pub estimated_audio_tokens: u64,
    /// The most the call may return.
    pub max_output_tokens: u64,
    /// The most the call may cost at the block's prices.
    pub estimated_usd: f64,
}

impl PendingCall {
    /// What the call may add to a spend: input plus the most output.
    pub fn estimated_tokens(&self) -> u64 {
        self.estimated_input_tokens
            .saturating_add(self.max_output_tokens)
    }

    /// The identity of the request, as [`crate::call_key`] names it.
    pub fn call_key(&self) -> String {
        crate::call_key(&self.request)
    }
}

impl Executor {
    /// The requests of `items` that `cache` cannot answer and that can be sent now, in item and
    /// operation order. An item whose audio is over the byte or length cap, or whose input is over
    /// `max_input_tokens_per_item`, has none: the run gives it `skipped_too_large`. An operation
    /// whose input is missing has none either: the run fails it with its own code. A failure of
    /// the cache is the error.
    pub fn pending_calls(
        &self,
        items: &[ExecItem],
        cache: &dyn ResultCache,
    ) -> Result<Vec<PendingCall>, crate::cache::CacheError> {
        let budget = self.block.budget.as_ref();
        let max_output = budget
            .and_then(|b| b.max_output_tokens_per_item)
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS);
        let mut pending = Vec::new();
        for item in items {
            if self.too_large(item) {
                continue;
            }
            // The text each operation of this item produced, where the cache holds its answer.
            let mut texts: Vec<Option<String>> = vec![None; self.plans.len()];
            let mut answered = vec![false; self.plans.len()];
            let mut found = Vec::new();
            let mut skipped = false;
            for (index, plan) in self.plans.iter().enumerate() {
                let text = match (&plan.operation.from, self.source[index]) {
                    (Source::Operation(_), Some(source)) => {
                        if !answered[source] {
                            continue;
                        }
                        match &texts[source] {
                            Some(text) => Some(text.clone()),
                            None => continue,
                        }
                    }
                    (Source::Input(column), _) => {
                        match item.columns.get(column).and_then(Value::as_str) {
                            Some(text) => Some(text.to_owned()),
                            None => continue,
                        }
                    }
                    _ => None,
                };
                let audio = item.audio.as_ref();
                let Ok(rendered) = prompt::render_operation(
                    plan,
                    &Inputs {
                        columns: &item.columns,
                        allow: self.block.allow_input.as_deref(),
                        text: text.as_deref(),
                    },
                    audio.map(|a| AudioRef {
                        uri: &a.uri,
                        mime_type: &a.mime_type,
                    }),
                ) else {
                    continue;
                };
                if let Some(units) = self.units[index].as_deref() {
                    let input = if matches!(plan.operation.from, Source::Audio) {
                        audio.and_then(|a| analysis::input_key(Some(&a.sha256), None))
                    } else {
                        text.as_deref()
                            .and_then(|t| analysis::input_key(None, Some(t)))
                    };
                    let Some(input) = input else { continue };
                    let mut missing = Vec::new();
                    for (unit_index, unit) in units.iter().enumerate() {
                        let hit = match cache.get(&analysis::field_key(&unit.digest, &input))? {
                            Some(entry) => analysis::values_of(unit, &entry).is_some(),
                            None => false,
                        };
                        if !hit {
                            missing.push(unit_index);
                        }
                    }
                    let asked = analysis::requested_units(
                        units,
                        &missing,
                        self.options.backfill.as_deref(),
                    );
                    if asked.is_empty() {
                        answered[index] = true;
                        continue;
                    }
                    let request = analysis::request(
                        units,
                        &asked,
                        rendered.parts,
                        &self.options.pipeline,
                        &plan.operation,
                        &self.block.model,
                        u32::try_from(max_output).unwrap_or(u32::MAX),
                    );
                    let input_tokens = estimate_tokens(&request, audio);
                    if budget
                        .and_then(|b| b.max_input_tokens_per_item)
                        .is_some_and(|cap| input_tokens.total_tokens > cap)
                    {
                        skipped = true;
                        break;
                    }
                    let priced =
                        Estimate::of(input_tokens, max_output, self.block.model.pricing.as_ref());
                    found.push(PendingCall {
                        cache_key: CacheKey {
                            operation: plan.operation.name.clone(),
                            result_id: String::new(),
                        },
                        units: analysis::pending_units(
                            units,
                            &asked,
                            &input,
                            &self.options.enriched_at,
                        ),
                        request,
                        estimated_input_tokens: input_tokens.total_tokens,
                        estimated_audio_tokens: input_tokens.audio_tokens,
                        max_output_tokens: max_output,
                        estimated_usd: priced.usd,
                    });
                    continue;
                }
                let key = cache_key_of(plan, audio, &rendered);
                if let Some(hit) = cache.get(&key)?
                    && prompt::columns(plan, &hit.output).is_ok()
                {
                    answered[index] = true;
                    texts[index] = prompt::text_of(plan, &hit.output);
                    continue;
                }
                let Ok(request) = prompt::request(
                    plan,
                    rendered,
                    &self.options.pipeline,
                    &self.block.model,
                    u32::try_from(max_output).unwrap_or(u32::MAX),
                ) else {
                    continue;
                };
                let input = estimate_tokens(&request, audio);
                if budget
                    .and_then(|b| b.max_input_tokens_per_item)
                    .is_some_and(|cap| input.total_tokens > cap)
                {
                    skipped = true;
                    break;
                }
                let priced = Estimate::of(input, max_output, self.block.model.pricing.as_ref());
                found.push(PendingCall {
                    cache_key: key,
                    units: Vec::new(),
                    request,
                    estimated_input_tokens: input.total_tokens,
                    estimated_audio_tokens: input.audio_tokens,
                    max_output_tokens: max_output,
                    estimated_usd: priced.usd,
                });
            }
            if !skipped {
                pending.append(&mut found);
            }
        }
        Ok(pending)
    }

    /// Checks a submission against the stage's limits, including what the period has paid and the
    /// estimated cost of outstanding jobs (`prior_tokens`).
    ///
    /// # Errors
    /// The stop the calls would cause.
    pub fn check_budget(&self, calls: &[PendingCall], prior_tokens: u64) -> Result<(), StopReason> {
        let mut spend = Spend::new(
            self.block.budget.as_ref(),
            self.block.limits.as_ref(),
            &self.options.limit_pointer,
            prior_tokens,
            0,
        );
        for call in calls {
            spend
                .reserve(Estimate {
                    usd: call.estimated_usd,
                    tokens: call.estimated_tokens(),
                })
                .map_err(|refused| match refused {
                    Refused::Calls(cap) => StopReason::CallsExhausted(cap),
                    Refused::Limit(reached) => StopReason::TokenLimit(reached),
                })?;
        }
        if let Some(global) = self.options.global.as_ref() {
            let tokens = calls.iter().fold(0u64, |total, call| {
                total.saturating_add(call.estimated_tokens())
            });
            global.check(tokens).map_err(|error| match error {
                GlobalError::Over(reached) => StopReason::TokenLimit(reached),
                GlobalError::Unreachable(message) => StopReason::Ledger(message),
            })?;
        }
        Ok(())
    }
}

/// The cache key of the answer to `rendered`: the same key [`Shared::execute`] looks up.
fn cache_key_of(
    plan: &PlannedOperation,
    audio: Option<&AudioInput>,
    rendered: &prompt::Rendered,
) -> CacheKey {
    let texts: Vec<&str> = rendered
        .parts
        .iter()
        .filter_map(|part| match part {
            ModelPart::Text(text) => Some(text.as_str()),
            ModelPart::Audio { .. } => None,
        })
        .collect();
    let audio_sha = matches!(plan.operation.from, Source::Audio)
        .then(|| audio.map(|a| a.sha256.as_str()))
        .flatten();
    CacheKey {
        operation: plan.operation.name.clone(),
        result_id: result_id(
            audio_sha,
            &plan.operation.name,
            &plan.digest,
            &json!([rendered.system_instruction, texts]),
        ),
    }
}
