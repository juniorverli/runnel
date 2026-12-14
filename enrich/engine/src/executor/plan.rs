//! The estimate behind `runnel-enrich plan`: what a run over `items` would call and cost, without making a
//! call that is paid. The walk is the executor's own: each item's operations in dependency order,
//! each one's cache key from the same rendered prompt, so a hit here is a hit in the run.
//!
//! The input size is the executor's estimate (four characters to a token, 32 audio tokens a
//! second), or the provider's `countTokens` when a model is given. The output size is the most the
//! call may return, so the dollar figure is an upper bound. A text operation that reads an
//! operation which is not cached yet has no text to measure: it is priced over a fixed stand-in
//! text and counted as a call.

use super::*;

/// The characters of the stand-in text of an operation that reads a result that is not cached yet.
const STAND_IN_TEXT_CHARS: usize = 4000;

/// What one operation would do over the window.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OperationEstimate {
    pub operation: String,
    /// Results found in the cache.
    pub cache_hits: u64,
    /// For an analysis: each unit's cache hits and the items whose unit the run asks for.
    pub units: Vec<UnitEstimate>,
    /// Calls the run would make.
    pub calls: u64,
    pub input_tokens: u64,
    pub audio_tokens: u64,
    /// The most output the calls may return.
    pub max_output_tokens: u64,
    pub usd: f64,
}

/// What a run over a window would do, per operation and in all.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PlanEstimate {
    pub items: u64,
    /// Items over `audio.max_bytes`, `audio.max_seconds` or `max_input_tokens_per_item`: no call is made.
    pub items_skipped_too_large: u64,
    /// Items that wait for a later run under `limits.max_calls_per_run`: the first item whose calls
    /// would pass the cap, and each item after it that makes a call, in window order. Zero without
    /// a cap.
    pub over_run_cap: u64,
    pub operations: Vec<OperationEstimate>,
    /// `countTokens` calls made to measure the input.
    pub count_token_calls: u64,
}

impl PlanEstimate {
    pub fn calls(&self) -> u64 {
        self.operations.iter().map(|o| o.calls).sum()
    }

    pub fn cache_hits(&self) -> u64 {
        self.operations.iter().map(|o| o.cache_hits).sum()
    }

    pub fn input_tokens(&self) -> u64 {
        self.operations.iter().map(|o| o.input_tokens).sum()
    }

    pub fn max_output_tokens(&self) -> u64 {
        self.operations.iter().map(|o| o.max_output_tokens).sum()
    }

    pub fn usd(&self) -> f64 {
        self.operations.iter().map(|o| o.usd).sum()
    }
}

/// What a run finds for one unit of an analysis, over the items it estimates.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitEstimate {
    pub name: String,
    /// Items whose entry for the unit is in the cache.
    pub cached: u64,
    /// Items whose entry is missing, so the unit is asked for them.
    pub missing: u64,
}

/// The items a run cap leaves for later runs, given the calls of each item in window order: the first
/// item whose calls would pass `cap`, and each item after it that makes a call. Zero without a cap.
fn waiting_for_later_runs(per_item: &[u64], cap: Option<u64>) -> u64 {
    let Some(cap) = cap else {
        return 0;
    };
    let mut used = 0u64;
    let mut waiting = 0u64;
    let mut passed = false;
    for &calls in per_item {
        if !passed && used.saturating_add(calls) <= cap {
            used += calls;
            continue;
        }
        passed = true;
        if calls > 0 {
            waiting += 1;
        }
    }
    waiting
}

impl Executor {
    /// Estimates a run over `items` against `cache`. With a `model` the input of each call is
    /// measured with `countTokens`; a failed count falls back to the estimate. A failure of the cache
    /// is the error.
    pub fn estimate(
        &self,
        items: &[ExecItem],
        cache: &dyn ResultCache,
        mut model: Option<&mut dyn Model>,
    ) -> Result<PlanEstimate, crate::cache::CacheError> {
        let budget = self.block.budget.as_ref();
        let max_output = budget
            .and_then(|b| b.max_output_tokens_per_item)
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS);
        let mut estimate = PlanEstimate {
            items: items.len() as u64,
            operations: self
                .plans
                .iter()
                .enumerate()
                .map(|(index, plan)| OperationEstimate {
                    operation: plan.operation.name.clone(),
                    units: self.units[index]
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .map(|unit| UnitEstimate {
                            name: unit.name.clone(),
                            ..UnitEstimate::default()
                        })
                        .collect(),
                    ..OperationEstimate::default()
                })
                .collect(),
            ..PlanEstimate::default()
        };
        // The calls made before each item, and after the last one: the calls of item `i` are the
        // difference of its two marks.
        let mut marks = Vec::with_capacity(items.len() + 1);
        for item in items {
            marks.push(estimate.calls());
            if self.too_large(item) {
                estimate.items_skipped_too_large += 1;
                continue;
            }
            // The text each operation of this item produces, where it is known (a cache hit).
            let mut texts: Vec<Option<String>> = vec![None; self.plans.len()];
            let mut skipped = false;
            for (index, plan) in self.plans.iter().enumerate() {
                let text = match (&plan.operation.from, self.source[index]) {
                    (Source::Operation(_), Some(source)) => match &texts[source] {
                        Some(text) => Some(text.clone()),
                        None => Some("x".repeat(STAND_IN_TEXT_CHARS)),
                    },
                    (Source::Input(column), _) => {
                        match item.columns.get(column).and_then(Value::as_str) {
                            Some(text) => Some(text.to_owned()),
                            None => continue,
                        }
                    }
                    _ => None,
                };
                let known = match (&plan.operation.from, self.source[index]) {
                    (Source::Operation(_), Some(source)) => texts[source].is_some(),
                    _ => true,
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
                    let input_key = if matches!(plan.operation.from, Source::Audio) {
                        audio.and_then(|a| analysis::input_key(Some(&a.sha256), None))
                    } else {
                        text.as_deref()
                            .and_then(|t| analysis::input_key(None, Some(t)))
                    };
                    let Some(input_key) = input_key else { continue };
                    let mut missing = Vec::new();
                    for (unit_index, unit) in units.iter().enumerate() {
                        let hit = match cache.get(&analysis::field_key(&unit.digest, &input_key))? {
                            Some(entry) => analysis::values_of(unit, &entry).is_some(),
                            None => false,
                        };
                        if hit {
                            estimate.operations[index].units[unit_index].cached += 1;
                        } else {
                            missing.push(unit_index);
                        }
                    }
                    let asked = analysis::requested_units(
                        units,
                        &missing,
                        self.options.backfill.as_deref(),
                    );
                    if asked.is_empty() {
                        continue;
                    }
                    for &unit_index in &asked {
                        if missing.contains(&unit_index) {
                            estimate.operations[index].units[unit_index].missing += 1;
                        }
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
                    let input = match model.as_deref_mut() {
                        Some(model) => {
                            estimate.count_token_calls += 1;
                            model
                                .count_tokens(&request)
                                .unwrap_or_else(|_| estimate_tokens(&request, audio))
                        }
                        None => estimate_tokens(&request, audio),
                    };
                    if budget
                        .and_then(|b| b.max_input_tokens_per_item)
                        .is_some_and(|cap| input.total_tokens > cap)
                    {
                        skipped = true;
                        break;
                    }
                    let priced = Estimate::of(input, max_output, self.block.model.pricing.as_ref());
                    let row = &mut estimate.operations[index];
                    row.calls += 1;
                    row.input_tokens += input.total_tokens;
                    row.audio_tokens += input.audio_tokens;
                    row.max_output_tokens += max_output;
                    row.usd += priced.usd;
                    continue;
                }
                let texts_of_parts: Vec<&str> = rendered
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
                let key = CacheKey {
                    operation: plan.operation.name.clone(),
                    result_id: result_id(
                        audio_sha,
                        &plan.operation.name,
                        &plan.digest,
                        &json!([rendered.system_instruction, texts_of_parts]),
                    ),
                };
                if known
                    && let Some(hit) = cache.get(&key)?
                    && prompt::columns(plan, &hit.output).is_ok()
                {
                    estimate.operations[index].cache_hits += 1;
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
                let input = match model.as_deref_mut() {
                    Some(model) => {
                        estimate.count_token_calls += 1;
                        model
                            .count_tokens(&request)
                            .unwrap_or_else(|_| estimate_tokens(&request, audio))
                    }
                    None => estimate_tokens(&request, audio),
                };
                if budget
                    .and_then(|b| b.max_input_tokens_per_item)
                    .is_some_and(|cap| input.total_tokens > cap)
                {
                    skipped = true;
                    break;
                }
                let priced = Estimate::of(input, max_output, self.block.model.pricing.as_ref());
                let row = &mut estimate.operations[index];
                row.calls += 1;
                row.input_tokens += input.total_tokens;
                row.audio_tokens += input.audio_tokens;
                row.max_output_tokens += max_output;
                row.usd += priced.usd;
            }
            if skipped {
                estimate.items_skipped_too_large += 1;
            }
        }
        marks.push(estimate.calls());
        let per_item: Vec<u64> = marks.windows(2).map(|pair| pair[1] - pair[0]).collect();
        estimate.over_run_cap = waiting_for_later_runs(
            &per_item,
            self.block.limits.as_ref().and_then(|l| l.max_calls_per_run),
        );
        Ok(estimate)
    }

    /// Whether the audio of `item` is over the block's byte or length cap.
    pub(super) fn too_large(&self, item: &ExecItem) -> bool {
        let config = &self.block.audio;
        item.audio.as_ref().is_some_and(|audio| {
            audio.bytes > config.max_bytes
                || audio
                    .duration_seconds
                    .is_some_and(|s| s > f64::from(config.max_seconds))
        })
    }
}
