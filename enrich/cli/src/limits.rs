//! What the person sees of the three token limits: the per-call limits, the stage total with the
//! tokens used in the current period, and the installation total with the ledger's use.
//!
//! [`View`] is plain data: [`View::to_json`] gives the `limits` object (`call`, `pipeline`,
//! `global`) that `runnel-enrich describe --json` and `status` carry, and [`View::lines`] the text. Reading
//! the use is separate ([`stage_usage`], [`crate::ledger::usage`]), so a command that stays offline
//! builds the view without it and prints the limits only.

use chrono::{DateTime, Utc};
use runnel_enrich::{DEFAULT_MAX_OUTPUT_TOKENS, EnrichBlock, Period};
use serde_json::{Value, json};

use crate::ledger::{GlobalConfig, Usage};
use crate::spend;
use crate::store::ResultStore;

/// What a stage has spent in the current period.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StageUsage {
    pub tokens: u64,
    /// The USD equivalent of the tokens, from the prices the stage records. Zero without prices.
    pub usd: f64,
}

/// What the stage has spent in the period of `at`: the billed tokens of its attempts, which a cached
/// result that a later run reuses does not add to again.
///
/// # Errors
/// The store's failure, or a spend record that does not read.
pub fn stage_usage<C: runnel_core::commit::CommitControlPort>(
    results: &ResultStore<C>,
    pipeline: &str,
    period: Option<Period>,
    at: DateTime<Utc>,
) -> Result<StageUsage, String> {
    let (usd, tokens) = spend::spent_in(results, pipeline, period, at.date_naive())?;
    Ok(StageUsage { tokens, usd })
}

/// The pointer of the stage `stage` in the Pipeline document: `/enrich/<stage>`.
pub fn stage_pointer(stage: &str) -> String {
    format!("/enrich/{stage}")
}

/// The key of the total of the stage `stage`, as the person writes it in the Pipeline document:
/// `enrich.<stage>.budget.max_tokens`.
pub fn stage_key(stage: &str) -> String {
    format!("enrich.{stage}.budget.max_tokens")
}

/// The limits of one stage, and the use of each total when it was read.
pub struct View<'a> {
    pub block: &'a EnrichBlock,
    /// The key of the stage's total, as the Pipeline document holds it: [`stage_key`].
    pub key: String,
    pub stage_usage: Option<StageUsage>,
    pub global: Option<&'a GlobalConfig>,
    pub global_usage: Option<&'a Usage>,
}

fn thousands(number: u64) -> String {
    let digits = number.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index != 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn period_name(period: Option<Period>) -> &'static str {
    period.map_or("none", Period::name)
}

impl View<'_> {
    fn call(&self) -> Value {
        let budget = self.block.budget.as_ref();
        json!({
            "max_input_tokens_per_item": budget.and_then(|b| b.max_input_tokens_per_item),
            "max_output_tokens_per_item": budget
                .and_then(|b| b.max_output_tokens_per_item)
                .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS),
        })
    }

    fn pipeline(&self) -> Value {
        let budget = self.block.budget.as_ref();
        let limit = budget.and_then(|b| b.max_tokens);
        let used = self.stage_usage.map(|usage| usage.tokens);
        let mut value = json!({
            "key": self.key,
            "max_tokens": limit,
            "period": budget.and_then(|b| b.period).map(Period::name),
            "used": used,
            "remaining": limit.zip(used).map(|(limit, used)| limit.saturating_sub(used)),
        });
        if let Some(usage) = self.stage_usage.filter(|usage| usage.usd > 0.0) {
            value["used_usd"] = json!(usage.usd);
        }
        value
    }

    fn global_value(&self) -> Value {
        let Some(config) = self.global else {
            return Value::Null;
        };
        let used = self.global_usage.map(|usage| usage.used);
        json!({
            "key": crate::ledger::ENV_LIMIT,
            "limit": config.limit,
            "period": config.period.map(Period::name),
            "ledger": config.location.text(),
            "used": used,
            "remaining": used.map(|used| config.limit.saturating_sub(used)),
        })
    }

    /// The `limits` object: `{"call": {...}, "pipeline": {...}, "global": {...} or null}`.
    pub fn to_json(&self) -> Value {
        json!({
            "call": self.call(),
            "pipeline": self.pipeline(),
            "global": self.global_value(),
        })
    }

    /// The text, one line for each level.
    pub fn lines(&self) -> Vec<String> {
        let budget = self.block.budget.as_ref();
        let input = budget
            .and_then(|b| b.max_input_tokens_per_item)
            .map_or_else(
                || "not limited".to_owned(),
                |limit| format!("at most {} tokens an item", thousands(limit)),
            );
        let mut lines = vec![format!(
            "Per call: input {input}, output at most {} tokens a call.",
            thousands(
                budget
                    .and_then(|b| b.max_output_tokens_per_item)
                    .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS)
            ),
        )];
        let period = budget.and_then(|b| b.period);
        lines.push(match budget.and_then(|b| b.max_tokens) {
            None => format!("Stage: no total set; set {}.", self.key),
            Some(limit) => {
                let mut line = format!(
                    "Stage ({}): {} tokens, period {}",
                    self.key,
                    thousands(limit),
                    period_name(period)
                );
                if let Some(usage) = self.stage_usage {
                    line.push_str(&format!(
                        "; used {}, remaining {}",
                        thousands(usage.tokens),
                        thousands(limit.saturating_sub(usage.tokens))
                    ));
                    if usage.usd > 0.0 {
                        line.push_str(&format!(" (about USD {:.2} used)", usage.usd));
                    }
                }
                line.push('.');
                line
            }
        });
        lines.push(match self.global {
            None => format!(
                "Installation: no total set ({} is not set).",
                crate::ledger::ENV_LIMIT
            ),
            Some(config) => {
                let mut line = format!(
                    "Installation ({}): {} tokens, period {}, ledger {}",
                    crate::ledger::ENV_LIMIT,
                    thousands(config.limit),
                    period_name(config.period),
                    config.location.text()
                );
                if let Some(usage) = self.global_usage {
                    line.push_str(&format!(
                        "; used {}, remaining {}",
                        thousands(usage.used),
                        thousands(usage.remaining())
                    ));
                }
                line.push('.');
                line
            }
        });
        lines
    }
}

#[cfg(test)]
#[path = "../tests/unit/limits/tests.rs"]
mod tests;
