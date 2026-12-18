//! The cost line of one operation: the model it will call and the prices that apply to it, with
//! the online and the batch rate kept apart.
//!
//! No price is stored here and none is invented. The only price data is the stage's `model.pricing`,
//! the stage's one price list (USD per million tokens), which the document says applies to every
//! model of the stage. The list belongs to the mode of the stage: an online stage's list is the
//! online rate, and a batch stage's list is the batch rate (see "Prices and caps" of
//! `docs/operations/enrich.md`). The rate of the other mode is therefore "no price declared". A
//! stage without a list has no price for its model: the line says `unknown`, and the USD figures of
//! reports stay zero, as `ENR-PRICING-MISSING` already warns.
//!
//! An operation that sets its own `model` calls that model, and the block's list is applied to it
//! as before; the line marks that fact, so a person sees which operations run on a price that was
//! written for another model.

use runnel_enrich::{EnrichBlock, Mode, Operation, Pricing};
use serde_json::{Value, json};

/// Where the prices of the stage `stage` come from, as the document spells it:
/// `enrich.<stage>.model.pricing`.
pub fn price_source(stage: &str) -> String {
    format!("enrich.{stage}.model.pricing")
}

/// What one operation costs per million tokens, and the model it is asked of.
#[derive(Clone, Debug, PartialEq)]
pub struct OperationCost {
    /// The model the operation sends its requests to.
    pub model: String,
    /// The operation names a model of its own, other than the block's.
    pub overridden: bool,
    pub mode: Mode,
    /// The block's price list, when it has one.
    pub pricing: Option<Pricing>,
    /// The id of the stage whose price list it is.
    pub stage: String,
}

fn rate(pricing: Pricing) -> Value {
    json!({
        "input_text_per_million": pricing.input_text,
        "input_audio_per_million": pricing.input_audio,
        "output_per_million": pricing.output,
    })
}

fn rate_text(pricing: Pricing) -> String {
    format!(
        "USD {} text in, {} audio in, {} out per million tokens",
        pricing.input_text, pricing.input_audio, pricing.output
    )
}

impl OperationCost {
    /// The cost line of `operation` in `block`, the block of the stage `stage`.
    pub fn of(block: &EnrichBlock, operation: &Operation, stage: &str) -> Self {
        let model = operation.model_name(&block.model);
        Self {
            model: model.to_owned(),
            overridden: model != block.model.name,
            mode: block.mode,
            pricing: block.model.pricing,
            stage: stage.to_owned(),
        }
    }

    /// The rate that applies in `mode`: the block's list in the block's own mode, nothing in the
    /// other.
    fn rate_in(&self, mode: Mode) -> Option<Pricing> {
        (mode == self.mode).then_some(self.pricing).flatten()
    }

    /// The JSON of the line: the model, whether the operation overrides the block's model, the mode
    /// the block runs in, and `online` and `batch`, each a rate or `null`. `null` in the block's own
    /// mode is an unknown price; `null` in the other mode is a price nobody declared.
    pub fn to_json(&self) -> Value {
        json!({
            "model": self.model,
            "model_overridden": self.overridden,
            "mode": self.mode.name(),
            "online": self.rate_in(Mode::Online).map(rate),
            "batch": self.rate_in(Mode::Batch).map(rate),
            "price_source": self.pricing.map(|_| price_source(&self.stage)),
        })
    }

    fn mode_text(&self, mode: Mode) -> String {
        if mode != self.mode {
            return format!("{} no price declared", mode.name());
        }
        match self.pricing {
            Some(pricing) => format!("{} {}", mode.name(), rate_text(pricing)),
            None => format!("{} price unknown", mode.name()),
        }
    }

    /// The line for a person: the model, then the rate of the block's mode first and the other mode
    /// after it. The two never share a figure.
    pub fn line(&self) -> String {
        let other = match self.mode {
            Mode::Online => Mode::Batch,
            Mode::Batch => Mode::Online,
        };
        let mut line = format!(
            "{}, {}; {}",
            self.model,
            self.mode_text(self.mode),
            self.mode_text(other)
        );
        if self.overridden {
            line.push_str("; the operation's own model, priced by the stage's list");
        }
        line
    }
}

#[cfg(test)]
#[path = "../tests/unit/cost/tests.rs"]
mod tests;
