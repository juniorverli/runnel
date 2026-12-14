//! The text an operation reads for an item, as far as the result cache knows it. `runnel-enrich taxonomy
//! propose` samples these texts: it pays for no call, so a text that is not cached is not there.
//! Each cache key is built exactly as a run builds it, from the same rendered prompt, so a text the
//! cache holds is the text a run used.

use super::*;

impl Executor {
    /// The text `operation` reads for `item`: the input column it names, or the result of the
    /// operation it reads when the cache holds one (the whole chain behind it is followed).
    /// `None` when `operation` is not an operation of the table, reads audio, or reads a result that
    /// is not cached. A failure of the cache is the error.
    pub fn cached_input_text(
        &self,
        item: &ExecItem,
        operation: &str,
        cache: &dyn ResultCache,
    ) -> Result<Option<String>, crate::cache::CacheError> {
        match self
            .plans
            .iter()
            .position(|p| p.operation.name == operation)
        {
            Some(index) => self.input_text(item, index, cache),
            None => Ok(None),
        }
    }

    fn input_text(
        &self,
        item: &ExecItem,
        index: usize,
        cache: &dyn ResultCache,
    ) -> Result<Option<String>, crate::cache::CacheError> {
        match (&self.plans[index].operation.from, self.source[index]) {
            (Source::Input(column), _) => Ok(item
                .columns
                .get(column)
                .and_then(Value::as_str)
                .map(str::to_owned)),
            (Source::Operation(_), Some(source)) => self.cached_result_text(item, source, cache),
            _ => Ok(None),
        }
    }

    /// The text operation `index` produced for `item`, from the cache.
    fn cached_result_text(
        &self,
        item: &ExecItem,
        index: usize,
        cache: &dyn ResultCache,
    ) -> Result<Option<String>, crate::cache::CacheError> {
        let plan = &self.plans[index];
        let text = match plan.operation.from {
            Source::Audio => None,
            _ => match self.input_text(item, index, cache)? {
                Some(text) => Some(text),
                None => return Ok(None),
            },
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
            return Ok(None);
        };
        let parts: Vec<&str> = rendered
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
                &json!([rendered.system_instruction, parts]),
            ),
        };
        Ok(cache
            .get(&key)?
            .filter(|hit| prompt::columns(plan, &hit.output).is_ok())
            .and_then(|hit| prompt::text_of(plan, &hit.output)))
    }
}

impl Executor {
    /// For each item, whether a run would ask a model for one of its analysis units: the items a
    /// backfill of the options' fields has to visit. An item whose analysis reads text that the cache
    /// does not hold has none to ask for yet.
    pub fn analysis_needs_call(
        &self,
        items: &[ExecItem],
        cache: &dyn ResultCache,
    ) -> Result<Vec<bool>, crate::cache::CacheError> {
        let mut needed = Vec::with_capacity(items.len());
        for item in items {
            let mut any = false;
            for (index, plan) in self.plans.iter().enumerate() {
                let Some(units) = self.units[index].as_deref() else {
                    continue;
                };
                let input = if matches!(plan.operation.from, Source::Audio) {
                    item.audio
                        .as_ref()
                        .and_then(|a| crate::analysis::input_key(Some(&a.sha256), None))
                } else {
                    let text = match &plan.operation.from {
                        Source::Input(column) => item
                            .columns
                            .get(column)
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned),
                        _ => self.cached_input_text(item, &plan.operation.name, cache)?,
                    };
                    text.and_then(|t| crate::analysis::input_key(None, Some(&t)))
                };
                let Some(input) = input else { continue };
                let mut missing = Vec::new();
                for (unit_index, unit) in units.iter().enumerate() {
                    let held = match cache.get(&crate::analysis::field_key(&unit.digest, &input))? {
                        Some(entry) => crate::analysis::values_of(unit, &entry).is_some(),
                        None => false,
                    };
                    if !held {
                        missing.push(unit_index);
                    }
                }
                let asked = crate::analysis::requested_units(
                    units,
                    &missing,
                    self.options.backfill.as_deref(),
                );
                any |= !asked.is_empty();
            }
            needed.push(any);
        }
        Ok(needed)
    }
}
