//! The plan's side of the quality checks (see [`crate::quality`]): reading each selected stream's
//! effective checks from its Pipeline entry and the defaults of its manifest stream, and keeping
//! what a run evaluated.
use super::ExecutionPlan;
use crate::diagnostics::{ValidationFailure, diagnostic};
use crate::quality::{QUALITY_FIELD, QualityConfig, QualityPlan, QualityRecord};
use crate::validation::stream_descriptor;
use serde_json::Value;

impl ExecutionPlan {
    /// The checks of this plan's selected streams.
    #[must_use]
    pub fn quality(&self) -> &QualityPlan {
        &self.quality
    }

    /// What the latest run of this plan validated of each selected stream, by source index.
    #[must_use]
    pub fn schema_validation(&self) -> &super::SchemaValidationSlot {
        &self.schema_validation
    }

    /// What the latest run validated of each selected stream, by stream key, with the keys the
    /// run's events and result name streams by. A stream the run validated nothing of is absent.
    #[must_use]
    pub fn schema_validations_by_stream(
        &self,
    ) -> std::collections::BTreeMap<String, super::SchemaValidation> {
        let validated = self.schema_validation.last();
        self.selected_stream_descriptors()
            .into_iter()
            .filter_map(|descriptor| {
                validated
                    .get(&descriptor.source_index)
                    .map(|validation| (descriptor.stream_key.clone(), validation.clone()))
            })
            .collect()
    }

    /// [`crate::sources::execute_selected`] for a committed extraction: under this plan's checks
    /// when it has any, and as it is otherwise.
    pub fn execute_selected_checked(
        &self,
        selected_id: &str,
        context: crate::sources::SourceRunContext<'_>,
    ) -> super::Result<super::ExecutionOutcome> {
        if self.quality.is_empty() {
            return crate::sources::execute_selected(self, selected_id, context);
        }
        super::quality_sink::execute_checked(&self.quality, context, |context| {
            crate::sources::execute_selected(self, selected_id, context)
        })
    }

    /// Install the checks of the selected streams: the manifest stream's `quality` block is the
    /// default, and a check the Pipeline entry declares replaces the default of the same name.
    /// The loader calls this after compilation.
    ///
    /// # Errors
    /// A block of the Pipeline or the manifest is malformed.
    pub(crate) fn attach_quality(
        &mut self,
        source: &Value,
        pipeline: &Value,
    ) -> std::result::Result<(), ValidationFailure> {
        let discovered = self.discover_streams_by_index();
        let descriptors = self.selected_stream_descriptors();
        let mut plan = QualityPlan::default();
        let selections = pipeline.get("streams").and_then(Value::as_array);
        for (position, selection) in selections.into_iter().flatten().enumerate() {
            let Some(wanted) = stream_descriptor(selection) else {
                continue;
            };
            let Some(index) = self.selected.iter().copied().find(|index| {
                discovered.get(index).is_some_and(|stream| {
                    stream.name == wanted.name && stream.namespace == wanted.namespace
                })
            }) else {
                continue;
            };
            let Some(key) = descriptors
                .iter()
                .find(|descriptor| descriptor.source_index == index)
                .map(|descriptor| descriptor.stream_key.clone())
            else {
                continue;
            };
            let default = match manifest_default(source, &wanted) {
                Some(block) => {
                    QualityConfig::parse(block, &format!("/streams/{key}/{QUALITY_FIELD}"))
                        .map_err(|errors| {
                            ValidationFailure(
                                errors
                                    .into_iter()
                                    .map(|mut found| {
                                        found.document = "source";
                                        found
                                    })
                                    .collect(),
                            )
                        })?
                }
                None => QualityConfig::default(),
            };
            let declared = match selection.get(QUALITY_FIELD) {
                Some(block) => {
                    QualityConfig::parse(block, &format!("/streams/{position}/{QUALITY_FIELD}"))
                        .map_err(ValidationFailure)?
                }
                None => QualityConfig::default(),
            };
            plan.insert(index, key, default.overridden_by(declared));
        }
        self.quality = plan;
        Ok(())
    }

    /// Keep what the latest run evaluated in the control store, beside the run's own record. The
    /// record is best effort: a store that cannot take it leaves the run as it is, and the results
    /// stay in the run's result.
    pub(super) fn record_quality(
        &self,
        store: &mut (impl crate::commit::CommitControlPort + ?Sized),
        (pipeline_id, run_id, attempt_id): (&str, &str, &str),
        outcome: &str,
        timeout: std::time::Duration,
    ) {
        if let Some(report) = self.quality.last_report() {
            let _ = QualityRecord::write(
                store,
                pipeline_id,
                run_id,
                attempt_id,
                outcome,
                &report,
                timeout,
            );
        }
    }
}

/// The diagnostics a run stopped by a failed check reports, one per failed code, so a person reads
/// which check stopped it without the stored record.
#[must_use]
pub fn quality_failure(plan: &ExecutionPlan) -> Option<ValidationFailure> {
    let report = plan.quality.last_report()?;
    let messages = report.failed_codes();
    (!messages.is_empty()).then(|| {
        ValidationFailure(
            messages
                .into_iter()
                .map(|code| {
                    diagnostic(
                        code,
                        "pipeline",
                        "/streams",
                        "A data-quality check of the run did not pass, so the run did not commit. The runnel_quality_checks event and runnel status list each check with what it observed.",
                    )
                })
                .collect(),
        )
    })
}

/// The `quality` block the source's manifest declares for the stream, if any.
fn manifest_default<'a>(
    source: &'a Value,
    wanted: &crate::document::StreamDescriptor,
) -> Option<&'a Value> {
    source
        .pointer(&format!("/metadata/{}", crate::quality::DEFAULTS_METADATA))?
        .as_array()?
        .iter()
        .find(|entry| {
            entry["name"].as_str() == Some(wanted.name.as_str())
                && entry["namespace"].as_str() == wanted.namespace.as_deref()
        })?
        .get(QUALITY_FIELD)
}
