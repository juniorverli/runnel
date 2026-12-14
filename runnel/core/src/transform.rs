//! The Pipeline document's `transform` block.
//!
//! The block names one SQL file per output table. Its inputs are the pipeline's streams, each read
//! as a named Arrow batch by the composition root. This module checks the block offline: it reads no
//! file and runs no query. The parser is always compiled, because both products read the block:
//! Runnel Transform applies it, and `runnel` refuses it. This module never decides whether a build runs the
//! block. That decision belongs to each binary (`runnel` refuses any block with
//! `RNL-TRANSFORM-NOT-IN-RUNNEL`), so a Cargo feature unified from another crate cannot change it.
//!
//! A binary that applies a valid block reads it with [`parse`] and runs each output through the
//! transform stage. The source gate stays here: only a `view` or `files` source may carry a block.
//!
//! The `enrich` block of Runnel Enrich is gated here too, and nothing more: the core keeps it as an
//! opaque value, applies the same source gate, and refuses a pipeline that holds both blocks. The
//! block itself is read by `runnel-enrich-engine`. `runnel` and `runnel-transform` refuse it (`RNL-ENRICH-NOT-IN-RUNNEL`).

mod block;
mod stage;
/// The checked block, for the composition root's run path.
pub use block::{MAX_OUTPUTS, TransformBlock, TransformOutput, order_column_is_typed, parse};
/// Stages: the `runnel-transform` and `enrich` keys as maps from a stage id to a stage.
pub use stage::{
    Companion, Entry, Form, Tool, check as check_stages, check_bundle, companion, in_place,
    note_stage, remap_all, retarget, select, stages, strip_mapped,
};

use crate::diagnostics::{Diagnostic, diagnostic};
use serde_json::Value;

/// The Pipeline document of a loaded configuration, as a JSON value. A loaded configuration keeps
/// the bytes of its documents as they were written, so they may be YAML as well as JSON; this reads
/// either, as the loader does. `None` when the bytes are not a document.
#[must_use]
pub fn pipeline_document(bytes: &[u8]) -> Option<Value> {
    crate::document::parse_document(bytes, "pipeline", std::path::Path::new("pipeline")).ok()
}

fn is_legacy(pipeline: &Value, tool: Tool) -> bool {
    stages(pipeline, tool)
        .first()
        .is_some_and(|entry| entry.form == Form::Legacy)
}

/// Source types whose records a transform block may read.
const TRANSFORM_SOURCE_TYPES: &[&str] = &["view", "files"];

/// Checks the Pipeline document's `transform` block when it holds one, against its Source document.
pub(crate) fn check_pipeline(source: &Value, pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    check_block(source.get("type").and_then(Value::as_str), pipeline, errors);
}

/// Checks the Pipeline document's `enrich` block when it holds one: it may not sit beside a
/// `transform` block, and its source must be one a transform block may read. The block's own shape
/// is `runnel-enrich-engine`'s to check.
fn check_enrich(adapter: Option<&str>, pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    // A map of stages reads its source by its own rules; only the old single block is gated.
    if pipeline.get("enrich").is_none() || !is_legacy(pipeline, Tool::Enrich) {
        return;
    }
    if pipeline.get("transform").is_some() {
        errors.push(diagnostic(
            "RNL-ENRICH-WITH-TRANSFORM",
            "pipeline",
            "/enrich",
            "A pipeline holds a transform block or an enrich block, not both.",
        ));
    }
    if !adapter.is_some_and(|adapter| TRANSFORM_SOURCE_TYPES.contains(&adapter)) {
        errors.push(diagnostic(
            "RNL-ENRICH-SOURCE-UNSUPPORTED",
            "source",
            "/type",
            "An enrich block reads a view or files source.",
        ));
    }
}

/// Checks the Pipeline document's `runnel-transform` and `enrich` blocks when it holds them, for a source
/// of adapter `adapter`. A registered source family's load calls this too: it reads no Airbyte
/// manifest, so it does not reach [`check_pipeline`].
pub(crate) fn check_block(adapter: Option<&str>, pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    check_enrich(adapter, pipeline, errors);
    let Some(block) = pipeline
        .get("transform")
        .filter(|_| is_legacy(pipeline, Tool::Transform))
    else {
        return;
    };
    match block::parse(block, pipeline) {
        Err(found) => errors.extend(found),
        Ok(_) if !adapter.is_some_and(|adapter| TRANSFORM_SOURCE_TYPES.contains(&adapter)) => {
            errors.push(diagnostic(
                "RNL-TRANSFORM-SOURCE-UNSUPPORTED",
                "source",
                "/type",
                "A transform block reads a view or files source.",
            ));
        }
        Ok(_) => {}
    }
}

#[cfg(test)]
#[path = "../tests/unit/transform/tests.rs"]
mod tests;
