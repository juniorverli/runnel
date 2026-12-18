//! The `transform` block of the Pipeline a companion reads.
//!
//! A Pipeline document holds a map of stages under `transform` (see [`stage`]); the block checked
//! here is the one stage's own block, which the stage is rebuilt into before it runs.
//!
//! The block names one SQL file per output table. Its inputs are the pipeline's streams, each read
//! as a named Arrow batch by the composition root. This module checks the block offline: it reads no
//! file and runs no query. The parser is always compiled, because both products read the block:
//! Runnel Transform applies it, and `runnel` refuses it. This module never decides whether a build runs the
//! block. That decision belongs to each binary (`runnel` refuses any block with
//! `RNL-TRANSFORM-NOT-IN-RUNNEL`), so a Cargo feature unified from another crate cannot change it.
//!
//! A binary that applies a valid block reads it with [`parse`] and runs each output through the
//! transform stage. The document holds stage maps only, and [`check_stages`] checks them; nothing
//! here checks a document's keys as one block.
//!
//! The `enrich` stages of Runnel Enrich are kept by the core as opaque values; `runnel-enrich-engine`
//! reads them. `runnel` and `runnel-transform` refuse them (`RNL-ENRICH-NOT-IN-RUNNEL`).

mod block;
mod stage;
/// The checked block, for the composition root's run path.
pub use block::{MAX_OUTPUTS, TransformBlock, TransformOutput, order_column_is_typed, parse};
/// Stages: the `runnel-transform` and `enrich` keys as maps from a stage id to a stage.
pub use stage::{
    Companion, Entry, Tool, check as check_stages, check_bundle, companion, in_place, note_stage,
    remap_all, retarget, select, shown_in, stages, strip_stages,
};

use serde_json::Value;

/// The Pipeline document of a loaded configuration, as a JSON value. A loaded configuration keeps
/// the bytes of its documents as they were written, so they may be YAML as well as JSON; this reads
/// either, as the loader does. `None` when the bytes are not a document.
#[must_use]
pub fn pipeline_document(bytes: &[u8]) -> Option<Value> {
    crate::document::parse_document(bytes, "pipeline", std::path::Path::new("pipeline")).ok()
}
