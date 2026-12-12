//! Domain events after a committed run: one event per row a run committed and the
//! destination's `events` block selects.
//!
//! This module is provider-neutral. It holds the block's validation, the row templates (the same
//! record grammar a record filter reads), the event identity and the publish port. The adapter for
//! a message service lives in its own crate, and the composition root wires
//! the two around the commit.
//!
//! Events are CloudEvents 1.0 in binary content mode and at-least-once: a repeat carries the same
//! `ce-source` and `ce-id`, so a consumer can ignore it.
//!
//! The module is split by concern, and every public item is re-exported here:
//!
//! - `spec`: the `events` block, its validation and its templates.
//! - `message`: a row's event (payload, attributes, ordering key) and the event identity, `ce-id`.
//! - `port`: the publish port and the typed errors.
//! - `publish`: the publication after a commit, and the cursor that records how far it reached.
mod message;
mod port;
mod publish;
mod spec;

#[cfg(test)]
#[path = "../tests/unit/events/publication_tests.rs"]
mod publication_tests;
#[cfg(test)]
#[path = "../tests/unit/events/tests.rs"]
mod tests;

pub use message::{
    EVENT_ID_ATTRIBUTE, EVENT_TYPE, EventMessage, MAX_ATTRIBUTE_VALUE_BYTES, MAX_KEY_BYTES,
    TRACEPARENT_ATTRIBUTE, TRACESTATE_ATTRIBUTE, event_id,
};
pub use port::{EventError, EventPublisher, PublishFailure, PublishLimits, ROW_SKIPPED_CODE};
pub use publish::{
    CURSOR_SCHEMA_VERSION, CURSOR_SCHEMA_VERSION_POSITION, CursorBefore, DEFAULT_MAX_EVENTS,
    DEFAULT_MAX_OBJECTS, EVENT_CURSOR_FILE, EventReport, PublicationBudget, ResumePosition,
    RowDecoder, event_cursor_path, prepare_run, publish_after_commit,
};
pub use spec::{EVENTS_FIELD, EventSpec};
