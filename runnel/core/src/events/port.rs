//! The publish port and the typed errors of a publication. Nothing here names a provider: an
//! adapter maps its own failures onto [`PublishFailure`] and measures its own encoding.
use super::message::EventMessage;

/// How much one `publish` call may carry. The orchestrator batches to these limits, so an adapter
/// never receives a request it must refuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishLimits {
    /// The most messages one call takes.
    pub max_messages: usize,
    /// The most request-body bytes one call takes, counted in the adapter's encoding.
    pub max_bytes: usize,
    /// The bytes of a request body that are not a message: its envelope. A request of messages
    /// `m1..mn` takes `request_overhead + sum(encoded_bytes(mi))` bytes, exactly.
    pub request_overhead: usize,
}

/// Why a publish call failed, without any provider detail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishFailure {
    /// The service stayed throttled or unavailable through the adapter's bounded retries.
    Unavailable,
    /// The service refused the request, and a retry would not change the answer.
    Rejected,
    /// No credential could be obtained for the request.
    Credentials,
    /// The request could not be sent or answered in time.
    Transport,
    /// The service answered, but not with the acknowledgement the request asked for.
    InvalidResponse,
}

/// Publishes events to a topic. Implemented by an adapter that talks to a message service.
pub trait EventPublisher {
    /// The most messages and request bytes one `publish` call may carry.
    fn limits(&self) -> PublishLimits;

    /// The bytes one message adds to a request body in the adapter's encoding, including the
    /// separator that follows it. The orchestrator sums these to stay within [`PublishLimits`].
    fn encoded_bytes(&self, message: &EventMessage) -> usize;

    /// Publish `messages` to `topic` as one request. A success means every message was accepted.
    /// A failure leaves the caller to treat the whole call as unpublished, so it is retried later.
    ///
    /// # Errors
    /// The [`PublishFailure`] that stopped the call.
    fn publish(&mut self, topic: &str, messages: &[EventMessage]) -> Result<(), PublishFailure>;

    /// Ask that no later call run past `deadline`, `None` lifting the bound. A call that has no
    /// time left fails with [`PublishFailure::Transport`]. The default bounds nothing, which suits
    /// an in-memory publisher; an adapter that retries or waits on a network must honor it.
    fn stop_by(&mut self, _deadline: Option<std::time::Instant>) {}
}

/// The code printed with the count of rows that a publication skipped.
pub const ROW_SKIPPED_CODE: &str = "RNL-EVENTS-ROW-SKIPPED";

/// Why a row, a read or the cursor stopped or skipped an event. Each has a registered code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventError {
    /// A template could not be read from a row, or the row has no version column.
    RowInvalid,
    /// The condition could not be evaluated on a row, such as an ordering comparison of a value that is
    /// neither a number nor text. The row has no event.
    ConditionInvalid,
    /// A row's key is missing, empty, too long or not a scalar.
    KeyInvalid,
    /// A row's attribute is not a scalar, or is too long.
    AttributeInvalid,
    /// A row's event is larger than one publish request can carry.
    MessageTooLarge,
    /// A committed object could not be decoded into rows.
    DecodeFailed,
    /// A committed object's columns do not match the stream's current schema, so its rows cannot be
    /// decoded. The publication stops at the run that committed it, and that run's events stay pending.
    SchemaMismatch,
    /// A pending run wrote a stream that the commit pointer no longer holds, so its events cannot be
    /// built. The publication stops at that run, and its events stay pending.
    StreamRemoved,
    /// A committed object is larger than the publication reads, or decodes to more memory, rows or bytes
    /// than its budget allows. The object's events stay pending, and the cursor does not move.
    ObjectTooLarge,
    /// A committed object or the commit history could not be read back.
    ReadFailed,
    /// The event cursor is absent when it is needed, unreadable in content, foreign, or names a run
    /// the commit history does not hold. An operator must repair it.
    CursorInvalid,
    /// The cursor's position names a run, object or row that the commit history no longer matches: the run
    /// is not the first pending one, or its object is gone, has another digest or record count, or is shorter
    /// than the offset. An operator must repair it.
    CursorPositionStale,
    /// The control store failed to read or write the event cursor. Retrying can succeed.
    CursorUnavailable,
    /// Another writer moved the event cursor during the publication.
    CursorConflict,
    /// A publish call failed.
    Publish(PublishFailure),
}

impl EventError {
    /// The registered diagnostic code of this error.
    pub fn code(self) -> &'static str {
        match self {
            Self::RowInvalid => "RNL-EVENTS-ROW-INVALID",
            Self::ConditionInvalid => "RNL-EVENTS-CONDITION-INVALID",
            Self::KeyInvalid => "RNL-EVENTS-KEY-INVALID",
            Self::AttributeInvalid => "RNL-EVENTS-ATTRIBUTE-INVALID",
            Self::MessageTooLarge => "RNL-EVENTS-MESSAGE-TOO-LARGE",
            Self::DecodeFailed => "RNL-EVENTS-DECODE-FAILED",
            Self::SchemaMismatch => "RNL-EVENTS-SCHEMA-MISMATCH",
            Self::StreamRemoved => "RNL-EVENTS-STREAM-REMOVED",
            Self::ObjectTooLarge => "RNL-EVENTS-OBJECT-TOO-LARGE",
            Self::ReadFailed => "RNL-EVENTS-READ-FAILED",
            Self::CursorInvalid => "RNL-EVENTS-CURSOR-INVALID",
            Self::CursorPositionStale => "RNL-EVENTS-CURSOR-POSITION-STALE",
            Self::CursorUnavailable => "RNL-EVENTS-CURSOR-UNAVAILABLE",
            Self::CursorConflict => "RNL-EVENTS-CURSOR-CONFLICT",
            Self::Publish(PublishFailure::Unavailable) => "RNL-EVENTS-PUBLISH-UNAVAILABLE",
            Self::Publish(PublishFailure::Rejected) => "RNL-EVENTS-PUBLISH-REJECTED",
            Self::Publish(PublishFailure::Credentials) => "RNL-EVENTS-PUBLISH-CREDENTIALS",
            Self::Publish(PublishFailure::Transport) => "RNL-EVENTS-PUBLISH-TRANSPORT",
            Self::Publish(PublishFailure::InvalidResponse) => "RNL-EVENTS-PUBLISH-RESPONSE-INVALID",
        }
    }
}
