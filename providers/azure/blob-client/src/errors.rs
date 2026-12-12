//! What a Blob service answer means, from its status and its error code.
//!
//! The mapping follows the Cloud Storage client's: a failed precondition is a condition outcome,
//! a missing object is a missing outcome, and every other failure is a store failure. Throttling
//! and server errors are store failures too, as the Cloud Storage client reports them; this client
//! does not retry them itself.

/// The class of a service answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// `412 ConditionNotMet`, or `409 BlobAlreadyExists`: a precondition did not hold.
    Condition,
    /// `404`: the blob or the container is not there.
    Missing,
    /// `429`, or `503 ServerBusy`: the account is being throttled.
    Throttled,
    /// Any other `5xx`.
    Server,
    /// Any other status.
    Other,
}

/// The class of an answer with `status` and the error `code` of its body, when it has one.
pub(crate) fn kind(status: u16, code: Option<&str>) -> Kind {
    match status {
        412 => Kind::Condition,
        409 if code == Some("BlobAlreadyExists") => Kind::Condition,
        404 => Kind::Missing,
        429 => Kind::Throttled,
        503 if code == Some("ServerBusy") => Kind::Throttled,
        500..=599 => Kind::Server,
        _ => Kind::Other,
    }
}

#[cfg(test)]
#[path = "../tests/unit/errors.rs"]
mod tests;
