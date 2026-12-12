//! From a gRPC status to the class the host acts on.
use runnel_core::execution::GrpcFailure;
use tonic::Code;

/// The class of a status the server ended a call with.
///
/// * Transient, so the committer reconnects from the committed position: unavailable, deadline
///   exceeded, aborted, resource exhausted, cancelled (a server that cancels the call is going away).
/// * Configuration, so a retry would fail the same way: unauthenticated, permission denied,
///   invalid argument, not found, failed precondition, already exists.
/// * Method unknown: unimplemented.
/// * Too large: out of range is what tonic answers for a message above the configured maximum.
/// * Everything else is refused.
fn classify(code: Code) -> GrpcFailure {
    match code {
        Code::Unavailable
        | Code::DeadlineExceeded
        | Code::Aborted
        | Code::ResourceExhausted
        | Code::Cancelled => GrpcFailure::Transient,
        Code::Unauthenticated
        | Code::PermissionDenied
        | Code::InvalidArgument
        | Code::NotFound
        | Code::FailedPrecondition
        | Code::AlreadyExists => GrpcFailure::Configuration,
        Code::Unimplemented => GrpcFailure::MethodUnknown,
        Code::OutOfRange => GrpcFailure::TooLarge,
        _ => GrpcFailure::Refused,
    }
}

/// The class of a status tonic returned. A status the server sent carries no source error; one
/// tonic made out of a lost connection, a reset or a protocol error does, and is a lost
/// connection whatever its code, so the host reconnects from the committed position.
pub(super) fn classify_status(status: &tonic::Status) -> GrpcFailure {
    match classify(status.code()) {
        GrpcFailure::Refused if std::error::Error::source(status).is_some() => {
            GrpcFailure::Transient
        }
        class => class,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_map_to_the_existing_classes() {
        assert_eq!(classify(Code::Unavailable), GrpcFailure::Transient);
        assert_eq!(classify(Code::DeadlineExceeded), GrpcFailure::Transient);
        assert_eq!(classify(Code::Unauthenticated), GrpcFailure::Configuration);
        assert_eq!(classify(Code::PermissionDenied), GrpcFailure::Configuration);
        assert_eq!(classify(Code::Unimplemented), GrpcFailure::MethodUnknown);
        assert_eq!(classify(Code::OutOfRange), GrpcFailure::TooLarge);
        assert_eq!(classify(Code::Internal), GrpcFailure::Refused);
    }
}
