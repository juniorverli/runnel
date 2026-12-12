use super::*;

#[test]
fn failed_preconditions_are_conditions() {
    assert_eq!(kind(412, Some("ConditionNotMet")), Kind::Condition);
    assert_eq!(kind(409, Some("BlobAlreadyExists")), Kind::Condition);
    assert_eq!(kind(409, Some("LeaseIdMissing")), Kind::Other);
}

#[test]
fn missing_blobs_are_missing_and_throttling_is_apart_from_server_errors() {
    assert_eq!(kind(404, Some("BlobNotFound")), Kind::Missing);
    assert_eq!(kind(503, Some("ServerBusy")), Kind::Throttled);
    assert_eq!(kind(429, None), Kind::Throttled);
    assert_eq!(kind(503, Some("InternalError")), Kind::Server);
    assert_eq!(kind(500, None), Kind::Server);
    assert_eq!(kind(200, None), Kind::Other);
}
