use super::*;

#[test]
fn a_refused_async_request_returns_capacity_and_settles_its_reservation() {
    let usage = super::super::super::concurrency::RunUsage::default();
    let limits = Limits {
        requests: 1,
        total_bytes: 8,
        ..Limits::default()
    };
    usage.reserve_request(limits.requests).unwrap();
    let reservation =
        super::super::super::concurrency::wait_for_response_capacity(&usage, 8, 8, || Ok(()))
            .unwrap();
    assert_eq!(
        reserve_async_request(&usage, &limits, reservation).err(),
        Some(ExecutionError::Budget)
    );
    assert_eq!(usage.response_bytes(), 0);
    assert_eq!(usage.reserve_response_capacity_or_wait(8, 8), Ok(Some(8)));
    // The later answer consumes all capacity; the refused call must not leave a phantom peer.
    usage.settle_response_reservation();
    assert_eq!(
        usage.reserve_response_capacity_or_wait(8, 8),
        Err(ExecutionError::Budget)
    );
}
