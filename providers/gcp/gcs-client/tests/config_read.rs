//! Configuration reads use the real SDK against a loopback-only stand-in.
#[path = "support/fake_gcs.rs"]
mod fake_gcs;

use fake_gcs::FakeGcs;
use runnel_core::commit::CommitError;
use runnel_gcs_client::StorageClient;
use std::time::Duration;

#[test]
fn latest_read_returns_one_generation_and_enforces_the_stream_bound() {
    let fake = FakeGcs::start();
    let generation = fake
        .state
        .lock()
        .unwrap()
        .insert("_runnel/connection/example.yaml", b"example bytes");
    let mut client = fake.client();
    let object = client
        .read_latest_bounded(
            "example-bucket",
            "_runnel/connection/example.yaml",
            32,
            Duration::from_secs(10),
        )
        .unwrap()
        .unwrap();
    assert_eq!(object.generation, generation);
    assert_eq!(object.bytes, b"example bytes");
    assert_eq!(
        client.read_latest_bounded(
            "example-bucket",
            "_runnel/connection/example.yaml",
            3,
            Duration::from_secs(10)
        ),
        Err(CommitError::ViewMaterializationLimitExceeded)
    );
    assert_eq!(
        client.read_latest_bounded(
            "example-bucket",
            "_runnel/connection/absent.yaml",
            32,
            Duration::from_secs(10)
        ),
        Ok(None)
    );
}
