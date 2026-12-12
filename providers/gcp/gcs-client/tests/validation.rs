//! These input checks run without creating clients or opening sockets.
use google_cloud_storage::streaming_source::StreamingSource;
use runnel_gcs_client::{GoogleStorageClient, ObjectError, StreamingUpload};
use std::{collections::HashMap, time::Duration};
const TIMEOUT: Duration = Duration::from_secs(1);
struct Unread;
impl StreamingSource for Unread {
    type Error = std::io::Error;
    async fn next(&mut self) -> Option<Result<bytes::Bytes, Self::Error>> {
        panic!("invalid input must not read the source")
    }
}
fn options(chunk_bytes: usize) -> StreamingUpload {
    StreamingUpload {
        chunk_bytes,
        content_type: "audio/ogg".into(),
        metadata: HashMap::new(),
    }
}
#[test]
fn rejects_non_quantum_chunks_before_constructing_the_client() {
    let mut client = GoogleStorageClient::default();
    for chunk in [0, 1, 256 * 1024 - 1, 256 * 1024 + 1] {
        assert_eq!(
            client.create_object_streaming(
                "example-bucket",
                "files/example.opus",
                Unread,
                options(chunk),
                TIMEOUT
            ),
            Err(ObjectError::InvalidInput)
        );
    }
}
#[test]
fn rejects_invalid_versions_before_constructing_the_client() {
    let mut client = GoogleStorageClient::default();
    for (generation, metageneration) in [(0, 1), (1, 0), (u64::MAX, 1), (1, u64::MAX)] {
        assert_eq!(
            client.patch_metadata(
                "example-bucket",
                "files/example.opus",
                generation,
                metageneration,
                HashMap::new(),
                TIMEOUT
            ),
            Err(ObjectError::InvalidInput)
        );
        assert_eq!(
            client.delete_generation_with_metageneration(
                "example-bucket",
                "files/example.opus",
                generation,
                metageneration,
                TIMEOUT
            ),
            Err(ObjectError::InvalidInput)
        );
    }
}
#[test]
fn zero_deadlines_fail_before_constructing_the_client() {
    let mut client = GoogleStorageClient::default();
    assert_eq!(
        client.create_object_streaming(
            "example-bucket",
            "files/example.opus",
            Unread,
            options(256 * 1024),
            Duration::ZERO
        ),
        Err(ObjectError::Deadline)
    );
    assert_eq!(
        client.object_metadata("example-bucket", "files/example.opus", Duration::ZERO),
        Err(ObjectError::Deadline)
    );
    assert_eq!(
        client.patch_metadata(
            "example-bucket",
            "files/example.opus",
            1,
            1,
            HashMap::new(),
            Duration::ZERO
        ),
        Err(ObjectError::Deadline)
    );
    assert_eq!(
        client.delete_generation_with_metageneration(
            "example-bucket",
            "files/example.opus",
            1,
            1,
            Duration::ZERO
        ),
        Err(ObjectError::Deadline)
    );
}
