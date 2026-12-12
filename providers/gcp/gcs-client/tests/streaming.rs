use bytes::Bytes;
use runnel_gcs_client::{ObjectError, StreamingUpload};
use std::{collections::HashMap, time::Duration};
#[path = "support/fake_gcs.rs"]
mod fake_gcs;
use fake_gcs::FakeGcs;

const QUANTUM: usize = 256 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);
fn options(chunk_bytes: usize) -> StreamingUpload {
    StreamingUpload {
        chunk_bytes,
        content_type: "audio/ogg".into(),
        metadata: HashMap::from([
            ("runnel-key".into(), "example-key".into()),
            ("runnel-run".into(), "example-run".into()),
        ]),
    }
}
fn upload(fake: &FakeGcs, bytes: usize) -> Result<runnel_gcs_client::ObjectMetadata, ObjectError> {
    fake.client().create_object_streaming(
        "example-bucket",
        "files/example.opus",
        source(bytes, None),
        options(QUANTUM),
        TIMEOUT,
    )
}

#[test]
fn resumable_chunks_use_the_256_kib_quantum_and_preserve_metadata() {
    let fake = FakeGcs::start();
    let stored = upload(&fake, QUANTUM * 2 + 7).unwrap();
    assert_eq!(stored.generation, 42);
    assert_eq!(stored.metageneration, 1);
    assert_eq!(stored.bytes, (QUANTUM * 2 + 7) as u64);
    assert_eq!(stored.content_type, "audio/ogg");
    assert_eq!(stored.metadata, options(QUANTUM).metadata);
    let state = fake.state.lock().unwrap();
    assert_eq!(
        state.chunks,
        [(QUANTUM, false), (QUANTUM, false), (7, true)]
    );
}

#[test]
fn invalid_chunk_sizes_fail_before_any_request_or_source_read() {
    let fake = FakeGcs::start();
    for chunk in [0, 1, QUANTUM - 1, QUANTUM + 1] {
        assert_eq!(
            fake.client().create_object_streaming(
                "example-bucket",
                "files/example.opus",
                source(1, Some(0)),
                options(chunk),
                TIMEOUT,
            ),
            Err(ObjectError::InvalidInput)
        );
    }
    assert!(fake.state.lock().unwrap().requests.is_empty());
}

#[test]
fn create_only_reports_412_at_session_start_and_completion() {
    let fake = FakeGcs::start();
    upload(&fake, 7).unwrap();
    assert_eq!(upload(&fake, 7), Err(ObjectError::Conflict));
    let state = fake.state.lock().unwrap();
    assert_eq!(state.object.as_ref().unwrap()["generation"], "42");
    drop(state);
    let race = FakeGcs::start();
    race.state.lock().unwrap().complete_race = true;
    assert_eq!(upload(&race, 7), Err(ObjectError::Conflict));
}

#[test]
fn source_error_after_an_uploaded_chunk_leaves_no_visible_object() {
    let fake = FakeGcs::start();
    let result = fake.client().create_object_streaming(
        "example-bucket",
        "files/example.opus",
        source(QUANTUM * 3, Some(QUANTUM + 64 * 1024)),
        options(QUANTUM),
        TIMEOUT,
    );
    assert_eq!(result, Err(ObjectError::Source));
    assert_eq!(fake.state.lock().unwrap().chunks, [(QUANTUM, false)]);
    assert!(
        fake.client()
            .object_metadata("example-bucket", "files/example.opus", TIMEOUT)
            .unwrap()
            .is_none()
    );
}

/// A blocking reader of `left` bytes that fails once `fail_at` bytes were read.
struct Reader {
    left: usize,
    read: usize,
    fail_at: Option<usize>,
}
impl std::io::Read for Reader {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.fail_at.is_some_and(|at| self.read >= at) {
            return Err(std::io::Error::other("reader-url-canary token-canary"));
        }
        let n = buffer.len().min(self.left).min(64 * 1024);
        buffer[..n].fill(9);
        self.left -= n;
        self.read += n;
        Ok(n)
    }
}

#[test]
fn a_blocking_reader_uploads_through_the_pipe_in_quantum_chunks() {
    let fake = FakeGcs::start();
    let mut reader = Reader {
        left: QUANTUM * 2 + 7,
        read: 0,
        fail_at: None,
    };
    let stored = fake
        .client()
        .create_object_from_reader(
            "example-bucket",
            "files/example.opus",
            &mut reader,
            options(QUANTUM),
            TIMEOUT,
        )
        .unwrap();
    assert_eq!(stored.bytes, (QUANTUM * 2 + 7) as u64);
    assert_eq!(
        fake.state.lock().unwrap().chunks,
        [(QUANTUM, false), (QUANTUM, false), (7, true)]
    );
}

#[test]
fn a_blocking_reader_that_fails_leaves_no_object_and_leaks_no_reader_text() {
    let fake = FakeGcs::start();
    let mut reader = Reader {
        left: QUANTUM * 4,
        read: 0,
        fail_at: Some(QUANTUM + 1),
    };
    let result = fake.client().create_object_from_reader(
        "example-bucket",
        "files/example.opus",
        &mut reader,
        options(QUANTUM),
        TIMEOUT,
    );
    assert_eq!(result, Err(ObjectError::Source));
    assert!(fake.state.lock().unwrap().object.is_none());
    let text = format!("{:?}", result);
    assert!(!text.contains("canary"), "{text}");
}

#[test]
fn a_blocking_reader_meets_create_only_at_session_start() {
    let fake = FakeGcs::start();
    upload(&fake, 7).unwrap();
    let mut reader = Reader {
        left: QUANTUM * 8,
        read: 0,
        fail_at: None,
    };
    let result = fake.client().create_object_from_reader(
        "example-bucket",
        "files/example.opus",
        &mut reader,
        options(QUANTUM),
        TIMEOUT,
    );
    assert_eq!(result, Err(ObjectError::Conflict));
    assert!(
        reader.read < QUANTUM * 8,
        "the reader stops once the upload is refused"
    );
}

#[test]
fn crc32c_mismatch_is_rejected_and_the_written_generation_is_removed() {
    let fake = FakeGcs::start();
    fake.state.lock().unwrap().corrupt_crc = true;
    assert_eq!(upload(&fake, QUANTUM + 7), Err(ObjectError::Integrity));
    let state = fake.state.lock().unwrap();
    assert!(state.object.is_none());
    assert_eq!(state.requests.last().unwrap().0, "DELETE");
    assert_eq!(state.requests.last().unwrap().1["ifGenerationMatch"], "42");
}

#[test]
fn metadata_patch_and_delete_guard_against_reuse_and_replacement() {
    let fake = FakeGcs::start();
    let mut client = fake.client();
    assert_eq!(
        client.object_metadata("example-bucket", "files/example.opus", TIMEOUT),
        Ok(None)
    );
    let stored = upload(&fake, 7).unwrap();
    assert_eq!(
        client.object_metadata("example-bucket", "files/example.opus", TIMEOUT),
        Ok(Some(stored))
    );
    let sha = "a".repeat(64);
    let patch = HashMap::from([("runnel-sha256".into(), sha.clone())]);
    let updated = client
        .patch_metadata(
            "example-bucket",
            "files/example.opus",
            42,
            1,
            patch.clone(),
            TIMEOUT,
        )
        .unwrap();
    assert_eq!(updated.metageneration, 2);
    assert_eq!(updated.metadata["runnel-sha256"], sha);
    assert_eq!(updated.metadata["runnel-key"], "example-key");
    assert_eq!(
        client.patch_metadata(
            "example-bucket",
            "files/example.opus",
            42,
            1,
            patch.clone(),
            TIMEOUT
        ),
        Err(ObjectError::Conflict)
    );
    assert_eq!(
        client.patch_metadata(
            "example-bucket",
            "files/example.opus",
            43,
            2,
            patch,
            TIMEOUT
        ),
        Err(ObjectError::Conflict)
    );
    assert_eq!(
        client.delete_generation_with_metageneration(
            "example-bucket",
            "files/example.opus",
            42,
            1,
            TIMEOUT
        ),
        Err(ObjectError::Conflict)
    );
    assert!(
        client
            .delete_generation_with_metageneration(
                "example-bucket",
                "files/example.opus",
                42,
                2,
                TIMEOUT
            )
            .unwrap()
    );
    assert!(
        !client
            .delete_generation_with_metageneration(
                "example-bucket",
                "files/example.opus",
                42,
                2,
                TIMEOUT
            )
            .unwrap()
    );
}

#[derive(Default)]
struct Memory {
    live: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
}
struct OwnedBytes {
    data: Vec<u8>,
    memory: std::sync::Arc<Memory>,
}
impl AsRef<[u8]> for OwnedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}
impl Drop for OwnedBytes {
    fn drop(&mut self) {
        self.memory
            .live
            .fetch_sub(self.data.len(), std::sync::atomic::Ordering::SeqCst);
    }
}
struct Source {
    left: usize,
    read: usize,
    fail_at: Option<usize>,
    memory: std::sync::Arc<Memory>,
}
fn source(bytes: usize, fail_at: Option<usize>) -> Source {
    Source {
        left: bytes,
        read: 0,
        fail_at,
        memory: Default::default(),
    }
}
impl google_cloud_storage::streaming_source::StreamingSource for Source {
    type Error = std::io::Error;
    async fn size_hint(
        &self,
    ) -> Result<google_cloud_storage::streaming_source::SizeHint, Self::Error> {
        Ok(
            google_cloud_storage::streaming_source::SizeHint::with_exact(
                (self.left + self.read) as u64,
            ),
        )
    }
    async fn next(&mut self) -> Option<Result<Bytes, Self::Error>> {
        if self.fail_at.is_some_and(|at| self.read >= at) {
            return Some(Err(std::io::Error::other("source-url-canary token-canary")));
        }
        if self.left == 0 {
            return None;
        }
        let n = self.left.min(64 * 1024);
        self.left -= n;
        self.read += n;
        let live = self
            .memory
            .live
            .fetch_add(n, std::sync::atomic::Ordering::SeqCst)
            + n;
        self.memory
            .peak
            .fetch_max(live, std::sync::atomic::Ordering::SeqCst);
        Some(Ok(Bytes::from_owner(OwnedBytes {
            data: vec![23; n],
            memory: self.memory.clone(),
        })))
    }
}

#[test]
fn fifty_mib_stream_retains_at_most_one_upload_chunk() {
    let fake = FakeGcs::start();
    let source = source(50 * 1024 * 1024, None);
    let memory = source.memory.clone();
    let stored = fake
        .client()
        .create_object_streaming(
            "example-bucket",
            "files/example.opus",
            source,
            options(QUANTUM),
            TIMEOUT,
        )
        .unwrap();
    assert_eq!(stored.bytes, 50 * 1024 * 1024);
    assert_eq!(
        memory.peak.load(std::sync::atomic::Ordering::SeqCst),
        QUANTUM
    );
    assert_eq!(memory.live.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(fake.state.lock().unwrap().chunks.len(), 201);
}

#[test]
fn a_source_error_after_the_advertised_length_does_not_commit() {
    let fake = FakeGcs::start();
    assert_eq!(
        fake.client().create_object_streaming(
            "example-bucket",
            "files/example.opus",
            source(QUANTUM, Some(QUANTUM)),
            options(QUANTUM),
            TIMEOUT
        ),
        Err(ObjectError::Source)
    );
    assert!(fake.state.lock().unwrap().object.is_none());
}

#[test]
fn empty_and_exact_chunk_streams_only_finalize_after_eof() {
    for (bytes, expected) in [
        (0, vec![(0, true)]),
        (QUANTUM, vec![(QUANTUM, false), (0, true)]),
    ] {
        let fake = FakeGcs::start();
        assert_eq!(upload(&fake, bytes).unwrap().bytes, bytes as u64);
        assert_eq!(fake.state.lock().unwrap().chunks, expected);
    }
}

#[test]
fn larger_quantum_multiples_are_used_as_configured() {
    let fake = FakeGcs::start();
    fake.client()
        .create_object_streaming(
            "example-bucket",
            "files/example.opus",
            source(QUANTUM * 4 + 7, None),
            options(QUANTUM * 2),
            TIMEOUT,
        )
        .unwrap();
    assert_eq!(
        fake.state.lock().unwrap().chunks,
        [(QUANTUM * 2, false), (QUANTUM * 2, false), (7, true)]
    );
}

#[test]
fn preconditions_and_deadlines_are_validated_before_network_access() {
    let fake = FakeGcs::start();
    let mut client = fake.client();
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
    assert_eq!(
        client.object_metadata("example-bucket", "files/example.opus", Duration::ZERO),
        Err(ObjectError::Deadline)
    );
    assert_eq!(
        client.create_object_streaming(
            "example-bucket",
            "files/example.opus",
            source(1, None),
            options(QUANTUM),
            Duration::ZERO
        ),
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
    assert!(fake.state.lock().unwrap().requests.is_empty());
}

struct Oversized;
impl google_cloud_storage::streaming_source::StreamingSource for Oversized {
    type Error = std::io::Error;
    async fn next(&mut self) -> Option<Result<Bytes, Self::Error>> {
        Some(Ok(Bytes::from(vec![0; QUANTUM + 1])))
    }
}
#[test]
fn source_pieces_larger_than_the_upload_buffer_are_refused() {
    let fake = FakeGcs::start();
    assert_eq!(
        fake.client().create_object_streaming(
            "example-bucket",
            "files/example.opus",
            Oversized,
            options(QUANTUM),
            TIMEOUT
        ),
        Err(ObjectError::InvalidInput)
    );
    assert!(fake.state.lock().unwrap().chunks.is_empty());
    assert!(fake.state.lock().unwrap().object.is_none());
}
