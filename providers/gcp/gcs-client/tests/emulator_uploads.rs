//! The upload methods the product uses, against the `floci-gcp` emulator: the buffered upload
//! that stages an object (a single multipart request below the SDK's resumable threshold of
//! 16 MiB, a resumable session above it) and the streamed resumable upload of raw files.
//!
//! What a pass shows: the emulator serves the requests the real client sends for each method, the
//! stored bytes are exactly the bytes sent, and the create-only and exact-generation preconditions
//! hold on the resumable path too. It says nothing about Google's service.
//!
//! Ignored by default, and each test returns early with a printed reason unless
//! `RUNNEL_TEST_FLOCI_GCP` is set and the emulator answers its health check. The large objects are
//! 16 MiB and 16 MiB plus one byte: against the emulator the SDK already starts a resumable
//! session at exactly 16 MiB (seen in the emulator's request log), so that is the smallest object
//! above the switch. The emulator holds objects in memory, so give it its default 768 MiB limit.
use runnel_gcs_client::{ObjectError, StorageClient, StreamingUpload};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, io::Cursor, time::Duration};
#[path = "support/emulator.rs"]
mod emulator;
use emulator::{Bucket, Emulator};

const TIMEOUT: Duration = Duration::from_secs(120);
const QUANTUM: usize = 256 * 1024;
/// `google-cloud-storage`'s `RESUMABLE_UPLOAD_THRESHOLD`: a buffered upload of this many bytes or
/// more starts a resumable session; a smaller one is a single multipart request.
const RESUMABLE_THRESHOLD: usize = 16 * 1024 * 1024;

/// Bytes that no two blocks share, so that a block lost, repeated or reordered changes the digest.
fn payload(length: usize) -> Vec<u8> {
    (0..length)
        .map(|index| {
            let block = (index / 4096) as u32;
            block.wrapping_mul(2_654_435_761).to_le_bytes()[index % 4] ^ (index as u8)
        })
        .collect()
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn buffered_uploads_arrive_intact_by_multipart_and_by_resumable_session() {
    let Some(emulator) = Emulator::locate("buffered_uploads") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "uploads");
    let mut client = emulator.client();
    for (name, length) in [
        ("staged/small", 1_024),
        ("staged/at-threshold", RESUMABLE_THRESHOLD),
        ("staged/above-threshold", RESUMABLE_THRESHOLD + 1),
    ] {
        let body = payload(length);
        let generation = client
            .put(&bucket.name, name, body.clone(), TIMEOUT)
            .unwrap_or_else(|error| panic!("{name}: the upload fails with {error:?}"));
        let (size, digest) = client
            .digest_object(&bucket.name, name, generation, u64::MAX, TIMEOUT)
            .unwrap_or_else(|error| panic!("{name}: the read-back fails with {error:?}"));
        assert_eq!(size, length as u64, "{name}: stored size");
        assert_eq!(digest, sha256(&body), "{name}: stored bytes");
        assert!(
            client
                .put(&bucket.name, name, b"again".to_vec(), TIMEOUT)
                .is_err(),
            "{name}: a second create-only upload must be refused"
        );
        let after = client
            .object_metadata(&bucket.name, name, TIMEOUT)
            .expect("metadata reads")
            .expect("the object exists");
        assert_eq!(
            (after.generation, after.bytes),
            (generation, length as u64),
            "{name}: the refused upload left the object as it was"
        );
    }
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn a_streamed_resumable_upload_keeps_metadata_and_its_create_only_and_replace_preconditions() {
    let Some(emulator) = Emulator::locate("streamed_uploads") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "stream");
    let mut client = emulator.client();
    let options = || StreamingUpload {
        chunk_bytes: QUANTUM,
        content_type: "audio/ogg".into(),
        metadata: HashMap::from([
            ("runnel-key".into(), "example-key".into()),
            ("runnel-run".into(), "example-run".into()),
        ]),
    };
    // Two full chunks and a short last one, so that the session needs a final, partial request.
    let body = payload(QUANTUM * 2 + 7);
    let stored = client
        .create_object_from_reader(
            &bucket.name,
            "files/a.opus",
            &mut Cursor::new(body.clone()),
            options(),
            TIMEOUT,
        )
        .expect("the resumable upload succeeds");
    assert_eq!(stored.bytes, body.len() as u64);
    assert_eq!(stored.content_type, "audio/ogg");
    assert_eq!(stored.metadata, options().metadata);
    assert_eq!(stored.metageneration, 1);
    assert_eq!(stored.crc32c, Some(crc32c::crc32c(&body)));
    let (size, digest) = client
        .digest_object(
            &bucket.name,
            "files/a.opus",
            stored.generation,
            u64::MAX,
            TIMEOUT,
        )
        .expect("the read-back succeeds");
    assert_eq!((size, digest), (body.len() as u64, sha256(&body)));

    assert_eq!(
        client
            .create_object_from_reader(
                &bucket.name,
                "files/a.opus",
                &mut Cursor::new(b"other".to_vec()),
                options(),
                TIMEOUT,
            )
            .err(),
        Some(ObjectError::Conflict),
        "a second create-only streamed upload must be refused"
    );
    assert_eq!(
        client
            .replace_object_from_reader(
                &bucket.name,
                "files/a.opus",
                stored.generation + 1,
                &mut Cursor::new(b"stale".to_vec()),
                options(),
                TIMEOUT,
            )
            .err(),
        Some(ObjectError::Conflict),
        "a replacement at a generation that is not the object must be refused"
    );
    let replacement = payload(QUANTUM + 3);
    let replaced = client
        .replace_object_from_reader(
            &bucket.name,
            "files/a.opus",
            stored.generation,
            &mut Cursor::new(replacement.clone()),
            options(),
            TIMEOUT,
        )
        .expect("a replacement at the current generation succeeds");
    assert_ne!(replaced.generation, stored.generation);
    let (size, digest) = client
        .digest_object(
            &bucket.name,
            "files/a.opus",
            replaced.generation,
            u64::MAX,
            TIMEOUT,
        )
        .expect("the read-back succeeds");
    assert_eq!(
        (size, digest),
        (replacement.len() as u64, sha256(&replacement))
    );
}
