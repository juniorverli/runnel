//! The Cloud Storage file sink against a fake JSON API: the commit semantics of the design's
//! section 3 (create-only upload, digest patched under the generation, reuse touches the object).
use runnel_core::execution::FileSinkProvider;
use runnel_core::file_download::{FileCreate, FileSinkError};
use runnel_gcs::GcsFileSinks;
use std::io::{Cursor, Read};
use std::sync::Arc;
use std::time::Duration;

#[path = "../../gcs-client/tests/support/fake_gcs.rs"]
mod fake_gcs;
use fake_gcs::FakeGcs;

const NAME: &str = "raw/example-pipeline/_files/memo_media/c1/r1.opus";
const OBJECT: &str = "memos/raw/example-pipeline/_files/memo_media/c1/r1.opus";
const QUANTUM: usize = 256 * 1024;

fn sinks(fake: &Arc<FakeGcs>, run: &str) -> GcsFileSinks {
    let fake = fake.clone();
    GcsFileSinks::new("example-bucket", "/memos/", run, move || Ok(fake.client()))
}

fn request(name: &str) -> FileCreate<'_> {
    FileCreate {
        name,
        content_type: "audio/ogg",
        expected_bytes: None,
        max_bytes: 1 << 30,
        timeout: Duration::from_secs(10),
    }
}

struct Pattern {
    left: usize,
    fail_after: Option<usize>,
    read: usize,
}

impl Read for Pattern {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.fail_after.is_some_and(|limit| self.read >= limit) {
            return Err(std::io::Error::other("source failed"));
        }
        let n = buffer.len().min(self.left).min(64 * 1024);
        buffer[..n].fill(7);
        self.left -= n;
        self.read += n;
        Ok(n)
    }
}

fn object(fake: &FakeGcs) -> Option<serde_json::Value> {
    fake.state.lock().unwrap().object.clone()
}

#[test]
fn an_upload_is_sealed_with_its_digest_and_found_again_as_existing() {
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    assert_eq!(sink.existing(NAME), Ok(None));
    let size = QUANTUM * 2 + 11;
    let created = sink
        .create(
            &request(NAME),
            &mut Pattern {
                left: size,
                fail_after: None,
                read: 0,
            },
        )
        .unwrap();
    assert_eq!(
        created.path,
        format!("gs://example-bucket/{OBJECT}"),
        "the sink adds the destination prefix"
    );
    assert_eq!(created.generation, Some(42));
    // Before the digest is patched the object carries the key and the run, and no digest.
    let stored = object(&fake).unwrap();
    assert_eq!(stored["name"], OBJECT);
    assert_eq!(stored["contentType"], "audio/ogg");
    assert_eq!(stored["metadata"]["runnel-key"], NAME);
    assert_eq!(stored["metadata"]["runnel-run"], "run-1");
    assert!(stored["metadata"]["runnel-sha256"].is_null());
    assert_eq!(
        sink.existing(NAME).unwrap().unwrap().sha256,
        None,
        "an unsealed object has no digest: the next run adopts it"
    );
    let digest = "d".repeat(64);
    let sealed = sink
        .seal(&created, &digest, size as u64, "audio/ogg")
        .unwrap();
    assert_eq!(sealed.bytes, size as u64);
    assert_eq!(sealed.generation, Some(42));
    let found = sink.existing(NAME).unwrap().unwrap();
    assert_eq!(found.sha256.as_deref(), Some(digest.as_str()));
    assert_eq!(found.generation, Some(42));
    assert_eq!(found.bytes, size as u64);
    assert_eq!(found.content_type.as_deref(), Some("audio/ogg"));
    assert_eq!(found.path, created.path);
    // The digest was patched under the generation and the metageneration the upload returned.
    let state = fake.state.lock().unwrap();
    let patch = state
        .requests
        .iter()
        .find(|(method, ..)| method == "PATCH")
        .unwrap();
    assert_eq!(patch.1["ifGenerationMatch"], "42");
    assert_eq!(patch.1["ifMetagenerationMatch"], "1");
}

#[test]
fn an_existing_name_is_never_overwritten() {
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    let first = Pattern {
        left: 100,
        fail_after: None,
        read: 0,
    };
    sink.create(&request(NAME), &mut { first }).unwrap();
    let second = sink.create(&request(NAME), &mut Cursor::new(vec![1_u8; 10]));
    assert_eq!(second, Err(FileSinkError::Exists));
    assert_eq!(object(&fake).unwrap()["size"], "100");
}

#[test]
fn a_source_error_leaves_no_object_and_is_reported_as_the_source() {
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    let result = sink.create(
        &request(NAME),
        &mut Pattern {
            left: QUANTUM * 3,
            fail_after: Some(QUANTUM + 64 * 1024),
            read: 0,
        },
    );
    assert_eq!(result, Err(FileSinkError::Source));
    assert!(object(&fake).is_none(), "the session never completed");
    assert_eq!(sink.existing(NAME), Ok(None));
}

#[test]
fn reuse_marks_the_object_young_under_the_metageneration() {
    let fake = Arc::new(FakeGcs::start());
    let mut first = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    let created = first
        .create(
            &request(NAME),
            &mut Pattern {
                left: 100,
                fail_after: None,
                read: 0,
            },
        )
        .unwrap();
    first
        .seal(&created, &"a".repeat(64), 100, "audio/ogg")
        .unwrap();
    // A later run finds the object and touches it.
    let mut later = sinks(&fake, "run-2").open(QUANTUM).unwrap();
    let existing = later.existing(NAME).unwrap().unwrap();
    later.touch(&existing).unwrap();
    let stored = object(&fake).unwrap();
    assert_eq!(stored["metadata"]["runnel-last-run"], "run-2");
    assert_eq!(
        stored["metadata"]["runnel-run"], "run-1",
        "the creator is kept"
    );
    assert_eq!(stored["metageneration"], "3");
    let state = fake.state.lock().unwrap();
    let last = state
        .requests
        .iter()
        .rev()
        .find(|(method, ..)| method == "PATCH")
        .unwrap();
    assert_eq!(last.1["ifMetagenerationMatch"], "2");
    assert_eq!(last.1["ifGenerationMatch"], "42");
}

#[test]
fn a_seal_that_disagrees_about_the_size_is_an_integrity_failure() {
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    let created = sink
        .create(
            &request(NAME),
            &mut Pattern {
                left: 100,
                fail_after: None,
                read: 0,
            },
        )
        .unwrap();
    assert_eq!(
        sink.seal(&created, &"a".repeat(64), 99, "audio/ogg"),
        Err(FileSinkError::Integrity)
    );
    assert!(object(&fake).unwrap()["metadata"]["runnel-sha256"].is_null());
}

#[test]
fn an_empty_object_is_replaced_only_under_its_generation() {
    let fake = Arc::new(FakeGcs::start());
    let generation = fake.state.lock().unwrap().insert(OBJECT, b"");
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    let existing = sink.existing(NAME).unwrap().unwrap();
    assert_eq!(existing.generation, Some(generation));
    assert_eq!(existing.bytes, 0);
    let created = sink
        .replace_empty(
            &request(NAME),
            &existing,
            &mut Cursor::new(b"audio".to_vec()),
        )
        .unwrap();
    assert_ne!(created.generation, Some(generation));
    let state = fake.state.lock().unwrap();
    assert_eq!(state.body(OBJECT).as_deref(), Some(&b"audio"[..]));
    let request = state
        .requests
        .iter()
        .find(|(method, query, _)| {
            method == "POST"
                && query
                    .get("uploadType")
                    .is_some_and(|kind| kind == "resumable")
        })
        .unwrap();
    assert_eq!(request.1["ifGenerationMatch"], generation.to_string());
}

#[test]
fn an_empty_object_replacement_cannot_overwrite_a_changed_generation() {
    let fake = Arc::new(FakeGcs::start());
    fake.state.lock().unwrap().insert(OBJECT, b"");
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    let stale = sink.existing(NAME).unwrap().unwrap();
    fake.state.lock().unwrap().insert(OBJECT, b"winner");
    assert_eq!(
        sink.replace_empty(&request(NAME), &stale, &mut Cursor::new(b"audio".to_vec())),
        Err(FileSinkError::Exists)
    );
    assert_eq!(
        fake.state.lock().unwrap().body(OBJECT).as_deref(),
        Some(&b"winner"[..])
    );
}

#[test]
fn replacement_refuses_a_nonempty_object_even_if_the_supplied_size_is_wrong() {
    let fake = Arc::new(FakeGcs::start());
    fake.state.lock().unwrap().insert(OBJECT, b"winner");
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    let mut existing = sink.existing(NAME).unwrap().unwrap();
    existing.bytes = 0;
    assert_eq!(
        sink.replace_empty(
            &request(NAME),
            &existing,
            &mut Cursor::new(b"audio".to_vec())
        ),
        Err(FileSinkError::Exists)
    );
    assert_eq!(
        fake.state.lock().unwrap().body(OBJECT).as_deref(),
        Some(&b"winner"[..])
    );
}

#[test]
fn transient_reads_and_fenced_patches_rebuild_the_client_and_land_the_file() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let fake = Arc::new(FakeGcs::start());
    let builds = Arc::new(AtomicUsize::new(0));
    let provider = GcsFileSinks::new(fake_gcs::BUCKET, "memos", "retry-run", {
        let fake = Arc::clone(&fake);
        let builds = Arc::clone(&builds);
        move || {
            builds.fetch_add(1, Ordering::Relaxed);
            Ok(fake.client())
        }
    });
    let mut sink = provider.open(QUANTUM).unwrap();
    {
        let mut state = fake.state.lock().unwrap();
        state.insert(OBJECT, b"");
        state.fail_metadata_reads = vec![503];
    }
    let existing = sink.existing(NAME).unwrap().unwrap();
    fake.state.lock().unwrap().fail_metadata_reads = vec![503];
    let created = sink
        .replace_empty(&request(NAME), &existing, &mut Cursor::new(b"audio"))
        .unwrap();

    // A lost response leaves the patch applied. The retry sees a gRPC precondition failure,
    // verifies the exact generation and metadata, and treats the original patch as successful.
    fake.state.lock().unwrap().lose_patch_response = true;
    let digest = "a".repeat(64);
    sink.seal(&created, &digest, 5, "audio/ogg").unwrap();
    assert_eq!(object(&fake).unwrap()["metageneration"], "2");

    let existing = sink.existing(NAME).unwrap().unwrap();
    {
        let mut state = fake.state.lock().unwrap();
        state.fail_metadata_reads = vec![503];
        state.fail_patches = vec![503];
    }
    sink.touch(&existing).unwrap();
    assert_eq!(
        object(&fake).unwrap()["metadata"]["runnel-last-run"],
        "retry-run"
    );
    assert_eq!(builds.load(Ordering::Relaxed), 6);

    // The observation cannot touch a replacement. A fresh observation can adopt it.
    fake.state.lock().unwrap().insert(OBJECT, b"audio");
    assert_eq!(sink.touch(&existing), Err(FileSinkError::Exists));
    let existing = sink.existing(NAME).unwrap().unwrap();
    {
        let mut state = fake.state.lock().unwrap();
        state.fail_media_reads = vec![500];
        state.fail_metadata_reads = vec![503];
        state.fail_patches = vec![503];
    }
    let adopted = sink.adopt(&existing, 10).unwrap();
    assert_eq!(adopted.generation, existing.generation);
    assert_eq!(adopted.bytes, 5);
    assert_eq!(
        object(&fake).unwrap()["metadata"]["runnel-sha256"],
        adopted.sha256
    );
    let state = fake.state.lock().unwrap();
    assert!(state.fail_media_reads.is_empty());
    assert!(state.fail_metadata_reads.is_empty());
    assert!(state.fail_patches.is_empty());
    assert!(builds.load(Ordering::Relaxed) >= 8);
}

#[test]
fn metadata_retries_are_bounded() {
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "retry-run").open(QUANTUM).unwrap();
    fake.state.lock().unwrap().fail_metadata_reads = vec![503; 5];
    assert_eq!(sink.existing(NAME), Err(FileSinkError::Storage));
    assert_eq!(fake.state.lock().unwrap().fail_metadata_reads, [503]);
}

/// The client factory of a sink whose first client opens it and whose every later client fails to
/// build. The counter says how many builds were asked for.
fn sinks_whose_rebuilds_fail(
    fake: &Arc<FakeGcs>,
    builds: &Arc<std::sync::atomic::AtomicUsize>,
) -> GcsFileSinks {
    use std::sync::atomic::Ordering;
    let fake = Arc::clone(fake);
    let builds = Arc::clone(builds);
    GcsFileSinks::new(fake_gcs::BUCKET, "memos", "retry-run", move || {
        if builds.fetch_add(1, Ordering::Relaxed) == 0 {
            Ok(fake.client())
        } else {
            Err("client_unavailable")
        }
    })
}

#[test]
fn a_client_that_cannot_be_rebuilt_still_repeats_the_call_with_the_client_it_holds() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let fake = Arc::new(FakeGcs::start());
    let builds = Arc::new(AtomicUsize::new(0));
    let mut sink = sinks_whose_rebuilds_fail(&fake, &builds)
        .open(QUANTUM)
        .unwrap();
    // Two failed reads: each repeat tries to rebuild the client, fails, and calls again anyway.
    fake.state.lock().unwrap().fail_metadata_reads = vec![503, 503];
    assert_eq!(sink.existing(NAME), Ok(None));
    assert!(fake.state.lock().unwrap().fail_metadata_reads.is_empty());
    assert_eq!(
        builds.load(Ordering::Relaxed),
        3,
        "one open and two rebuilds"
    );
}

#[test]
fn a_call_whose_client_cannot_be_rebuilt_is_repeated_three_times_and_reports_its_own_error() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let fake = Arc::new(FakeGcs::start());
    let builds = Arc::new(AtomicUsize::new(0));
    let mut sink = sinks_whose_rebuilds_fail(&fake, &builds)
        .open(QUANTUM)
        .unwrap();
    fake.state.lock().unwrap().fail_metadata_reads = vec![503; 5];
    // Four calls in all, as with a client that rebuilds; the error is the store's, not the client's.
    assert_eq!(sink.existing(NAME), Err(FileSinkError::Storage));
    assert_eq!(fake.state.lock().unwrap().fail_metadata_reads, [503]);
    assert_eq!(
        builds.load(Ordering::Relaxed),
        4,
        "one open and three rebuilds"
    );
}

#[test]
fn a_sink_whose_client_cannot_be_built_is_reported_as_a_client_failure() {
    let provider = GcsFileSinks::new(fake_gcs::BUCKET, "memos", "run", || {
        Err("client_unavailable")
    });
    assert_eq!(provider.open(QUANTUM).err(), Some(FileSinkError::Client));
}

#[test]
fn each_repeat_of_a_failed_read_is_said_with_its_stage_and_the_class_of_the_answer() {
    use runnel_core::file_download::{FileStage, SinkRetry, StorageClass};
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    fake.state.lock().unwrap().fail_metadata_reads = vec![429, 503];
    assert_eq!(sink.existing(NAME), Ok(None));
    let retry = |class, attempt| SinkRetry {
        stage: FileStage::Lookup,
        class,
        attempt,
        max_attempts: 4,
    };
    assert_eq!(
        sink.take_retries(),
        [
            retry(StorageClass::RateLimited, 1),
            retry(StorageClass::Server, 2)
        ]
    );
    // Said once, and a call that ended well has no class.
    assert!(sink.take_retries().is_empty());
    assert_eq!(sink.storage_class(), None);
}

#[test]
fn a_read_that_keeps_failing_ends_with_the_class_of_its_last_answer() {
    use runnel_core::file_download::{FileStage, StorageClass};
    for (status, class) in [
        (403, StorageClass::Forbidden),
        (429, StorageClass::RateLimited),
        (503, StorageClass::Server),
    ] {
        let fake = Arc::new(FakeGcs::start());
        let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
        fake.state.lock().unwrap().fail_metadata_reads = vec![status; 4];
        assert_eq!(sink.existing(NAME), Err(FileSinkError::Storage), "{status}");
        assert_eq!(sink.storage_class(), Some(class), "{status}");
        let retries = sink.take_retries();
        // Three repeats of four attempts, every one of them the lookup's.
        assert_eq!(retries.len(), 3, "{status}");
        assert!(
            retries
                .iter()
                .all(|retry| retry.stage == FileStage::Lookup && retry.class == class),
            "{status}: {retries:?}"
        );
        assert_eq!(
            retries
                .iter()
                .map(|retry| retry.attempt)
                .collect::<Vec<_>>(),
            [1, 2, 3]
        );
    }
}

#[test]
fn an_upload_the_store_refuses_is_one_attempt_with_its_class_and_no_retry() {
    use runnel_core::file_download::StorageClass;
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    fake.state.lock().unwrap().fail_uploads = vec![403];
    let outcome = sink.create(
        &request(NAME),
        &mut Pattern {
            left: 1000,
            fail_after: None,
            read: 0,
        },
    );
    assert_eq!(outcome.err(), Some(FileSinkError::Storage));
    assert_eq!(sink.storage_class(), Some(StorageClass::Forbidden));
    assert!(
        sink.take_retries().is_empty(),
        "the create is not repeated by the sink"
    );
    // The one refusal was the only request the store saw for the upload.
    assert!(fake.state.lock().unwrap().fail_uploads.is_empty());
}

#[test]
fn an_upload_the_store_answers_with_a_server_error_once_still_lands_whole() {
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    // The first request of the upload is refused with a 503. Either the SDK's own retry or the
    // sink's repeat passes it; the body must arrive whole and once, never partly or twice.
    fake.state.lock().unwrap().fail_uploads = vec![503];
    let size = QUANTUM + 123;
    let created = sink
        .create(
            &request(NAME),
            &mut Pattern {
                left: size,
                fail_after: None,
                read: 0,
            },
        )
        .unwrap();
    assert_eq!(created.generation, Some(42));
    let state = fake.state.lock().unwrap();
    assert!(state.fail_uploads.is_empty(), "the refusal was used");
    assert_eq!(state.body(OBJECT).unwrap(), vec![7_u8; size]);
    drop(state);
    // A repeat by the sink, if there was one, is the upload's and says its class.
    assert!(
        sink.take_retries().iter().all(|retry| {
            retry.stage == runnel_core::file_download::FileStage::Upload
                && retry.class == runnel_core::file_download::StorageClass::Server
        }),
        "only upload repeats of class server are possible here"
    );
}

#[test]
fn an_upload_refused_as_forbidden_is_not_repeated_whatever_its_size() {
    let fake = Arc::new(FakeGcs::start());
    let mut sink = sinks(&fake, "run-1").open(QUANTUM).unwrap();
    fake.state.lock().unwrap().fail_uploads = vec![403, 403, 403];
    let outcome = sink.create(
        &request(NAME),
        &mut Pattern {
            left: 500,
            fail_after: None,
            read: 0,
        },
    );
    assert_eq!(outcome.err(), Some(FileSinkError::Storage));
    assert_eq!(
        fake.state.lock().unwrap().fail_uploads.len(),
        2,
        "one request was made and the other two refusals were not used"
    );
    assert!(sink.take_retries().is_empty());
}
