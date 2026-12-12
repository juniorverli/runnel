//! S3 provider conformance tests against a local Floci AWS emulator (`http://127.0.0.1:4566`).
//!
//! Run with:
//! `RUNNEL_TEST_FLOCI_AWS=1 rcargo test --locked --offline -p runnel-s3-client --test emulator_s3 -- --ignored`

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use runnel_core::commit::CasResult;
use runnel_core::digest::sha256_hex;
use runnel_object_store::StorageClient;
use runnel_s3_client::S3StorageClient;

/// One byte above the client's 8 MiB multipart threshold, so `put` takes the multipart upload path.
const ABOVE_MULTIPART_THRESHOLD: usize = 8 * 1024 * 1024 + 1;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A bucket of its own, made with one plain request: the emulator takes any caller.
fn create_bucket(endpoint: &str) -> String {
    let name = format!(
        "client-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = TcpStream::connect(authority).expect("the emulator accepts connections");
    write!(
        socket,
        "PUT /{name} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    name
}

fn emulator_client() -> Option<S3StorageClient> {
    if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        return None;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    Some(S3StorageClient::loopback(&endpoint).expect("loopback S3 client"))
}

#[test]
#[ignore = "needs floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_conditional_write_copy_delete_and_list_conformance() {
    let Some(mut client) = emulator_client() else {
        return;
    };
    let bucket = create_bucket(
        &std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned()),
    );
    let bucket = bucket.as_str();
    let timeout = Duration::from_secs(10);

    // 1. Create-only CAS: None -> Applied, second None -> Conflict.
    let key = "conformance/pointer.json";
    let first = client
        .compare_exchange_control(bucket, key, None, br#"{"gen":1}"#.to_vec(), timeout)
        .expect("initial create-only CAS");
    let CasResult::Written { generation: g1 } = first else {
        panic!("expected Written on fresh key, got {first:?}");
    };

    let dup = client
        .compare_exchange_control(bucket, key, None, br#"{"gen":2}"#.to_vec(), timeout)
        .expect("duplicate create-only CAS");
    assert_eq!(dup, CasResult::Conflict);

    // 2. CAS with current generation succeeds; stale generation conflicts.
    let second = client
        .compare_exchange_control(bucket, key, Some(g1), br#"{"gen":2}"#.to_vec(), timeout)
        .expect("CAS with current generation");
    let CasResult::Written { generation: g2 } = second else {
        panic!("expected Written on current generation");
    };
    let stale = client
        .compare_exchange_control(bucket, key, Some(g1), br#"{"gen":3}"#.to_vec(), timeout)
        .expect("stale CAS");
    assert_eq!(stale, CasResult::Conflict);

    // 3. Copy create-only twice: first succeeds, second returns None.
    let src = "conformance/src.bin";
    let dst = "conformance/dst.bin";
    let src_gen = client
        .put(bucket, src, b"payload".to_vec(), timeout)
        .expect("put src");
    assert!(
        client
            .copy_object_create_only(bucket, src, src_gen, dst, timeout)
            .expect("first copy")
            .is_some()
    );
    assert!(
        client
            .copy_object_create_only(bucket, src, src_gen, dst, timeout)
            .expect("second copy")
            .is_none()
    );

    // 4. Exact-generation delete.
    assert!(
        !client
            .delete_generation(bucket, key, g1, timeout)
            .expect("stale delete")
    );
    assert!(
        client
            .delete_generation(bucket, key, g2, timeout)
            .expect("current delete")
    );

    // 5. List objects.
    let listed = client
        .list_objects(bucket, "conformance/", timeout)
        .expect("list objects");
    assert!(listed.iter().any(|o| o.path == src));
}

#[test]
#[ignore = "needs floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_sixteen_conditional_writers_fifty_rounds_one_winner() {
    let Some(_) = emulator_client() else {
        return;
    };
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    let bucket: &'static str = Box::leak(create_bucket(&endpoint).into_boxed_str());
    let timeout = Duration::from_secs(10);

    for round in 0..50 {
        let key = format!("conformance/race-{round}.json");
        let barrier = Arc::new(Barrier::new(16));
        let mut handles = Vec::with_capacity(16);
        for writer in 0..16 {
            let ep = endpoint.clone();
            let k = key.clone();
            let b = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let mut c = S3StorageClient::loopback(&ep).expect("loopback");
                b.wait();
                let payload = format!(r#"{{"round":{round},"writer":{writer}}}"#).into_bytes();
                c.compare_exchange_control(bucket, &k, None, payload, timeout)
                    .expect("CAS")
            }));
        }
        let winners = handles
            .into_iter()
            .map(|h| h.join().expect("thread"))
            .filter(|r| matches!(r, CasResult::Written { .. }))
            .count();
        assert_eq!(winners, 1, "round {round} must have exactly one winner");
    }
}

#[test]
#[ignore = "needs floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_multipart_upload_and_write_access_check_conformance() {
    let Some(mut client) = emulator_client() else {
        return;
    };
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    let bucket = create_bucket(&endpoint);
    let timeout = Duration::from_secs(30);

    // Write-access check opens and aborts a multipart upload without creating an object.
    client
        .check_write_access(&bucket, timeout)
        .expect("check_write_access succeeds on floci");
    let before = client
        .list_objects(&bucket, "", timeout)
        .expect("list empty bucket after write check");
    assert!(
        before.is_empty(),
        "check_write_access must leave no object: {before:?}"
    );

    // Multipart upload above the 8 MiB threshold reads back intact with matching generation and digest.
    let key = "conformance/multipart.bin";
    let payload: Vec<u8> = (0..ABOVE_MULTIPART_THRESHOLD)
        .map(|i| (i % 251) as u8)
        .collect();
    let length = payload.len() as u64;
    let digest = sha256_hex(&payload);
    let generation = client
        .put(&bucket, key, payload, timeout)
        .expect("multipart put succeeds");
    assert_eq!(
        client.existing_object(&bucket, key, length, &digest, timeout),
        Ok(Some(generation))
    );

    // Create-only precondition on CompleteMultipartUpload refuses replacing an existing key.
    let replacement = vec![0x5a_u8; ABOVE_MULTIPART_THRESHOLD];
    let second = client.put(&bucket, key, replacement, timeout);
    assert!(
        second.is_err(),
        "multipart put must not replace an existing key, got {second:?}"
    );
    // Original object bytes remain intact.
    assert_eq!(
        client.existing_object(&bucket, key, length, &digest, timeout),
        Ok(Some(generation))
    );
}

#[test]
#[ignore = "needs floci AWS S3 emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_listing_respects_prefix_and_limit() {
    let Some(mut client) = emulator_client() else {
        return;
    };
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    let bucket = create_bucket(&endpoint);
    let timeout = Duration::from_secs(30);

    for i in 0..12 {
        let key = format!("list/item-{i:04}.bin");
        client
            .put(&bucket, &key, format!("row-{i}").into_bytes(), timeout)
            .expect("put listed item");
    }
    client
        .put(&bucket, "other/ignore.bin", b"other".to_vec(), timeout)
        .expect("put outside prefix");

    let listed = client
        .list_objects(&bucket, "list/", timeout)
        .expect("list prefix");
    assert_eq!(listed.len(), 12);
    assert!(listed.iter().all(|obj| obj.path.starts_with("list/")));

    let capped = client.list_objects_limited(&bucket, "list/", 5, timeout);
    assert_eq!(
        capped,
        Err(runnel_core::commit::CommitError::StagingLimitExceeded)
    );
}
