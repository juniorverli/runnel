//! The fake GCS proven with the real `GoogleStorageClient`, offline.

use super::FakeGcs;
use runnel_core::commit::{CasResult, CommitError, ObjectRef};
use runnel_core::execution::ExecutionError;
use runnel_gcs_client::{GoogleStorageClient, StorageClient};
use sha2::{Digest, Sha256};
use std::time::Duration;

const BUCKET: &str = "fake-bucket";
const TIMEOUT: Duration = Duration::from_secs(120);

fn client(fake: &FakeGcs) -> GoogleStorageClient {
    GoogleStorageClient::loopback(&fake.endpoint()).expect("loopback client")
}

fn payload(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8)
        .collect()
}

fn object_ref(path: &str, generation: u64, bytes: &[u8]) -> ObjectRef {
    ObjectRef {
        path: path.into(),
        generation,
        sha256: hex::encode(Sha256::digest(bytes)),
        bytes: bytes.len() as u64,
        records: 1,
    }
}

#[test]
fn put_is_create_only() {
    let _serial = crate::serial();
    let fake = FakeGcs::start();
    let mut client = client(&fake);
    let first = client
        .put(BUCKET, "a/b.bin", b"one".to_vec(), TIMEOUT)
        .unwrap();
    assert!(first >= 1);
    let second = client.put(BUCKET, "a/b.bin", b"two".to_vec(), TIMEOUT);
    assert!(matches!(second, Err(ExecutionError::Sink)), "{second:?}");
    assert_eq!(fake.object_count(), 1);
    assert_eq!(fake.retained_bytes(), 3);
}

#[test]
fn control_object_reads_and_compare_exchanges() {
    let _serial = crate::serial();
    let fake = FakeGcs::start();
    let mut client = client(&fake);
    assert!(
        client
            .read_control(BUCKET, "ptr", TIMEOUT)
            .unwrap()
            .is_none()
    );
    let CasResult::Written { generation: first } = client
        .compare_exchange_control(BUCKET, "ptr", None, b"v1".to_vec(), TIMEOUT)
        .unwrap()
    else {
        panic!("create-only CAS must write");
    };
    let read = client
        .read_control(BUCKET, "ptr", TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(
        (read.bytes.as_slice(), read.generation),
        (&b"v1"[..], first)
    );
    let stale = client
        .compare_exchange_control(BUCKET, "ptr", Some(first + 100), b"x".to_vec(), TIMEOUT)
        .unwrap();
    assert!(matches!(stale, CasResult::Conflict));
    let absent_again = client
        .compare_exchange_control(BUCKET, "ptr", None, b"x".to_vec(), TIMEOUT)
        .unwrap();
    assert!(matches!(absent_again, CasResult::Conflict));
    let CasResult::Written { generation: second } = client
        .compare_exchange_control(BUCKET, "ptr", Some(first), b"v2".to_vec(), TIMEOUT)
        .unwrap()
    else {
        panic!("current-generation CAS must write");
    };
    assert!(second > first);
    let read = client
        .read_control(BUCKET, "ptr", TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(
        (read.bytes.as_slice(), read.generation),
        (&b"v2"[..], second)
    );
}

fn round_trip(len: usize, upload_type: &str, chunked: bool) {
    let fake = FakeGcs::start();
    let mut client = client(&fake);
    let bytes = payload(len);
    let path = "staging/conn/run/part-00000.avro";
    let generation = client.put(BUCKET, path, bytes.clone(), TIMEOUT).unwrap();
    let log = fake.requests();
    assert!(
        log.iter()
            .any(|r| r.contains(&format!("uploadType={upload_type}"))),
        "{upload_type} upload expected: {log:?}"
    );
    if chunked {
        assert!(
            log.iter()
                .filter(|r| r.starts_with("PUT /upload/resumable/"))
                .count()
                >= 3
        );
    }
    let reference = object_ref(path, generation, &bytes);
    let read = client
        .read_output_control(BUCKET, &reference, len, TIMEOUT)
        .unwrap();
    assert!(read == bytes, "{len} bytes must round-trip byte for byte");
    assert_eq!(fake.retained_bytes(), len as u64);
}

#[test]
fn one_kib_object_round_trips_by_multipart() {
    let _serial = crate::serial();
    round_trip(1024, "multipart", false);
}

#[test]
fn nine_mib_object_round_trips_by_multipart_below_the_sdk_resumable_threshold() {
    let _serial = crate::serial();
    round_trip(9 * 1024 * 1024, "multipart", false);
}

#[test]
fn seventeen_mib_object_round_trips_by_chunked_resumable_upload() {
    let _serial = crate::serial();
    round_trip(17 * 1024 * 1024, "resumable", true);
}

#[test]
fn verify_output_checks_digest_size_and_generation() {
    let _serial = crate::serial();
    let fake = FakeGcs::start();
    let mut client = client(&fake);
    let bytes = payload(4096);
    let generation = client
        .put(BUCKET, "out/part.bin", bytes.clone(), TIMEOUT)
        .unwrap();
    let good = object_ref("out/part.bin", generation, &bytes);
    client
        .verify_output_control(BUCKET, &good, TIMEOUT)
        .unwrap();
    let mut wrong = good.clone();
    wrong.sha256 = hex::encode(Sha256::digest(b"other"));
    assert_eq!(
        client.verify_output_control(BUCKET, &wrong, TIMEOUT),
        Err(CommitError::InvalidPreparedOutput)
    );
    let mut other_generation = good.clone();
    other_generation.generation = generation + 1;
    assert_eq!(
        client.verify_output_control(BUCKET, &other_generation, TIMEOUT),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn retained_bytes_count_latest_bodies_and_objects_not_generations() {
    let _serial = crate::serial();
    let fake = FakeGcs::start();
    let mut client = client(&fake);
    let mut generation = None;
    for body in ["aaaa", "bb", "cccccc"] {
        let result = client
            .compare_exchange_control(BUCKET, "ptr", generation, body.as_bytes().to_vec(), TIMEOUT)
            .unwrap();
        let CasResult::Written { generation: next } = result else {
            panic!("CAS must write");
        };
        generation = Some(next);
    }
    client
        .put(BUCKET, "other", b"zz".to_vec(), TIMEOUT)
        .unwrap();
    assert_eq!(fake.object_count(), 2);
    assert_eq!(fake.retained_bytes(), 6 + 2);
}

#[test]
fn listens_on_loopback_only_and_dropping_frees_the_port() {
    let _serial = crate::serial();
    let first = FakeGcs::start();
    let addr = first.addr;
    assert_eq!(addr.ip().to_string(), "127.0.0.1");
    assert!(first.endpoint().starts_with("http://127.0.0.1:"));
    assert!(std::net::TcpStream::connect(addr).is_ok());
    drop(first);
    let mut freed = false;
    for _ in 0..40 {
        if std::net::TcpListener::bind(addr).is_ok() {
            freed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(freed, "port {addr} must be free after drop");
    let second = FakeGcs::start();
    assert_eq!(second.addr.ip().to_string(), "127.0.0.1");
}
