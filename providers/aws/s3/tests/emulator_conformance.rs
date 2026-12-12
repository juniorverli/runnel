//! The shared object publication contract through the shared object store and the real S3 client
//! against the `floci` AWS emulator: the cases that the Cloud Storage adapter runs over its client
//! (`providers/gcp/gcs/tests/emulator_conformance.rs`), over `S3StorageClient::loopback`.
//!
//! What a pass shows: the commit protocol (staged outputs, create-only records, the pointer's
//! compare-and-set, exact-generation reads and deletes) works over the S3 client against a server
//! Runnel did not write. It says nothing about Amazon's service.
//!
//! Ignored by default, and each test returns early unless `RUNNEL_TEST_FLOCI_AWS=1` is set and the
//! emulator answers. Run:
//!
//! ```text
//! RUNNEL_TEST_FLOCI_AWS=1 rcargo test --locked --offline -p runnel-s3 --test emulator_conformance -- --ignored
//! ```
#[path = "../../../../common/formats/tests/support/object_publication.rs"]
mod contract;
#[path = "support/shared_store.rs"]
mod shared_store;

use runnel_object_store::ObjectStore;
use runnel_s3_client::S3StorageClient;
use shared_store::SharedStore;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn endpoint() -> Option<String> {
    (std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() == Some("1")).then(|| {
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned())
    })
}

/// A bucket of its own, made with one plain request: the emulator takes any caller.
fn create_bucket(endpoint: &str, label: &str) -> String {
    let name = format!(
        "conf-{label}-{}-{}",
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

/// A fresh handle on the objects of `bucket`, each with its own client (and so its own runtime and
/// connection), as separate processes would have.
fn store(endpoint: &str, bucket: &str) -> SharedStore<S3StorageClient> {
    SharedStore::new(ObjectStore::new(
        bucket.to_owned(),
        S3StorageClient::loopback(endpoint).expect("a loopback S3 client"),
    ))
}

#[test]
#[ignore = "needs the floci AWS emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_shared_format_and_two_commit_contract_over_the_client() {
    let Some(endpoint) = endpoint() else {
        return;
    };
    let bucket = create_bucket(&endpoint, "pub");
    runnel_s3::register_s3().unwrap();
    contract::assert_publication_contract(|_| store(&endpoint, &bucket), "s3", &bucket);
}

#[test]
#[ignore = "needs the floci AWS emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_shared_fault_and_precondition_contract_over_the_client() {
    let Some(endpoint) = endpoint() else {
        return;
    };
    let bucket = create_bucket(&endpoint, "fail");
    runnel_s3::register_s3().unwrap();
    contract::assert_publication_failures(|_| store(&endpoint, &bucket), "s3", &bucket);
    contract::assert_control_preconditions(store(&endpoint, &bucket));
}
