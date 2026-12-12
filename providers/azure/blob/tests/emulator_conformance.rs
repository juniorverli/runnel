//! The shared object publication contract through the shared object store and the real Blob client
//! against the `floci-az` emulator: the cases that the Cloud Storage adapter runs over its client
//! (`providers/gcp/gcs/tests/emulator_conformance.rs`), over `AzureBlobClient`.
//!
//! What a pass shows: the commit protocol (staged outputs, create-only records, the pointer's
//! compare-and-set, exact-generation reads and deletes) works over the Blob client against a server
//! Runnel did not write. It says nothing about Microsoft's service. It also does not prove that a
//! block upload refuses to replace an existing blob: the emulator ignores `If-None-Match` on Put
//! Block List (see `a_block_upload_refuses_to_replace_an_existing_blob` in the client's tests), and
//! the contract cases write blobs below the block threshold.
//!
//! Ignored by default, and each test returns early unless `RUNNEL_TEST_FLOCI_AZ` names the
//! emulator's base URL (`http://127.0.0.1:4577`). The emulator takes any account key, so the test
//! makes one up for the run. Run:
//!
//! ```text
//! RUNNEL_TEST_FLOCI_AZ=http://127.0.0.1:4577 rcargo test --locked --offline -p runnel-azure-blob --test emulator_conformance -- --ignored
//! ```
#[path = "../../../../common/formats/tests/support/object_publication.rs"]
mod contract;
#[path = "../../../aws/s3/tests/support/shared_store.rs"]
mod shared_store;

use runnel_azure_blob_client::{AzureBlobClient, BlobCredential, BlobEndpoint};
use runnel_core::InsecureHttpHosts;
use runnel_http::{ClientSettings, EgressPolicy};
use runnel_object_store::ObjectStore;
use shared_store::SharedStore;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};

const ACCOUNT: &str = "devacct";
/// Thirty-two bytes of base64, standing in for an account key the emulator never checks.
const KEY: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn base() -> Option<String> {
    std::env::var("RUNNEL_TEST_FLOCI_AZ").ok()
}

/// A container of its own, made with one plain request.
fn create_container(base: &str, label: &str) -> String {
    let name = format!(
        "conf-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let authority = base.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = TcpStream::connect(authority).expect("the emulator accepts connections");
    write!(
        socket,
        "PUT /{ACCOUNT}/{name}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 201"), "{answer}");
    name
}

/// A fresh handle on the blobs of `container`, each with its own client, as separate processes
/// would have.
fn store(base: &str, container: &str) -> SharedStore<AzureBlobClient> {
    let authority = base.strip_prefix("http://").expect("an http:// base URL");
    let host = authority.split(':').next().unwrap_or_default().to_owned();
    let settings = ClientSettings::new(EgressPolicy::strict([host]))
        .insecure_http_hosts(InsecureHttpHosts::parse([authority]).expect("an insecure host"));
    let endpoint = BlobEndpoint::custom(base, ACCOUNT, true).expect("an endpoint");
    let credential = BlobCredential::shared_key(ACCOUNT, KEY).expect("an account key");
    SharedStore::new(ObjectStore::new(
        container.to_owned(),
        AzureBlobClient::new(endpoint, credential, settings).expect("a Blob client"),
    ))
}

#[test]
#[ignore = "needs the floci-az emulator (RUNNEL_TEST_FLOCI_AZ)"]
fn azure_shared_format_and_two_commit_contract_over_the_client() {
    let Some(base) = base() else {
        return;
    };
    let container = create_container(&base, "pub");
    runnel_azure_blob::register_azure_blob().unwrap();
    contract::assert_publication_contract(|_| store(&base, &container), "azure_blob", &container);
}

#[test]
#[ignore = "needs the floci-az emulator (RUNNEL_TEST_FLOCI_AZ)"]
fn azure_shared_fault_and_precondition_contract_over_the_client() {
    let Some(base) = base() else {
        return;
    };
    let container = create_container(&base, "fail");
    runnel_azure_blob::register_azure_blob().unwrap();
    contract::assert_publication_failures(|_| store(&base, &container), "azure_blob", &container);
    contract::assert_control_preconditions(store(&base, &container));
}
