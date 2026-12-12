//! The shared object publication contract through the real GCS adapter and the real SDK client
//! against the `floci-gcp` emulator: the cases of `provider_conformance.rs`, over
//! `GoogleStorageClient::loopback` instead of a host-only storage port.
//!
//! What a pass shows: the adapter's commit protocol (staged outputs, create-only records, the
//! pointer's compare-and-set, exact-generation reads) works over the real client against a
//! server Runnel did not write. It says nothing about Google's service.
//!
//! Ignored by default, and each test returns early with a printed reason unless
//! `RUNNEL_TEST_FLOCI_GCP` is set and the emulator answers its health check. Run:
//!
//! ```text
//! RUNNEL_TEST_FLOCI_GCP=1 cargo test -p runnel-gcs --test emulator_conformance -- --ignored
//! ```
#[path = "../../../../common/formats/tests/support/object_publication.rs"]
mod contract;
#[path = "../../gcs-client/tests/support/emulator.rs"]
mod emulator;
#[path = "support/shared_gcs.rs"]
mod shared_gcs;

use emulator::{Bucket, Emulator};
use runnel_gcs::GcsObjectStore;
use runnel_gcs_client::GoogleStorageClient;
use shared_gcs::SharedGcs;

/// A fresh handle on the objects of `bucket`, each with its own client (and so its own runtime
/// and connection), as separate processes would have.
fn store(emulator: &Emulator, bucket: &str) -> SharedGcs<GoogleStorageClient> {
    SharedGcs::new(GcsObjectStore::new(bucket.to_owned(), emulator.client()))
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn gcs_adapter_shared_format_and_two_commit_contract_over_the_sdk_client() {
    let Some(emulator) = Emulator::locate("conformance_publication") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "conf-pub");
    runnel_gcs::register_gcs().unwrap();
    contract::assert_publication_contract(|_| store(&emulator, &bucket.name), "gcs", &bucket.name);
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn gcs_adapter_shared_fault_and_precondition_contract_over_the_sdk_client() {
    let Some(emulator) = Emulator::locate("conformance_failures") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "conf-fail");
    runnel_gcs::register_gcs().unwrap();
    contract::assert_publication_failures(|_| store(&emulator, &bucket.name), "gcs", &bucket.name);
    contract::assert_control_preconditions(store(&emulator, &bucket.name));
}
