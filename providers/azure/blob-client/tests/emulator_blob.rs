//! Conformance cases against a Blob service emulator (floci-az). Each case is `#[ignore]`d, so it
//! runs only with `--ignored`, and it returns early unless the environment names the emulator:
//!
//! - `RUNNEL_TEST_FLOCI_AZ`: the emulator's base URL, `http://host:port`. Plain HTTP is allowed for
//!   that one host and port.
//! - `RUNNEL_TEST_FLOCI_AZ_KEY`: the account key of `devacct`, in base64.
//! - `RUNNEL_TEST_FLOCI_AZ_CONTAINER`: an existing container; defaults to `runnel-conformance`.
//!
//! The account name is fixed to `devacct`. Nothing here has been run against Microsoft's service.
use runnel_azure_blob_client::{AzureBlobClient, BlobCredential, BlobEndpoint};
use runnel_core::InsecureHttpHosts;
use runnel_core::commit::CasResult;
use runnel_core::digest::sha256_hex;
use runnel_http::{ClientSettings, EgressPolicy};
use runnel_object_store::StorageClient;
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const ACCOUNT: &str = "devacct";
const WRITERS: usize = 16;
const REPETITIONS: usize = 50;
const TIMEOUT: Duration = Duration::from_secs(30);
/// One byte over the single-request limit, so that the write takes the block path.
const ABOVE_BLOCK_THRESHOLD: usize = 64 * 1024 * 1024 + 1;

static NEXT_NAME: AtomicU64 = AtomicU64::new(0);

struct Target {
    base: String,
    key: String,
    container: String,
}

fn target() -> Option<Target> {
    let base = std::env::var("RUNNEL_TEST_FLOCI_AZ").ok()?;
    let key = std::env::var("RUNNEL_TEST_FLOCI_AZ_KEY").ok()?;
    let container = std::env::var("RUNNEL_TEST_FLOCI_AZ_CONTAINER")
        .unwrap_or_else(|_| "runnel-conformance".to_owned());
    Some(Target {
        base,
        key,
        container,
    })
}

fn client(target: &Target) -> AzureBlobClient {
    let authority = target
        .base
        .strip_prefix("http://")
        .expect("RUNNEL_TEST_FLOCI_AZ must be an http:// URL");
    let host = authority.split(':').next().unwrap_or_default().to_owned();
    let settings = ClientSettings::new(EgressPolicy::strict([host]))
        .insecure_http_hosts(InsecureHttpHosts::parse([authority]).expect("insecure host"));
    let endpoint = BlobEndpoint::custom(&target.base, ACCOUNT, true).expect("endpoint");
    let credential = BlobCredential::shared_key(ACCOUNT, &target.key).expect("account key");
    AzureBlobClient::new(endpoint, credential, settings).expect("client")
}

/// A blob name no other case of this run uses.
fn object(label: &str) -> String {
    let number = NEXT_NAME.fetch_add(1, Ordering::Relaxed);
    format!("conformance/{label}-{}-{number}", std::process::id())
}

#[test]
#[ignore = "needs floci-az: set RUNNEL_TEST_FLOCI_AZ and RUNNEL_TEST_FLOCI_AZ_KEY"]
fn a_create_only_write_is_won_once() {
    let Some(target) = target() else {
        return;
    };
    let mut client = client(&target);
    let name = object("create");
    let first =
        client.compare_exchange_control(&target.container, &name, None, b"first".to_vec(), TIMEOUT);
    let second = client.compare_exchange_control(
        &target.container,
        &name,
        None,
        b"second".to_vec(),
        TIMEOUT,
    );
    assert!(matches!(first, Ok(CasResult::Written { .. })));
    assert!(matches!(second, Ok(CasResult::Conflict)));
}

#[test]
#[ignore = "needs floci-az: set RUNNEL_TEST_FLOCI_AZ and RUNNEL_TEST_FLOCI_AZ_KEY"]
fn a_compare_and_set_with_a_stale_generation_conflicts() {
    let Some(target) = target() else {
        return;
    };
    let mut client = client(&target);
    let name = object("swap");
    let Ok(CasResult::Written { generation }) =
        client.compare_exchange_control(&target.container, &name, None, b"one".to_vec(), TIMEOUT)
    else {
        panic!("the create must be written");
    };
    let Ok(CasResult::Written {
        generation: replaced,
    }) = client.compare_exchange_control(
        &target.container,
        &name,
        Some(generation),
        b"two".to_vec(),
        TIMEOUT,
    )
    else {
        panic!("the swap at the current generation must be written");
    };
    assert_ne!(replaced, generation);
    let stale = client.compare_exchange_control(
        &target.container,
        &name,
        Some(generation),
        b"three".to_vec(),
        TIMEOUT,
    );
    assert!(matches!(stale, Ok(CasResult::Conflict)));
}

#[test]
#[ignore = "needs floci-az: set RUNNEL_TEST_FLOCI_AZ and RUNNEL_TEST_FLOCI_AZ_KEY"]
fn racing_creates_have_exactly_one_winner() {
    let Some(target) = target() else {
        return;
    };
    for repetition in 0..REPETITIONS {
        let name = object(&format!("race-{repetition}"));
        let barrier = Barrier::new(WRITERS);
        let outcomes: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..WRITERS)
                .map(|writer| {
                    let (target, name, barrier) = (&target, &name, &barrier);
                    scope.spawn(move || {
                        let mut client = client(target);
                        barrier.wait();
                        client.compare_exchange_control(
                            &target.container,
                            name,
                            None,
                            format!("writer-{writer}").into_bytes(),
                            TIMEOUT,
                        )
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("writer thread"))
                .collect()
        });
        let winners = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Ok(CasResult::Written { .. })))
            .count();
        let conflicts = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Ok(CasResult::Conflict)))
            .count();
        assert_eq!(
            (winners, conflicts),
            (1, WRITERS - 1),
            "repetition {repetition}: every writer must answer, with one winner"
        );
    }
}

#[test]
#[ignore = "needs floci-az: set RUNNEL_TEST_FLOCI_AZ and RUNNEL_TEST_FLOCI_AZ_KEY"]
fn a_copy_creates_only_a_missing_destination_and_delete_removes_one_generation() {
    let Some(target) = target() else {
        return;
    };
    let mut client = client(&target);
    let source = object("copy-source");
    let destination = object("copy-destination");
    let Ok(CasResult::Written { generation }) = client.compare_exchange_control(
        &target.container,
        &source,
        None,
        b"copy me".to_vec(),
        TIMEOUT,
    ) else {
        panic!("the source must be written");
    };
    let copied = client.copy_object_create_only(
        &target.container,
        &source,
        generation,
        &destination,
        TIMEOUT,
    );
    let Ok(Some(copy_generation)) = copied else {
        panic!("the first copy must create the destination");
    };
    assert_eq!(
        client.copy_object_create_only(
            &target.container,
            &source,
            generation,
            &destination,
            TIMEOUT
        ),
        Ok(None)
    );
    assert_eq!(
        client.delete_generation(&target.container, &destination, copy_generation, TIMEOUT),
        Ok(true)
    );
    assert_eq!(
        client.delete_generation(&target.container, &destination, copy_generation, TIMEOUT),
        Ok(false)
    );
}

#[test]
#[ignore = "needs floci-az: set RUNNEL_TEST_FLOCI_AZ and RUNNEL_TEST_FLOCI_AZ_KEY"]
fn a_block_upload_above_the_threshold_reads_back_whole() {
    let Some(target) = target() else {
        return;
    };
    let mut client = client(&target);
    let name = object("blocks");
    let data: Vec<u8> = (0..ABOVE_BLOCK_THRESHOLD)
        .map(|i| (i % 251) as u8)
        .collect();
    let length = data.len() as u64;
    let digest = sha256_hex(&data);
    let generation = client
        .put(&target.container, &name, data, TIMEOUT)
        .expect("block upload");
    assert_eq!(
        client.existing_object(&target.container, &name, length, &digest, TIMEOUT),
        Ok(Some(generation))
    );
}

#[test]
#[ignore = "expected to fail on floci-az: it ignores If-None-Match on Put Block List, so a block upload over an existing blob succeeds"]
fn a_block_upload_refuses_to_replace_an_existing_blob() {
    let Some(target) = target() else {
        return;
    };
    let mut client = client(&target);
    let name = object("blocks-existing");
    client
        .put(&target.container, &name, b"small".to_vec(), TIMEOUT)
        .expect("the first write");
    let replacement = vec![0u8; ABOVE_BLOCK_THRESHOLD];
    assert!(
        client
            .put(&target.container, &name, replacement, TIMEOUT)
            .is_err()
    );
}

#[test]
#[ignore = "needs floci-az: set RUNNEL_TEST_FLOCI_AZ and RUNNEL_TEST_FLOCI_AZ_KEY"]
fn listing_and_write_access_check_work_against_emulator() {
    let Some(target) = target() else {
        return;
    };
    let mut client = client(&target);

    // Write-access check puts one uncommitted block and creates no committed blob.
    client
        .check_write_access(&target.container, TIMEOUT)
        .expect("check_write_access succeeds on floci-az");
    let probes = client
        .list_objects(&target.container, "runnel-write-probe", TIMEOUT)
        .expect("list probe prefix");
    assert!(
        probes.is_empty(),
        "check_write_access must create no committed blob: {probes:?}"
    );

    let prefix = format!("conformance/list-{}/", std::process::id());
    for i in 0..8 {
        let name = format!("{prefix}item-{i:04}.bin");
        client
            .put(
                &target.container,
                &name,
                format!("row-{i}").into_bytes(),
                TIMEOUT,
            )
            .expect("put listed blob");
    }
    let listed = client
        .list_objects(&target.container, &prefix, TIMEOUT)
        .expect("list blobs");
    assert_eq!(listed.len(), 8);
    assert!(listed.iter().all(|obj| obj.path.starts_with(&prefix)));

    let capped = client.list_objects_limited(&target.container, &prefix, 4, TIMEOUT);
    assert_eq!(
        capped,
        Err(runnel_core::commit::CommitError::StagingLimitExceeded)
    );
}
