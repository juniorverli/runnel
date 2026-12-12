//! The Cloud Storage client and its conditional writes against the `floci-gcp` emulator.
//!
//! What a pass shows: Runnel sends the preconditions it should (`ifGenerationMatch`,
//! `ifMetagenerationMatch`) through the real SDK transports, and an implementation of the Cloud
//! Storage contract that Runnel did not write refuses the stale writers and lets exactly one racer
//! win. It says nothing about Google's service.
//!
//! Every test is ignored by default and also returns early, printing why, unless
//! `RUNNEL_TEST_FLOCI_GCP` is set and `GET /_floci/health` answers. Start the emulator
//! (`docker.io/floci/floci-gcp`, port 4588) and run:
//!
//! ```text
//! RUNNEL_TEST_FLOCI_GCP=1 cargo test -p runnel-gcs-client --test emulator_gcs -- --ignored
//! ```
//!
//! `RUNNEL_FLOCI_GCP_ENDPOINT` overrides `http://127.0.0.1:4588`; the value must pass
//! `runnel_gcp_auth::loopback_endpoint`, the same check the shipping composition applies. Each
//! test creates its own bucket and removes every object and the bucket afterwards. Payloads are
//! tiny because the emulator keeps objects in memory.
use runnel_core::commit::{CasResult, CommitError};
use runnel_gcs_client::{GoogleStorageClient, ObjectError, StorageClient};
use std::{
    collections::{BTreeSet, HashMap},
    sync::Barrier,
    time::Duration,
};
#[path = "support/emulator.rs"]
mod emulator;
use emulator::{Bucket, Emulator};

const TIMEOUT: Duration = Duration::from_secs(30);
const RACERS: usize = 16;
const ROUNDS: usize = 50;

fn custom(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

/// Settles whether the real gRPC `StorageControl` client works against the emulator: the create-only
/// copy is one `RewriteObject` call with `ifGenerationMatch=0`.
#[test]
#[ignore = "needs the floci-gcp emulator"]
fn copy_object_create_only_twice_refuses_the_second_copy() {
    let Some(emulator) = Emulator::locate("copy_object_create_only_twice") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "copy");
    let mut client = emulator.client();
    let source = client
        .put(&bucket.name, "source/a", b"payload-a".to_vec(), TIMEOUT)
        .expect("the source object is stored");

    let first = client
        .copy_object_create_only(&bucket.name, "source/a", source, "dest/a", TIMEOUT)
        .expect("the first copy is not an error");
    let copied = first.expect("the first copy creates the destination");
    assert_ne!(copied, 0);
    let stored = client
        .read_control(&bucket.name, "dest/a", TIMEOUT)
        .expect("the destination reads")
        .expect("the destination exists");
    assert_eq!(stored.bytes, b"payload-a");
    assert_eq!(stored.generation, copied);

    let second = client
        .copy_object_create_only(&bucket.name, "source/a", source, "dest/a", TIMEOUT)
        .expect("the second copy is not an error");
    assert_eq!(second, None, "the second copy must be refused");
    let after = client
        .read_control(&bucket.name, "dest/a", TIMEOUT)
        .expect("the destination reads")
        .expect("the destination still exists");
    assert_eq!(
        after, stored,
        "the refused copy must leave the destination as it was"
    );
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn copy_of_a_missing_source_generation_is_an_invalid_prepared_output() {
    let Some(emulator) = Emulator::locate("copy_of_a_missing_source_generation") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "copy-missing");
    let mut client = emulator.client();
    let source = client
        .put(&bucket.name, "source/a", b"payload-a".to_vec(), TIMEOUT)
        .expect("the source object is stored");
    let result =
        client.copy_object_create_only(&bucket.name, "source/a", source + 1_000, "dest/a", TIMEOUT);
    assert_eq!(result, Err(CommitError::InvalidPreparedOutput));
    assert_eq!(
        client
            .read_control(&bucket.name, "dest/a", TIMEOUT)
            .expect("the destination reads"),
        None,
        "no destination may appear"
    );
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn create_only_put_succeeds_once() {
    let Some(emulator) = Emulator::locate("create_only_put") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "put");
    let mut client = emulator.client();
    let generation = client
        .put(&bucket.name, "once/a", b"first".to_vec(), TIMEOUT)
        .expect("the first put creates the object");
    assert_ne!(generation, 0);

    // The port reports every refusal as the same sink error, so the proof that this one is the
    // precondition is that the stored object is untouched.
    assert!(
        client
            .put(&bucket.name, "once/a", b"second".to_vec(), TIMEOUT)
            .is_err(),
        "the second create-only put must be refused"
    );
    let stored = client
        .read_control(&bucket.name, "once/a", TIMEOUT)
        .expect("the object reads")
        .expect("the object exists");
    assert_eq!(stored.bytes, b"first");
    assert_eq!(stored.generation, generation);
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn compare_and_set_refuses_a_stale_generation() {
    let Some(emulator) = Emulator::locate("compare_and_set_stale") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "cas");
    let mut client = emulator.client();
    let cas = |client: &mut GoogleStorageClient, expected: Option<u64>, data: &[u8]| {
        client.compare_exchange_control(&bucket.name, "pointer", expected, data.to_vec(), TIMEOUT)
    };

    let CasResult::Written { generation: first } =
        cas(&mut client, None, b"v1").expect("create-only write")
    else {
        panic!("the first write must create the pointer");
    };
    assert_eq!(
        cas(&mut client, None, b"again").expect("second create-only write"),
        CasResult::Conflict,
        "a create-only write over an existing pointer must be refused"
    );
    let CasResult::Written { generation: second } =
        cas(&mut client, Some(first), b"v2").expect("write at the current generation")
    else {
        panic!("a write at the current generation must succeed");
    };
    assert_ne!(first, second);
    assert_eq!(
        cas(&mut client, Some(first), b"stale").expect("write at a stale generation"),
        CasResult::Conflict,
        "a write at a replaced generation must be refused"
    );
    let stored = client
        .read_control(&bucket.name, "pointer", TIMEOUT)
        .expect("the pointer reads")
        .expect("the pointer exists");
    assert_eq!(stored.bytes, b"v2");
    assert_eq!(stored.generation, second);
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn compare_and_set_on_an_absent_object_with_a_generation_is_a_conflict() {
    let Some(emulator) = Emulator::locate("compare_and_set_absent") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "cas-absent");
    let mut client = emulator.client();
    let result = client.compare_exchange_control(
        &bucket.name,
        "pointer",
        Some(7),
        b"never".to_vec(),
        TIMEOUT,
    );
    assert_eq!(result, Ok(CasResult::Conflict));
    assert_eq!(
        client
            .read_control(&bucket.name, "pointer", TIMEOUT)
            .expect("the pointer reads"),
        None
    );
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn delete_removes_exactly_the_named_generation() {
    let Some(emulator) = Emulator::locate("exact_generation_delete") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "delete");
    let mut client = emulator.client();
    let first = client
        .put(&bucket.name, "gc/a", b"one".to_vec(), TIMEOUT)
        .expect("the object is stored");

    assert_eq!(
        client.delete_generation(&bucket.name, "gc/a", first + 1, TIMEOUT),
        Ok(false),
        "a generation that is not the object is reported absent"
    );
    assert!(
        client
            .read_control(&bucket.name, "gc/a", TIMEOUT)
            .expect("the object reads")
            .is_some(),
        "the object must survive a delete of another generation"
    );
    assert_eq!(
        client.delete_generation(&bucket.name, "gc/a", first, TIMEOUT),
        Ok(true)
    );
    assert_eq!(
        client.delete_generation(&bucket.name, "gc/a", first, TIMEOUT),
        Ok(false),
        "a second delete of the same generation finds nothing"
    );

    // A newer incarnation under the same name must survive a delete of the old generation.
    let second = client
        .put(&bucket.name, "gc/a", b"two".to_vec(), TIMEOUT)
        .expect("the name is free again");
    assert_ne!(first, second, "a new incarnation gets a new generation");
    assert_eq!(
        client.delete_generation(&bucket.name, "gc/a", first, TIMEOUT),
        Ok(false)
    );
    let kept = client
        .read_control(&bucket.name, "gc/a", TIMEOUT)
        .expect("the object reads")
        .expect("the newer incarnation is kept");
    assert_eq!(
        (kept.bytes.as_slice(), kept.generation),
        (&b"two"[..], second)
    );
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn metadata_update_and_delete_refuse_a_stale_metageneration() {
    let Some(emulator) = Emulator::locate("stale_metageneration") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "meta");
    let mut client = emulator.client();
    let generation = client
        .put(&bucket.name, "meta/a", b"body".to_vec(), TIMEOUT)
        .expect("the object is stored");
    let initial = client
        .object_metadata(&bucket.name, "meta/a", TIMEOUT)
        .expect("metadata reads")
        .expect("the object exists");
    assert_eq!(initial.generation, generation);
    assert_eq!(initial.metageneration, 1);

    let patched = client
        .patch_metadata(
            &bucket.name,
            "meta/a",
            generation,
            1,
            custom(&[("k", "v1")]),
            TIMEOUT,
        )
        .expect("the update at the current metageneration succeeds");
    assert_eq!(patched.metageneration, 2);
    assert_eq!(patched.metadata.get("k").map(String::as_str), Some("v1"));

    assert_eq!(
        client.patch_metadata(
            &bucket.name,
            "meta/a",
            generation,
            1,
            custom(&[("k", "stale")]),
            TIMEOUT,
        ),
        Err(ObjectError::Conflict),
        "an update at a replaced metageneration must be refused"
    );
    let unchanged = client
        .object_metadata(&bucket.name, "meta/a", TIMEOUT)
        .expect("metadata reads")
        .expect("the object exists");
    assert_eq!(unchanged.metageneration, 2);
    assert_eq!(unchanged.metadata.get("k").map(String::as_str), Some("v1"));

    let merged = client
        .patch_metadata(
            &bucket.name,
            "meta/a",
            generation,
            2,
            custom(&[("j", "v2")]),
            TIMEOUT,
        )
        .expect("the next update succeeds");
    assert_eq!(merged.metageneration, 3);
    assert_eq!(merged.metadata.get("k").map(String::as_str), Some("v1"));
    assert_eq!(merged.metadata.get("j").map(String::as_str), Some("v2"));

    assert_eq!(
        client.delete_generation_with_metageneration(
            &bucket.name,
            "meta/a",
            generation,
            2,
            TIMEOUT
        ),
        Err(ObjectError::Conflict),
        "a delete at a replaced metageneration must be refused"
    );
    assert!(
        client
            .object_metadata(&bucket.name, "meta/a", TIMEOUT)
            .expect("metadata reads")
            .is_some(),
        "the refused delete must leave the object"
    );
    assert_eq!(
        client.delete_generation_with_metageneration(
            &bucket.name,
            "meta/a",
            generation,
            3,
            TIMEOUT
        ),
        Ok(true)
    );
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn listing_pages_across_1001_objects() {
    let Some(emulator) = Emulator::locate("listing_1001") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "list");
    let mut client = emulator.client();
    let expected: BTreeSet<String> = (0..=1_000).map(|n| format!("list/{n:04}")).collect();
    for name in &expected {
        client
            .put(&bucket.name, name, b"x".to_vec(), TIMEOUT)
            .expect("an object is stored");
    }
    client
        .put(&bucket.name, "other/outside", b"x".to_vec(), TIMEOUT)
        .expect("an object outside the prefix is stored");

    // What the emulator pages at, from the REST side. Real Cloud Storage pages at 1,000.
    let mut first_page = emulator.url(&["storage", "v1", "b", &bucket.name, "o"]);
    first_page
        .query_pairs_mut()
        .append_pair("prefix", "list/")
        .append_pair("maxResults", "1000");
    let page: serde_json::Value = emulator
        .http
        .get(first_page)
        .send()
        .and_then(reqwest::blocking::Response::json)
        .expect("a REST listing answers");
    assert_eq!(page["items"].as_array().map(Vec::len), Some(1_000));
    assert!(
        page["nextPageToken"].as_str().is_some(),
        "a page of 1,000 of 1,001 objects must carry a continuation token"
    );
    let mut default_page = emulator.url(&["storage", "v1", "b", &bucket.name, "o"]);
    default_page
        .query_pairs_mut()
        .append_pair("prefix", "list/");
    let page: serde_json::Value = emulator
        .http
        .get(default_page)
        .send()
        .and_then(reqwest::blocking::Response::json)
        .expect("a REST listing answers");
    eprintln!(
        "listing_1001: a REST listing without maxResults returned {} items, token present: {}",
        page["items"].as_array().map_or(0, Vec::len),
        page["nextPageToken"].is_string()
    );

    let listed = client
        .list_sized_objects(&bucket.name, "list/", usize::MAX, TIMEOUT)
        .expect("the listing succeeds");
    let names: Vec<&str> = listed.iter().map(|object| object.path.as_str()).collect();
    assert_eq!(names.len(), 1_001, "every object is listed once");
    assert_eq!(
        names.iter().copied().collect::<BTreeSet<_>>(),
        expected.iter().map(String::as_str).collect::<BTreeSet<_>>()
    );
    assert!(
        listed
            .iter()
            .all(|object| object.generation > 0 && object.bytes == 1),
        "every listing carries a generation and its size"
    );
    assert_eq!(
        client
            .list_objects_limited(&bucket.name, "list/", 1_000, TIMEOUT)
            .map(|listed| listed.len()),
        Err(CommitError::StagingLimitExceeded),
        "a limit of 1,000 must stop a listing of 1,001"
    );
    assert_eq!(
        client
            .list_objects(&bucket.name, "list/00", TIMEOUT)
            .map(|listed| listed.len()),
        Ok(100),
        "the prefix narrows the listing"
    );
}

/// `RACERS` clients, each on its own thread and runtime, send one write with the same expected
/// generation at the same moment. Exactly one may win, `ROUNDS` times over.
fn race(emulator: &Emulator, label: &str, seed: bool) {
    let bucket = Bucket::create(emulator, label);
    let mut coordinator = emulator.client();
    let mut racers: Vec<GoogleStorageClient> = (0..RACERS).map(|_| emulator.client()).collect();
    for round in 0..ROUNDS {
        let object = format!("race/{round:03}");
        let expected = seed.then(|| {
            coordinator
                .put(&bucket.name, &object, b"seed".to_vec(), TIMEOUT)
                .expect("the seed is stored")
        });
        let barrier = Barrier::new(RACERS);
        let outcomes: Vec<(usize, Result<CasResult, CommitError>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = racers
                .iter_mut()
                .enumerate()
                .map(|(index, client)| {
                    let (bucket, object, barrier) = (&bucket.name, &object, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        let outcome = client.compare_exchange_control(
                            bucket,
                            object,
                            expected,
                            format!("racer-{index}").into_bytes(),
                            TIMEOUT,
                        );
                        (index, outcome)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("a racer does not panic"))
                .collect()
        });
        let winners: Vec<(usize, u64)> = outcomes
            .iter()
            .filter_map(|(index, outcome)| match outcome {
                Ok(CasResult::Written { generation }) => Some((*index, *generation)),
                _ => None,
            })
            .collect();
        let conflicts = outcomes
            .iter()
            .filter(|(_, outcome)| *outcome == Ok(CasResult::Conflict))
            .count();
        assert_eq!(
            (winners.len(), conflicts),
            (1, RACERS - 1),
            "round {round}: exactly one winner and every other racer refused, got {outcomes:?}"
        );
        let (winner, generation) = winners[0];
        let stored = coordinator
            .read_control(&bucket.name, &object, TIMEOUT)
            .expect("the object reads")
            .expect("the object exists");
        assert_eq!(
            stored.bytes,
            format!("racer-{winner}").into_bytes(),
            "round {round}: the stored bytes are the winner's"
        );
        assert_eq!(stored.generation, generation, "round {round}");
    }
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn sixteen_racers_replacing_one_generation_have_one_winner_in_fifty_rounds() {
    let Some(emulator) = Emulator::locate("race_replace") else {
        return;
    };
    race(&emulator, "race-replace", true);
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn sixteen_racers_creating_one_object_have_one_winner_in_fifty_rounds() {
    let Some(emulator) = Emulator::locate("race_create") else {
        return;
    };
    race(&emulator, "race-create", false);
}
