//! The object run path with `layout: flat_parts` through the real GCS adapter and the real SDK
//! client against the `floci-gcp` emulator. `flat_parts_run.rs` runs the same path over an
//! in-memory bucket; here the commit pointer, the staged parts, the checkpoint publication
//! (a create-only copy through the gRPC `RewriteObject`) and the final publication all go to a
//! server Runnel did not write.
//!
//! What a pass shows: a complete run commits, its parts read back as the source served them, a
//! repeated run changes nothing, a second run that starts while the first holds the connection is
//! refused, and of two runs that claim the same pointer generation exactly one commits. It says
//! nothing about Google's service.
//!
//! This test lives in `runnel-runtime` because that crate is where the run path
//! (`run_staging_parts_prepared_with_checkpoint_publication`) and the publication step
//! (`flat_parts::publish_after_run_with`) are, and with the `gcs` feature it can build
//! `GcsObjectStore<GoogleStorageClient>`.
//!
//! Ignored by default, and each test returns early with a printed reason unless
//! `RUNNEL_TEST_FLOCI_GCP` is set and the emulator answers its health check. Run:
//!
//! ```text
//! RUNNEL_TEST_FLOCI_GCP=1 cargo test -p runnel-runtime --features gcs --test emulator_flat_parts_run -- --ignored
//! ```
#[path = "../../../providers/gcp/gcs-client/tests/support/emulator.rs"]
mod emulator;
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;
#[path = "../../../providers/gcp/gcs/tests/support/shared_gcs.rs"]
mod shared_gcs;

use emulator::{Bucket, Emulator};
use runnel_core::commit::{
    self, CommitControlPort, LeasePolicy, RunFailure, RunManifest, TerminalStatus,
};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled, SecretPort,
    SecretValue,
};
use runnel_gcs::{GcsObjectStore, flat_parts::PublishedObjectPort};
use runnel_gcs_client::GoogleStorageClient;
use serde_json::{Value, json};
use shared_gcs::SharedGcs;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

type Store = SharedGcs<GoogleStorageClient>;
type RunResult = Result<(RunManifest, bool), RunFailure>;

const TIMEOUT: Duration = Duration::from_secs(30);
const PREFIX: &str = "base";
const RACES: usize = 30;

fn store(emulator: &Emulator, bucket: &str) -> Store {
    SharedGcs::new(GcsObjectStore::new(bucket.to_owned(), emulator.client()).in_prefix(PREFIX))
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

struct At(chrono::DateTime<chrono::Utc>);
impl Clock for At {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

fn instant(text: &str) -> chrono::DateTime<chrono::Utc> {
    text.parse().unwrap()
}

/// A source that serves a fixed set of records, each with an `updated_at`, and answers every
/// window request (`from` and `to` query parameters) with the records inside it. The first request
/// can be held back, so that a run stays active while a competing run starts.
struct Records {
    rows: Vec<(i64, &'static str)>,
    first_delay: Option<Duration>,
    requests: usize,
}

impl Records {
    fn new(rows: &[(i64, &'static str)]) -> Self {
        Self {
            rows: rows.to_vec(),
            first_delay: None,
            requests: 0,
        }
    }
}

impl HttpPort for Records {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests += 1;
        if let Some(delay) = self.first_delay.take() {
            std::thread::sleep(delay);
        }
        let url = url::Url::parse(&request.url).unwrap();
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        let (from, to) = (&query["from"], &query["to"]);
        let items: Vec<Value> = self
            .rows
            .iter()
            .filter(|(_, at)| *at >= from.as_str() && *at <= to.as_str())
            .map(|(id, at)| json!({"id": id, "updated_at": at}))
            .collect();
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items": items})).unwrap(),
        })
    }
}

static LOADS: AtomicUsize = AtomicUsize::new(0);

/// The connection `connection`: incremental windows of an hour over `updated_at`, one checkpoint
/// per window, Parquet parts published under `base/raw/<connection>/published-items/`, into
/// `bucket`.
fn loaded(bucket: &str, connection: &str) -> runnel_core::ValidatedConfiguration {
    runnel_gcs::register_gcs().unwrap();
    let schema = json!({
        "type": "object", "required": ["id"],
        "properties": {"id": {"type": "integer"}, "updated_at": {"type": "string"}}
    });
    let source = json!({
        "type": "DeclarativeSource", "version": "7.32.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream", "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url_base": "https://api.example.com/", "path": "items"},
                "record_selector": {"type": "RecordSelector", "extractor": {"type": "DpathExtractor", "field_path": ["items"]}}
            },
            "schema_loader": {"type": "InlineSchemaLoader", "schema": schema},
            "incremental_sync": {
                "type": "DatetimeBasedCursor",
                "cursor_field": "updated_at",
                "datetime_format": "%Y-%m-%dT%H:%M:%SZ",
                "start_datetime": {
                    "type": "MinMaxDatetime",
                    "datetime": "2026-11-20T07:00:00Z",
                    "datetime_format": "%Y-%m-%dT%H:%M:%SZ"
                },
                "start_time_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "from"},
                "end_time_option": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "to"},
                "step": "PT1H",
                "cursor_granularity": "PT1S"
            }
        }]
    });
    let connection_document = json!({
        "id": connection,
        "commit_granularity": "window",
        "streams": [{"name": "items", "sync_mode": "incremental", "raw_name": "published-items"}]
    });
    let destination = json!({
        "type": "gcs", "bucket": bucket, "prefix": PREFIX, "format": "parquet",
        "write_mode": "append", "schema": schema,
        "layout": "flat_parts",
        "date_partitioning": {"source_path": ["updated_at"], "source_type": "date-time"}
    });
    let dir = std::env::temp_dir().join(format!(
        "runnel-emulator-flat-parts-{}-{}",
        std::process::id(),
        LOADS.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, value) in [
        ("source.json", source),
        ("connection.json", connection_document),
        ("destination.json", destination),
    ] {
        std::fs::write(dir.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let loaded = fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.json"),
        &dir.join("destination.json"),
    )
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    loaded
}

/// One run of `loaded` against the emulator through the production run path, with checkpoint
/// publication. Every call has its own client, as a separate process would.
fn run(
    emulator: &Emulator,
    bucket: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    now: &str,
    http: &mut impl HttpPort,
    policy: LeasePolicy,
) -> RunResult {
    run_publishing(emulator, bucket, loaded, run_id, now, http, policy, true)
}

/// [`run`], optionally without the checkpoint publication: the run commits and publishes nothing,
/// as one whose process died after its commit.
#[allow(clippy::too_many_arguments)]
fn run_publishing(
    emulator: &Emulator,
    bucket: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    now: &str,
    http: &mut impl HttpPort,
    policy: LeasePolicy,
    checkpoint_publication: bool,
) -> RunResult {
    let objects = store(emulator, bucket);
    let data = objects.clone();
    let publisher = if checkpoint_publication {
        runnel_runtime::flat_parts::checkpoint_publication(loaded, run_id, move || Ok(data.clone()))
    } else {
        None
    };
    runnel_runtime::object::run_staging_parts_prepared_with_checkpoint_publication(
        loaded,
        run_id,
        &format!("{run_id}-attempt"),
        "worker",
        &Limits::default(),
        runnel_formats::BatchLimits::run_default(),
        objects.clone(),
        &mut objects.clone(),
        http,
        &mut NoSecrets,
        &mut At(instant(now)),
        &NeverCancelled,
        policy,
        &[],
        None,
        publisher,
    )
}

fn publish(
    emulator: &Emulator,
    bucket: &str,
    loaded: &runnel_core::ValidatedConfiguration,
    manifest: &RunManifest,
) -> runnel_runtime::flat_parts::AfterCommit {
    let (mut control, mut data) = (store(emulator, bucket), store(emulator, bucket));
    runnel_runtime::flat_parts::publish_after_run_with(
        &mut control,
        &mut data,
        loaded,
        manifest,
        &manifest.run_id,
    )
}

/// Every published part of `connection`, in name order, with its generation and its records'
/// ids, read back through the client.
fn published(emulator: &Emulator, bucket: &str, connection: &str) -> Vec<(String, u64, Vec<i64>)> {
    let mut reader = store(emulator, bucket);
    let prefix = format!("{PREFIX}/raw/{connection}/");
    let mut listed = reader.list_published(&prefix, 1_000, TIMEOUT).unwrap();
    listed.sort_by(|a, b| a.path.cmp(&b.path));
    listed
        .into_iter()
        .map(|part| {
            let bytes = reader
                .read_published(&part.path, part.generation, 1 << 20, TIMEOUT)
                .unwrap()
                .unwrap_or_else(|| panic!("{} is listed but cannot be read", part.path));
            let ids = runnel_formats::decode_parquet_records(&bytes, 1 << 20, 100)
                .unwrap()
                .iter()
                .map(|row| row["id"].as_i64().unwrap())
                .collect();
            (part.path, part.generation, ids)
        })
        .collect()
}

fn pointer(emulator: &Emulator, bucket: &str, connection: &str) -> (u64, commit::CommitPointer) {
    let object = store(emulator, bucket)
        .read(
            &format!("connections/{connection}/commit-pointer.json"),
            TIMEOUT,
        )
        .unwrap()
        .expect("the commit pointer exists");
    (
        object.generation,
        commit::decode_pointer(&object.bytes).unwrap(),
    )
}

fn policy() -> LeasePolicy {
    commit::object_run_lease_policy(60).unwrap()
}

const FIRST: &[(i64, &str)] = &[
    (1, "2026-11-20T07:15:00Z"),
    (2, "2026-11-20T08:15:00Z"),
    (3, "2026-11-20T09:15:00Z"),
];

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn a_complete_run_commits_its_parts_and_a_repeat_changes_nothing() {
    let Some(emulator) = Emulator::locate("complete_run") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "run");
    let connection = "complete-run";
    let loaded = loaded(&bucket.name, connection);

    let (manifest, reused) = run(
        &emulator,
        &bucket.name,
        &loaded,
        "first",
        "2026-11-20T09:59:59Z",
        &mut Records::new(FIRST),
        policy(),
    )
    .unwrap_or_else(|failure| panic!("the first run fails with {failure:?}"));
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(
        manifest.checkpoint_outputs.len(),
        3,
        "one checkpoint per window"
    );
    assert_eq!(
        manifest
            .checkpoint_outputs
            .iter()
            .map(|output| output.records)
            .sum::<u64>(),
        3
    );
    publish(&emulator, &bucket.name, &loaded, &manifest);

    // The published parts read back as the source served them, one per window and in order.
    let parts = published(&emulator, &bucket.name, connection);
    assert_eq!(
        parts.iter().map(|part| part.2.clone()).collect::<Vec<_>>(),
        vec![vec![1], vec![2], vec![3]],
        "{parts:?}"
    );
    for (number, part) in parts.iter().enumerate() {
        assert_eq!(
            part.0,
            format!(
                "{PREFIX}/raw/{connection}/published-items/dt=2026-11-20/part-{number:08}.parquet"
            )
        );
    }
    // Each published part holds exactly the bytes the manifest recorded for its checkpoint.
    let mut reader = store(&emulator, &bucket.name);
    for (output, part) in manifest.checkpoint_outputs.iter().zip(&parts) {
        assert_eq!(output.records, 1);
        assert!(
            reader
                .holds_exactly(&part.0, output.bytes, &output.sha256, TIMEOUT)
                .unwrap(),
            "{} differs from the recorded checkpoint {}",
            part.0,
            output.uri
        );
    }
    let (generation, committed) = pointer(&emulator, &bucket.name, connection);
    assert!(committed.active_run.is_none(), "the lease is released");
    assert_eq!(committed.fencing_epoch, 1);
    assert_eq!(committed.cursor_states.len(), 1);
    let objects_before = emulator.names(&bucket.name, "");

    // The same run again returns its recorded outcome and writes nothing.
    let (again, reused) = run(
        &emulator,
        &bucket.name,
        &loaded,
        "first",
        "2026-11-20T10:30:00Z",
        &mut Records::new(FIRST),
        policy(),
    )
    .unwrap_or_else(|failure| panic!("the repeated run fails with {failure:?}"));
    assert!(reused, "the same run id is answered from its record");
    assert_eq!(again, manifest);
    publish(&emulator, &bucket.name, &loaded, &again);
    assert_eq!(published(&emulator, &bucket.name, connection), parts);
    let (after_generation, after) = pointer(&emulator, &bucket.name, connection);
    assert_eq!(after_generation, generation, "the pointer was not written");
    assert_eq!(after, committed);
    assert_eq!(emulator.names(&bucket.name, ""), objects_before);

    // A new run with nothing new to read leaves the committed parts and the cursor as they were.
    let mut idle_source = Records::new(FIRST);
    let (idle, reused) = run(
        &emulator,
        &bucket.name,
        &loaded,
        "second",
        "2026-11-20T10:30:00Z",
        &mut idle_source,
        policy(),
    )
    .unwrap_or_else(|failure| panic!("the idle run fails with {failure:?}"));
    assert!(!reused);
    assert_eq!(idle.status, TerminalStatus::Succeeded);
    assert_eq!(idle.counts.records, 0);
    publish(&emulator, &bucket.name, &loaded, &idle);
    assert_eq!(published(&emulator, &bucket.name, connection), parts);
    let (_, idle_pointer) = pointer(&emulator, &bucket.name, connection);
    assert!(idle_pointer.active_run.is_none());
    // A window cursor moves to the end of the empty window it has read; it never goes back.
    let cursor = |pointer: &commit::CommitPointer| {
        pointer.cursor_states.values().next().unwrap().value.clone()
    };
    assert_eq!(cursor(&committed), json!("2026-11-20T09:59:59Z"));
    assert_eq!(cursor(&idle_pointer), json!("2026-11-20T10:30:00Z"));
    assert_eq!(idle_pointer.streams, committed.streams);
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn of_two_runs_claiming_one_pointer_generation_exactly_one_commits() {
    let Some(emulator) = Emulator::locate("racing_runs") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "race");
    for round in 0..RACES {
        let connection = format!("race-{round}");
        let seed_loaded = loaded(&bucket.name, &connection);
        let (seed, _) = run(
            &emulator,
            &bucket.name,
            &seed_loaded,
            "seed",
            "2026-11-20T09:59:59Z",
            &mut Records::new(FIRST),
            policy(),
        )
        .unwrap_or_else(|failure| panic!("round {round}: the seed run fails with {failure:?}"));
        publish(&emulator, &bucket.name, &seed_loaded, &seed);
        let (seed_generation, seed_pointer) = pointer(&emulator, &bucket.name, &connection);

        // Both runs find the pointer at `seed_generation` and try to claim it at the same moment;
        // the winner's source is slow, so that it still holds the connection when the other asks.
        let barrier = std::sync::Barrier::new(2);
        let outcomes: Vec<(&str, i64, RunResult)> = std::thread::scope(|scope| {
            let handles: Vec<_> = [
                ("a", 100_i64, "2026-11-20T10:10:00Z"),
                ("b", 200, "2026-11-20T10:20:00Z"),
            ]
            .into_iter()
            .map(|(name, id, at)| {
                let (emulator, bucket, connection, barrier) =
                    (&emulator, &bucket.name, &connection, &barrier);
                scope.spawn(move || {
                    let loaded = loaded(bucket, connection);
                    let mut source = Records::new(&[(id, at)]);
                    source.first_delay = Some(Duration::from_millis(400));
                    barrier.wait();
                    let result = run(
                        emulator,
                        bucket,
                        &loaded,
                        &format!("racer-{name}"),
                        "2026-11-20T10:30:00Z",
                        &mut source,
                        policy(),
                    );
                    if let Ok((manifest, _)) = &result {
                        publish(emulator, bucket, &loaded, manifest);
                    }
                    (name, id, result)
                })
            })
            .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("a racer does not panic"))
                .collect()
        });
        let winners: Vec<_> = outcomes
            .iter()
            .filter(|(_, _, result)| result.is_ok())
            .collect();
        assert_eq!(winners.len(), 1, "round {round}: {outcomes:?}");
        let (_, winning_id, _) = winners[0];
        for (name, id, result) in &outcomes {
            if id != winning_id {
                assert!(
                    matches!(result, Err(RunFailure::Execution("connection_active"))),
                    "round {round}: the loser {name} must be refused as a lost race, got {result:?}"
                );
            }
        }

        // The committed view is the seed's parts and the winner's, each once.
        let ids: Vec<i64> = published(&emulator, &bucket.name, &connection)
            .into_iter()
            .flat_map(|part| part.2)
            .collect();
        assert_eq!(ids, vec![1, 2, 3, *winning_id], "round {round}");
        let (generation, committed) = pointer(&emulator, &bucket.name, &connection);
        assert!(generation > seed_generation, "round {round}");
        assert_eq!(
            committed.fencing_epoch,
            seed_pointer.fencing_epoch + 1,
            "round {round}: only the winner's claim advanced the fence"
        );
        assert!(committed.active_run.is_none(), "round {round}");
    }
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn a_second_holder_is_refused_while_a_lease_is_valid_and_takes_over_after_it_expires() {
    let Some(emulator) = Emulator::locate("lease") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "lease");
    let connection = "lease";
    let loaded = loaded(&bucket.name, connection);
    // A three-second lease, with the instants of the claims given to the protocol, so that the
    // test never waits. `LeasePolicy::new` takes the lease timing explicitly.
    let short = LeasePolicy::new(
        Duration::from_secs(3),
        Duration::from_secs(1),
        Duration::ZERO,
        Duration::from_secs(30),
        Duration::from_secs(2),
    )
    .unwrap();
    let mut inputs = loaded.plan.manifest_inputs().clone();
    // A run fills in the names of the streams it selects; a claim made by hand has to.
    inputs.selected_stream_names = vec!["[null,\"items\"]".to_owned()];
    let mut holder = store(&emulator, &bucket.name);
    let mut other = store(&emulator, &bucket.name);
    let claim = |store: &mut Store, run: &str, owner: &str, at: &str| {
        commit::claim_run_with_manifest_inputs(
            store,
            connection,
            run,
            &format!("{run}-attempt"),
            owner,
            instant(at),
            short,
            TIMEOUT,
            inputs.clone(),
        )
    };

    let (claimed_generation, fence) =
        claim(&mut holder, "run-a", "holder-a", "2026-11-20T10:00:00Z")
            .expect("the first claim on an idle connection succeeds");
    assert_eq!(fence, 1);
    assert_eq!(
        claim(&mut other, "run-b", "holder-b", "2026-11-20T10:00:01Z"),
        Err(commit::CommitError::LeaseAlreadyHeld),
        "a second holder is refused while the lease is valid"
    );
    // The holder renews inside the last third of its lease, and the other is still refused.
    let renewed = commit::renew_run(
        &mut holder,
        connection,
        claimed_generation,
        "holder-a",
        fence,
        instant("2026-11-20T10:00:02Z"),
        short,
        TIMEOUT,
    )
    .expect("the holder renews its valid lease");
    assert_ne!(renewed, claimed_generation);
    assert_eq!(
        claim(&mut other, "run-b", "holder-b", "2026-11-20T10:00:04Z"),
        Err(commit::CommitError::LeaseAlreadyHeld),
        "the renewed lease holds until 10:00:05"
    );
    // Past the renewed deadline the claim reports the expiry instead of taking the connection:
    // an expired attempt is reconciled by the next run, not claimed over.
    assert_eq!(
        claim(&mut other, "run-b", "holder-b", "2026-11-20T10:00:06Z"),
        Err(commit::CommitError::LeaseExpired)
    );

    // A run that starts after the expiry reconciles the dead attempt, takes the connection and
    // commits.
    let (manifest, reused) = run(
        &emulator,
        &bucket.name,
        &loaded,
        "run-c",
        "2026-11-20T10:00:09Z",
        &mut Records::new(FIRST),
        short,
    )
    .unwrap_or_else(|failure| panic!("the takeover run fails with {failure:?}"));
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.checkpoint_outputs.len(), 3);
    let (_, committed) = pointer(&emulator, &bucket.name, connection);
    assert!(committed.active_run.is_none());
    assert_eq!(
        committed.fencing_epoch, 2,
        "the takeover has the next fence"
    );

    // The old holder, back from a long pause, can neither renew nor commit under its old fence.
    let stale = commit::renew_run(
        &mut holder,
        connection,
        renewed,
        "holder-a",
        fence,
        instant("2026-11-20T10:00:10Z"),
        short,
        TIMEOUT,
    );
    assert!(
        matches!(
            stale,
            Err(commit::CommitError::FencedOwner | commit::CommitError::ConcurrentModification)
        ),
        "a zombie holder must be refused, got {stale:?}"
    );
}

// ---- a publication that runs out of budget is pending, and the next run finishes it ---------------

/// A store that waits `delay` before every call it forwards, so a publication over it costs time.
struct Paced<S> {
    inner: S,
    delay: Duration,
}

impl<S> Paced<S> {
    fn wait(&self) {
        std::thread::sleep(self.delay);
    }
}

impl<S: CommitControlPort> CommitControlPort for Paced<S> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<commit::VersionedObject>, commit::CommitError> {
        self.wait();
        self.inner.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, commit::CommitError> {
        self.wait();
        self.inner.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<commit::CasResult, commit::CommitError> {
        self.wait();
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
}

impl<S: PublishedObjectPort> PublishedObjectPort for Paced<S> {
    fn copy_create_only(
        &mut self,
        source: &commit::ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, commit::CommitError> {
        self.wait();
        self.inner.copy_create_only(source, name, timeout)
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, commit::CommitError> {
        self.wait();
        self.inner.holds_exactly(name, bytes, sha256, timeout)
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<commit::StagedListing>, commit::CommitError> {
        self.wait();
        self.inner.list_published(prefix, max_objects, timeout)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, commit::CommitError> {
        self.wait();
        self.inner.delete_published(name, generation, timeout)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, commit::CommitError> {
        self.wait();
        self.inner.put_create_only(name, bytes, timeout)
    }
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn a_publication_that_runs_out_of_budget_is_pending_and_the_next_run_finishes_it() {
    use runnel_runtime::budget::AfterRunBudget;
    let Some(emulator) = Emulator::locate("publication_budget") else {
        return;
    };
    let bucket = Bucket::create(&emulator, "budget");
    let connection = "publication-budget";
    let loaded = loaded(&bucket.name, connection);
    // The run commits its three windows and its process dies before any publication.
    let (manifest, _) = run_publishing(
        &emulator,
        &bucket.name,
        &loaded,
        "first",
        "2026-11-20T09:59:59Z",
        &mut Records::new(FIRST),
        policy(),
        false,
    )
    .unwrap_or_else(|failure| panic!("the run fails with {failure:?}"));
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert!(published(&emulator, &bucket.name, connection).is_empty());
    let committed = emulator.names(&bucket.name, "");
    let within = |budget: AfterRunBudget, delay: Duration| {
        let mut control = Paced {
            inner: store(&emulator, &bucket.name),
            delay,
        };
        let mut data = Paced {
            inner: store(&emulator, &bucket.name),
            delay,
        };
        let started = std::time::Instant::now();
        let after = runnel_runtime::flat_parts::publish_after_run_with_budget(
            &mut control,
            &mut data,
            &loaded,
            &manifest,
            &manifest.run_id,
            budget,
        );
        (after, started.elapsed())
    };

    // No budget: pending, and the emulator was not asked for anything, not even to be read.
    let (none, _) = within(AfterRunBudget::within(Duration::ZERO), Duration::ZERO);
    assert_eq!(none.published, 0);
    assert_eq!(none.pending_events.len(), 1, "{:?}", none.pending_events);
    assert_eq!(none.pending_events[0]["reason"], "deadline_exceeded");
    assert_eq!(emulator.names(&bucket.name, ""), committed);
    assert!(published(&emulator, &bucket.name, connection).is_empty());

    // Some budget over a slow store: the publication stops by it, pending, with the view not whole.
    let budget = Duration::from_millis(700);
    let (partial, took) = within(AfterRunBudget::within(budget), Duration::from_millis(300));
    assert!(
        took < budget + Duration::from_secs(2),
        "the publication ran {took:?} on a budget of {budget:?}"
    );
    assert!(
        !partial.pending_events.is_empty(),
        "three parts cannot be published in {budget:?} at 300 ms a call"
    );
    assert!(published(&emulator, &bucket.name, connection).len() < 3);

    // The next run, with the time it needs, finishes the view under the names it always had.
    let next = publish(&emulator, &bucket.name, &loaded, &manifest);
    assert!(next.pending_events.is_empty(), "{:?}", next.pending_events);
    let parts = published(&emulator, &bucket.name, connection);
    assert_eq!(
        parts.iter().map(|part| part.2.clone()).collect::<Vec<_>>(),
        vec![vec![1], vec![2], vec![3]],
        "{parts:?}"
    );
    // A third publication changes nothing.
    let again = publish(&emulator, &bucket.name, &loaded, &manifest);
    assert_eq!(again.published, 0);
    assert_eq!(published(&emulator, &bucket.name, connection), parts);
}
