//! Fixtures shared by the commit submodules' unit tests.
use super::*;
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sha2::Digest;
use std::collections::{BTreeMap, HashMap};

pub(crate) fn test_manifest_inputs(streams: Vec<String>) -> ManifestInputs {
    ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        pipeline_sha256: "c".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some(crate::sources::SourceType::API.as_str().into()),
        destination_type: "gcs".into(),
        destination_bucket: "test-bucket".into(),
        selected_streams: streams.len(),
        selected_stream_names: streams,
        runtime_execution_id: None,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn claim_run(
    store: &mut impl CommitControlPort,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    now: DateTime<Utc>,
    policy: LeasePolicy,
    timeout: std::time::Duration,
) -> Result<(u64, u64), CommitError> {
    super::claim_run_with_manifest_inputs(
        store,
        pipeline_id,
        run_id,
        attempt_id,
        owner,
        now,
        policy,
        timeout,
        test_manifest_inputs(vec!["items".into()]),
    )
}

/// What another holder does to the store, run once before a read of a path with the text.
pub(super) type BeforeRead = (&'static str, Box<dyn FnOnce(&mut MemoryStore) + Send>);

#[derive(Default)]
pub(crate) struct MemoryStore {
    pub(super) objects: HashMap<String, VersionedObject>,
    pub(super) next_generation: u64,
    pub(super) conflict_on_cas: Option<usize>,
    pub(super) conflict_on_cas_twice: Option<usize>,
    pub(super) fail_cas_calls: std::ops::Range<usize>,
    pub(super) activate_on_conflict_call: Option<usize>,
    pub(super) fence_on_conflict_call: Option<usize>,
    pub(super) lose_cas_response_on: Option<usize>,
    pub(super) fail_read_after_lost_cas: bool,
    pub(super) cas_calls: usize,
    pub(super) fail_create_on: Option<usize>,
    pub(super) lose_create_response_on: Option<usize>,
    pub(super) create_calls: usize,
    /// On this CAS call, empty this stream's view (as another writer would) and conflict.
    pub(super) replace_view_on_cas: Option<(usize, String)>,
    /// Fail this read call (1-based) with a store failure.
    pub(super) fail_read_on: Option<usize>,
    pub(super) read_calls: usize,
    /// Output objects `verify_output` reports missing.
    pub(super) missing_outputs: std::collections::HashSet<String>,
    /// Output objects whose generation, size or digest no longer matches.
    pub(super) corrupt_outputs: std::collections::HashSet<String>,
    pub(super) fail_next_output_verification: Option<CommitError>,
    /// Whether the store lists and deletes objects (`collects_objects`).
    pub(super) collects: bool,
    /// The store's clock: every object written from now on is stamped with it.
    pub(super) clock: DateTime<Utc>,
    /// When each object was last written; an object inserted by hand has no entry and lists as
    /// the Unix epoch.
    pub(super) written_at: HashMap<String, DateTime<Utc>>,
    /// Fail the deletion of these paths with a store failure.
    pub(super) fail_delete_of: std::collections::HashSet<String>,
    /// Fail every deletion, and every listing, with a store failure.
    pub(super) fail_deletes: bool,
    pub(super) fail_listing: bool,
    pub(super) deleted: Vec<String>,
    /// Runs once, just before the first read of a path containing the text: what another holder
    /// does to the store while this read is on its way.
    pub(super) before_read: Option<BeforeRead>,
}

impl CommitControlPort for MemoryStore {
    fn read(
        &mut self,
        path: &str,
        _: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if self
            .before_read
            .as_ref()
            .is_some_and(|(text, _)| path.contains(text))
            && let Some((_, action)) = self.before_read.take()
        {
            action(self);
        }
        self.read_calls += 1;
        if self.fail_read_on == Some(self.read_calls) {
            return Err(CommitError::StoreFailure);
        }
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<u64, CommitError> {
        self.create_calls += 1;
        if self.fail_create_on == Some(self.create_calls) {
            return Err(CommitError::StoreFailure);
        }
        if self.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        self.written_at.insert(path.into(), self.clock);
        if self.lose_create_response_on == Some(self.create_calls) {
            Err(CommitError::StoreFailure)
        } else {
            Ok(generation)
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        self.cas_calls += 1;
        let current = self.objects.get(path).map(|object| object.generation);
        if self.activate_on_conflict_call == Some(self.cas_calls) {
            let mut pointer: CommitPointer =
                serde_json::from_slice(&self.objects[path].bytes).unwrap();
            pointer.fencing_epoch += 1;
            pointer.active_run = Some(ActiveRun {
                repair_id: None,
                source_schema_observations: Default::default(),
                run_id: "new-run".into(),
                attempt_id: "new-attempt".into(),
                owner: "new-owner".into(),
                fence: pointer.fencing_epoch,
                lease_deadline: now() + ChronoDuration::minutes(1),
                created_at: Some(now()),
                manifest_inputs: ManifestInputs::default(),
                cursor_boundaries: BTreeMap::new(),
                resolved_secret_versions: BTreeMap::new(),
            });
            self.next_generation += 1;
            let generation = self.next_generation;
            self.objects.insert(
                path.into(),
                VersionedObject {
                    bytes: serde_json::to_vec(&pointer).unwrap(),
                    generation,
                },
            );
            return Ok(CasResult::Conflict);
        }
        if let Some((call, stream)) = self.replace_view_on_cas.clone()
            && call == self.cas_calls
        {
            let mut pointer: CommitPointer =
                serde_json::from_slice(&self.objects[path].bytes).unwrap();
            if let Some(view) = pointer.streams.get_mut(&stream) {
                view.objects.clear();
            }
            self.next_generation += 1;
            let generation = self.next_generation;
            self.objects.insert(
                path.into(),
                VersionedObject {
                    bytes: serde_json::to_vec(&pointer).unwrap(),
                    generation,
                },
            );
            return Ok(CasResult::Conflict);
        }
        if self.fence_on_conflict_call == Some(self.cas_calls) {
            let mut pointer: CommitPointer =
                serde_json::from_slice(&self.objects[path].bytes).unwrap();
            if let Some(active) = pointer.active_run.as_mut() {
                active.owner = "new-owner".into();
                active.fence += 1;
                pointer.fencing_epoch = active.fence;
            }
            self.next_generation += 1;
            let generation = self.next_generation;
            self.objects.insert(
                path.into(),
                VersionedObject {
                    bytes: serde_json::to_vec(&pointer).unwrap(),
                    generation,
                },
            );
            return Ok(CasResult::Conflict);
        }
        if self.fail_cas_calls.contains(&self.cas_calls) {
            return Err(CommitError::StoreFailure);
        }
        if self.conflict_on_cas == Some(self.cas_calls)
            || self
                .conflict_on_cas_twice
                .is_some_and(|call| self.cas_calls == call || self.cas_calls == call + 1)
            || current != expected_generation
        {
            return Ok(CasResult::Conflict);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        self.written_at.insert(path.into(), self.clock);
        if self.lose_cas_response_on == Some(self.cas_calls) {
            if self.fail_read_after_lost_cas {
                self.fail_read_on = Some(self.read_calls + 1);
            }
            Err(CommitError::StoreFailure)
        } else {
            Ok(CasResult::Written { generation })
        }
    }

    fn collects_objects(&self) -> bool {
        self.collects
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        _: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        if self.fail_listing {
            return Err(CommitError::StoreFailure);
        }
        let mut listed: Vec<_> = self
            .objects
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(|(path, object)| ListedObject {
                path: path.clone(),
                generation: object.generation,
                updated_at: self.written_at.get(path).copied().unwrap_or_default(),
                bytes: object.bytes.len() as u64,
            })
            .collect();
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        listed.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(listed)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        _: std::time::Duration,
    ) -> Result<bool, CommitError> {
        if self.fail_deletes || self.fail_delete_of.contains(path) {
            return Err(CommitError::StoreFailure);
        }
        if self
            .objects
            .get(path)
            .is_some_and(|object| object.generation == generation)
        {
            self.objects.remove(path);
            self.written_at.remove(path);
            self.deleted.push(path.to_owned());
            return Ok(true);
        }
        Ok(false)
    }

    fn verify_output(
        &mut self,
        object: &ObjectRef,
        _: std::time::Duration,
    ) -> Result<(), CommitError> {
        if let Some(error) = self.fail_next_output_verification.take() {
            return Err(error);
        }
        if self.missing_outputs.contains(&object.path)
            || self.corrupt_outputs.contains(&object.path)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(())
    }
}

pub(super) fn identity(schema: &str, format: &str) -> OutputIdentity {
    OutputIdentity {
        schema: hex::encode(sha2::Sha256::digest(schema.as_bytes())),
        format: hex::encode(sha2::Sha256::digest(format.as_bytes())),
    }
}

pub(super) fn lease_policy() -> LeasePolicy {
    LeasePolicy::new(
        std::time::Duration::from_secs(30),
        std::time::Duration::from_secs(5),
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(10),
    )
    .unwrap()
}

pub(super) fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc()
}

pub(super) fn commit_for_test(
    store: &mut MemoryStore,
    prepared: PreparedStream,
    timeout: std::time::Duration,
) -> Result<CommitReceipt, CommitError> {
    let inputs = test_manifest_inputs(vec![prepared.stream.clone()]);
    commit_for_test_with_inputs(store, prepared, timeout, inputs)
}

pub(super) fn commit_for_test_with_inputs(
    store: &mut MemoryStore,
    mut prepared: PreparedStream,
    timeout: std::time::Duration,
    manifest_inputs: ManifestInputs,
) -> Result<CommitReceipt, CommitError> {
    let path = format!("pipelines/{}/commit-pointer.json", prepared.pipeline_id);
    let before = store.read(&path, timeout)?.map(|object| object.generation);
    let (generation, fence) = claim_run_with_manifest_inputs(
        store,
        &prepared.pipeline_id,
        &prepared.run_id,
        &prepared.attempt_id,
        "test-owner",
        now(),
        lease_policy(),
        timeout,
        manifest_inputs,
    )?;
    if prepared.expected_pointer_generation == before
        || prepared.expected_pointer_generation.is_none()
    {
        prepared.expected_pointer_generation = Some(generation);
    }
    let result = commit_selected_streams(
        store,
        vec![prepared.clone()],
        "test-owner",
        fence,
        now(),
        timeout,
    );
    if result.is_err() {
        let _ = finish_failed_run(
            store,
            &prepared.pipeline_id,
            &prepared.run_id,
            &prepared.attempt_id,
            "test-owner",
            fence,
            now(),
            TerminalStatus::Failed,
            Some("commit_failed"),
            timeout,
        );
    }
    result
}

pub(super) fn object(path: &str, generation: u64) -> ObjectRef {
    ObjectRef {
        path: path.into(),
        generation,
        sha256: "a".repeat(64),
        bytes: 10,
        records: 1,
    }
}

pub(super) fn prepared(run: &str, stream: &str, mode: WriteMode, path: &str) -> PreparedStream {
    PreparedStream {
        source_schema_observation: None,
        pipeline_id: "conn".into(),
        run_id: run.into(),
        attempt_id: "attempt".into(),
        stream: stream.into(),
        identity: identity("schema", "avro"),
        mode,
        source_mode: SourceSyncMode::FullRefresh,
        cursor_checkpoint: None,
        expected_pointer_generation: None,
        objects: vec![object(path, 1)],
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    }
}

pub(super) fn incremental_prepared(
    run: &str,
    path: &str,
    checkpoint: Option<CursorCheckpoint>,
    generation: Option<u64>,
    records: u64,
) -> PreparedStream {
    let mut prepared = prepared(run, "items", WriteMode::Append, path);
    prepared.source_mode = SourceSyncMode::Incremental;
    prepared.cursor_checkpoint = checkpoint;
    prepared.expected_pointer_generation = generation;
    prepared.objects[0].records = records;
    prepared
}

pub(super) fn checkpoint(version: &str) -> CursorCheckpoint {
    CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind: super::CursorStateKind::Datetime,
        identity: CursorIdentity {
            manifest_version: "v1".into(),
            manifest_sha256: "b".repeat(64),
            cursor_definition_sha256: version.into(),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SourceSyncMode::Incremental,
        value: serde_json::json!("2026-09-27"),
        previous: None,
    }
}

#[test]
fn recovery_waits_out_the_tolerated_clock_skew_past_a_lease_deadline() {
    // A recovering instance whose clock runs up to the tolerated skew ahead must not end a
    // run whose holder still sees its lease as live.
    let mut store = MemoryStore::default();
    let policy = lease_policy();
    let timeout = std::time::Duration::from_secs(1);
    claim_run(
        &mut store,
        "conn",
        "run",
        "attempt",
        "owner",
        now(),
        policy,
        timeout,
    )
    .unwrap();
    let deadline = now() + ChronoDuration::from_std(policy.ttl).unwrap();
    let skew = ChronoDuration::from_std(policy.tolerated_clock_skew).unwrap();
    let just_past = deadline + skew / 2;
    assert_eq!(
        recover_expired_run(
            &mut store,
            "conn",
            policy.expired_before(just_past),
            timeout
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.active_run.is_some());
    let past_skew = deadline + skew + ChronoDuration::seconds(1);
    recover_expired_run(
        &mut store,
        "conn",
        policy.expired_before(past_skew),
        timeout,
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.active_run.is_none());
}

#[test]
fn a_failed_run_is_ended_through_a_transient_store_failure() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (_, fence) = claim_run(
        &mut store,
        "conn",
        "run",
        "attempt",
        "owner",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    // The pointer read of the first attempt fails; the retry ends the run.
    store.fail_read_on = Some(store.read_calls + 1);
    finish_failed_run(
        &mut store,
        "conn",
        "run",
        "attempt",
        "owner",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        timeout,
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.terminal_outcomes.len(), 1);
}

#[test]
fn a_rebase_refuses_a_deduplicated_view_that_changed_under_the_commit() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    commit_for_test(
        &mut store,
        prepared(
            "seed",
            "items",
            WriteMode::Append,
            "staging/conn/seed/attempt/seed.avro",
        ),
        timeout,
    )
    .unwrap();
    let before = store.objects["pipelines/conn/commit-pointer.json"].clone();
    // The next commit (a merged view) conflicts because the view was emptied under it.
    store.replace_view_on_cas = Some((store.cas_calls + 2, "items".into()));
    let result = commit_for_test(
        &mut store,
        prepared(
            "merge",
            "items",
            WriteMode::AppendDeduped,
            "staging/conn/merge/attempt/merged.avro",
        ),
        timeout,
    );
    assert_eq!(result, Err(CommitError::ConcurrentModification));
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert!(
        pointer.streams["items"].objects.is_empty(),
        "the other writer's view stays: {:?}",
        before.generation
    );
}

#[test]
fn a_run_whose_lease_expired_may_run_again_and_one_that_ended_may_not() {
    let mut store = MemoryStore::default();
    let policy = lease_policy();
    let timeout = std::time::Duration::from_secs(1);
    // The first attempt's instance stops; recovery ends it once the lease is past.
    claim_run(
        &mut store,
        "conn",
        "run",
        "a1",
        "owner",
        now(),
        policy,
        timeout,
    )
    .unwrap();
    let later = now() + ChronoDuration::from_std(policy.ttl).unwrap() + ChronoDuration::seconds(5);
    let recovered = recover_expired_run(&mut store, "conn", later, timeout)
        .unwrap()
        .unwrap();
    assert_eq!(recovered.status, TerminalStatus::Failed);
    // An older reader sees an ordinary failure; this one knows it may run again.
    assert_eq!(
        recovered.safe_error_code.as_deref(),
        Some("execution_failed")
    );
    assert!(ended_by_expiry(&recovered));
    // The same run is claimed again, as a new attempt.
    let (_, fence) = claim_run(
        &mut store, "conn", "run", "a2", "owner", later, policy, timeout,
    )
    .unwrap();
    // That attempt fails on its own: the run has ended, and is not claimed again.
    finish_failed_run(
        &mut store,
        "conn",
        "run",
        "a2",
        "owner",
        fence,
        later,
        TerminalStatus::Failed,
        Some("execution_failed"),
        timeout,
    )
    .unwrap();
    assert_eq!(
        claim_run(
            &mut store, "conn", "run", "a3", "owner", later, policy, timeout
        ),
        Err(CommitError::RunAlreadyTerminal)
    );
    let manifest = materialize_run_manifest(&mut store, "conn", "run", timeout).unwrap();
    assert_eq!(
        manifest.safe_error_code.as_deref(),
        Some("execution_failed")
    );
}

#[test]
fn a_run_stops_being_retried_after_its_attempts_keep_expiring() {
    let mut store = MemoryStore::default();
    let policy = lease_policy();
    let timeout = std::time::Duration::from_secs(1);
    let ttl = ChronoDuration::from_std(policy.ttl).unwrap();
    let mut at = now();
    for attempt in 0..MAX_EXPIRED_ATTEMPTS {
        claim_run(
            &mut store,
            "conn",
            "run",
            &format!("a{attempt}"),
            "owner",
            at,
            policy,
            timeout,
        )
        .unwrap();
        at = at + ttl + ChronoDuration::seconds(5);
        recover_expired_run(&mut store, "conn", at, timeout).unwrap();
    }
    // Every attempt stopped its instance: the run's outcome is now final.
    assert_eq!(
        claim_run(
            &mut store, "conn", "run", "again", "owner", at, policy, timeout
        ),
        Err(CommitError::RunAlreadyTerminal)
    );
}

/// The run name `synthetic_history_store` gives its `index`th run.
pub(super) fn synthetic_run(index: usize) -> String {
    format!("o{index:06}")
}

/// The staged part of a synthetic run, in the layout a real run stages.
pub(super) fn synthetic_part(run: &str) -> String {
    format!("staging/conn/{run}/attempt/stream-00000/part-00000.avro")
}

/// A control store holding `runs` committed overwrite runs of one pipeline, its history
/// archived exactly as the writer archives it. The first run is a real commit and the rest are
/// appended to the pointer directly, so a large history costs no claim per run; their terminal
/// records are not stored, which a lookup that stops at the chain never reads.
pub(super) fn synthetic_history_store(runs: usize) -> MemoryStore {
    synthetic_history_store_with(runs, false)
}

/// The time between two archive batches of a synthetic history: every batch stamps its objects one
/// hour after the last.
pub(super) const SYNTHETIC_BATCH_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(3600);

/// As [`synthetic_history_store`]; with `collecting` the store lists and deletes objects, so the
/// archive writer collects the run index generation two back as it goes. Every batch stamps its
/// objects one [`SYNTHETIC_BATCH_INTERVAL`] after the last, from [`now`], and the store's `clock`
/// ends at the last batch.
pub(super) fn synthetic_history_store_with(runs: usize, collecting: bool) -> MemoryStore {
    synthetic_history_store_spaced(runs, collecting, SYNTHETIC_BATCH_INTERVAL, |_| {})
}

/// As [`synthetic_history_store_with`], with the time between batches named and `adjust` run on the
/// store before the first batch (to make its deletions or listings fail).
pub(super) fn synthetic_history_store_spaced(
    runs: usize,
    collecting: bool,
    interval: std::time::Duration,
    adjust: impl Fn(&mut MemoryStore),
) -> MemoryStore {
    let timeout = std::time::Duration::from_secs(60);
    let mut store = MemoryStore {
        clock: now(),
        ..MemoryStore::default()
    };
    let first = synthetic_run(0);
    commit_for_test(
        &mut store,
        prepared(
            &first,
            "items",
            WriteMode::Overwrite,
            &synthetic_part(&first),
        ),
        timeout,
    )
    .unwrap();
    let path = "pipelines/conn/commit-pointer.json";
    let mut pointer: CommitPointer = serde_json::from_slice(&store.objects[path].bytes).unwrap();
    for index in 1..runs {
        let name = synthetic_run(index);
        let part = object(&synthetic_part(&name), 1);
        let terminal = ObjectRef {
            path: format!("commits/conn/{name}/attempt.json"),
            generation: 1,
            sha256: "b".repeat(64),
            bytes: 100,
            records: 1,
        };
        pointer.history.push(CommittedRun {
            repair_id: None,
            source_schema_observation: None,
            run_id: name,
            attempt_id: "attempt".into(),
            stream: "items".into(),
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            objects: vec![part.clone()],
            prepared_record: Some(terminal.clone()),
        });
        pointer.terminal_outcomes.push(terminal);
        pointer.streams.get_mut("items").unwrap().objects = vec![part];
        if pointer.terminal_outcomes.len() > archive::INLINE_TERMINAL_OUTCOMES_MAX
            || pointer.history.len() > archive::INLINE_HISTORY_MAX
        {
            store.clock += ChronoDuration::from_std(interval).unwrap();
            store.collects = collecting;
            adjust(&mut store);
            crate::commit::run_index::with_clock(store.clock, || {
                archive::archive_overflow(&mut store, "conn", &mut pointer, timeout)
            })
            .unwrap();
        }
    }
    store.collects = false;
    store.next_generation += 1;
    let generation = store.next_generation;
    store.objects.insert(
        path.into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation,
        },
    );
    store
}

/// The in-memory metric exporter the conflict-counter tests read `runnel.commit.conflicts` from.
#[cfg(feature = "otel")]
pub(crate) mod conflict_metrics {
    use crate::telemetry::{FeatureMetrics, with_feature_metrics};
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    use std::sync::Arc;

    /// The exporters of one test, with the feature metrics attached to the current context for
    /// as long as the returned guard lives.
    pub(crate) fn attached() -> (
        InMemoryMetricExporter,
        SdkMeterProvider,
        opentelemetry::ContextGuard,
    ) {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = FeatureMetrics::new(&provider.meter("runnel"));
        let guard = with_feature_metrics(opentelemetry::Context::new(), Arc::new(metrics)).attach();
        (exporter, provider, guard)
    }

    /// The points of `runnel.commit.conflicts` as (pipeline_id, stage, value), sorted. Empty when
    /// the counter recorded nothing. Every point carries exactly the two labels.
    pub(crate) fn conflicts(
        exporter: &InMemoryMetricExporter,
        provider: &SdkMeterProvider,
    ) -> Vec<(String, String, u64)> {
        provider.force_flush().unwrap();
        let mut points = Vec::new();
        for batch in exporter.get_finished_metrics().unwrap() {
            for metric in batch.scope_metrics().flat_map(|scope| scope.metrics()) {
                if metric.name() != "runnel.commit.conflicts" {
                    continue;
                }
                let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                    panic!("runnel.commit.conflicts is a u64 counter")
                };
                for point in sum.data_points() {
                    let label = |key: &str| {
                        point
                            .attributes()
                            .find(|attribute| attribute.key.as_str() == key)
                            .map(|attribute| attribute.value.as_str().into_owned())
                            .unwrap_or_default()
                    };
                    assert_eq!(point.attributes().count(), 2, "only pipeline_id and stage");
                    points.push((label("pipeline_id"), label("stage"), point.value()));
                }
            }
        }
        points.sort();
        points
    }
}
