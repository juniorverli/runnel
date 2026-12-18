use super::*;
use crate::catalog::{CommitOutcome, LoadedTable};
use std::collections::BTreeMap;

#[derive(Default)]
struct FakeStore {
    objects: BTreeMap<String, Vec<u8>>,
    /// Bytes written by every successful put, so a test can measure one commit's writes.
    written: usize,
}
impl ObjectPort for FakeStore {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        if self.objects.contains_key(path) {
            return Err(ExecutionError::Sink);
        }
        self.written += data.len();
        self.objects.insert(path.to_string(), data);
        Ok(self.objects.len() as u64)
    }
}
impl TableObjectRead for FakeStore {
    fn read_table_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        let bytes = self
            .objects
            .get(path)
            .ok_or(ExecutionError::Configuration)?;
        if bytes.len() > max_bytes {
            return Err(ExecutionError::Configuration);
        }
        Ok(bytes.clone())
    }
}

/// Applies commits the way the REST catalog does: `assert-ref-snapshot-id` is checked first.
#[derive(Default)]
struct FakeCatalog {
    table: Option<LoadedTable>,
    commits: Vec<Vec<Value>>,
    /// The partition spec each table creation was given, as the catalog received it.
    created_specs: Vec<Value>,
    /// The next commit's reply is this error. `applied` says whether it took effect first.
    fail_next_commit: Option<(CatalogError, bool)>,
    /// What a reader sees from `load_table`, when it differs from the catalog's state.
    stale_read: Option<Option<i64>>,
    /// Where a table created without a location lives, in place of the gs:// warehouse of the default.
    default_location: Option<String>,
}
impl FakeCatalog {
    fn main(&self) -> Option<i64> {
        self.table
            .as_ref()
            .and_then(|table| current_main(&table.metadata).ok().flatten())
    }
    fn apply(&mut self, requirements: &[Value], updates: &[Value]) -> Result<(), CatalogError> {
        let asserted = requirements[0]["snapshot-id"].as_i64();
        if asserted != self.main() {
            return Err(CatalogError::Conflict);
        }
        let table = self.table.as_mut().ok_or(CatalogError::NotFound)?;
        for update in updates {
            match update["action"].as_str() {
                Some("add-schema") => table.metadata["schemas"]
                    .as_array_mut()
                    .ok_or(CatalogError::InvalidResponse)?
                    .push(update["schema"].clone()),
                Some("set-current-schema") => {
                    table.metadata["current-schema-id"] = update["schema-id"].clone();
                }
                Some("remove-snapshots") => {
                    let removed: Vec<i64> = update["snapshot-ids"]
                        .as_array()
                        .ok_or(CatalogError::InvalidResponse)?
                        .iter()
                        .filter_map(Value::as_i64)
                        .collect();
                    table.metadata["snapshots"]
                        .as_array_mut()
                        .ok_or(CatalogError::InvalidResponse)?
                        .retain(|snapshot| {
                            !removed.contains(&snapshot["snapshot-id"].as_i64().unwrap_or(0))
                        });
                }
                _ => {}
            }
        }
        if let Some(snapshot) = updates
            .iter()
            .find(|update| update["action"] == "add-snapshot")
        {
            let id = snapshot["snapshot"]["snapshot-id"].clone();
            table.metadata["last-sequence-number"] =
                snapshot["snapshot"]["sequence-number"].clone();
            table.metadata["snapshots"]
                .as_array_mut()
                .ok_or(CatalogError::InvalidResponse)?
                .push(snapshot["snapshot"].clone());
            table.metadata["refs"] = json!({"main": {"snapshot-id": id}});
        }
        Ok(())
    }
}
impl IcebergCatalog for FakeCatalog {
    fn ensure_namespace(&mut self, _: &str, _: Duration) -> Result<(), CatalogError> {
        Ok(())
    }
    fn load_table(
        &mut self,
        _: &str,
        _: &str,
        _: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError> {
        if let Some(stale) = self.stale_read {
            let mut table = self.table.clone();
            if let Some(table) = table.as_mut() {
                table.metadata["refs"] = match stale {
                    Some(id) => json!({"main": {"snapshot-id": id}}),
                    None => json!({}),
                };
                table.metadata["last-sequence-number"] = json!(stale.unwrap_or(0));
            }
            return Ok(table);
        }
        Ok(self.table.clone())
    }
    fn create_table(
        &mut self,
        _: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        _: Duration,
    ) -> Result<LoadedTable, CatalogError> {
        self.created_specs.push(partition_spec.clone());
        let default_location = self
            .default_location
            .clone()
            .unwrap_or_else(|| "gs://warehouse-bucket/warehouse".to_owned());
        let location =
            location.map_or_else(|| format!("{default_location}/{table}"), str::to_string);
        let table = LoadedTable {
            metadata_location: format!("{location}/metadata/00000.metadata.json"),
            metadata: json!({"format-version": 2, "table-uuid": "7a0c5bd8", "location": location, "last-sequence-number": 0, "refs": {}, "snapshots": [], "current-schema-id": 0, "schemas": [schema.clone()], "partition-specs": [partition_spec.clone()], "default-spec-id": 0}),
        };
        self.table = Some(table.clone());
        Ok(table)
    }
    fn commit(
        &mut self,
        _: &str,
        _: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
        _: Duration,
    ) -> Result<CommitOutcome, CatalogError> {
        self.commits.push(requirements.clone());
        let fail = self.fail_next_commit.take();
        if let Some((error, applied)) = fail {
            if applied {
                self.apply(&requirements, &updates)?;
            }
            return Err(error);
        }
        self.apply(&requirements, &updates)?;
        Ok(CommitOutcome {
            metadata_location: "gs://warehouse-bucket/warehouse/t/metadata/new.metadata.json"
                .to_string(),
        })
    }
}

fn files(count: i64) -> Vec<IcebergDataFile> {
    vec![IcebergDataFile {
        path: "gs://warehouse-bucket/data/part-00000.parquet".to_string(),
        record_count: count,
        file_size_in_bytes: 1024,
        partition_day: None,
    }]
}

/// One file per partition day, each listed under its own day's path.
fn dated_files(days: &[i32]) -> Vec<IcebergDataFile> {
    days.iter()
        .map(|day| IcebergDataFile {
            path: format!("gs://warehouse-bucket/data/partition_date-{day}/part.parquet"),
            record_count: 1,
            file_size_in_bytes: 1024,
            partition_day: Some(*day),
        })
        .collect()
}

fn schema() -> Value {
    json!({"type": "object", "properties": {"id": {"type": "integer"}}, "required": ["id"]})
}

fn publication<'a>(
    snapshot_id: u64,
    attempt: &'a str,
    files: &'a [IcebergDataFile],
    schema: &'a Value,
) -> Publication<'a> {
    Publication {
        namespace: "raw",
        table: "example_records",
        json_schema: schema,
        snapshot_id,
        run_id: RUN,
        pipeline_id: PIPELINE,
        timestamp_ms: 1_800_000_000_000,
        operation: "append",
        diff: false,
        files,
        attempt,
        partition_column: None,
        bucket: DESTINATION_BUCKET,
        scheme: LocationScheme::Gs,
    }
}

/// The destination's bucket. The fakes' tables live in it, as a BigLake table does when the destination
/// writes to the catalog's default location.
const DESTINATION_BUCKET: &str = "warehouse-bucket";
/// The run that committed the origin generation of every publication these tests make.
const RUN: &str = "run-1";
/// The pipeline whose pointer every publication of these tests reads.
const PIPELINE: &str = "example-pipeline";
const TIMEOUT: Duration = Duration::from_secs(30);
const PARTITION: &str = "_runnel_partition_date";

/// `publication` with the table's partition column set.
fn partitioned<'a>(
    snapshot_id: u64,
    attempt: &'a str,
    files: &'a [IcebergDataFile],
    schema: &'a Value,
    column: Option<&'a str>,
) -> Publication<'a> {
    Publication {
        partition_column: column,
        ..publication(snapshot_id, attempt, files, schema)
    }
}

/// The schema of a partitioned table: an `id` and the computed date column.
fn dated_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            PARTITION: {"type": "string", "format": "date"},
        },
        "required": ["id", PARTITION],
    })
}

#[test]
fn iceberg_publish_creates_and_checks_the_partition_spec() {
    let dated = dated_schema();
    let dated_files_list = dated_files(&[20768, 20769]);
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());

    // A new partitioned table: the spec names the date column's own ID, and the column is a date.
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &partitioned(10, "a1", &dated_files_list, &dated, Some(PARTITION)),
        TIMEOUT,
    )
    .unwrap();
    assert!(matches!(outcome, PublishOutcome::Published { .. }));
    let table = catalog.table.clone().unwrap();
    let fields = table.metadata["schemas"][0]["fields"].as_array().unwrap();
    let date = fields
        .iter()
        .find(|field| field["name"] == PARTITION)
        .unwrap();
    assert_eq!(date["type"], json!("date"));
    assert_eq!(
        catalog.created_specs,
        [json!({"spec-id": 0, "fields": [{
            "name": PARTITION,
            "transform": "identity",
            "source-id": date["id"],
            "field-id": 1000,
        }]})]
    );
    assert!(
        store
            .objects
            .contains_key("warehouse/example_records/metadata/10-a1-m0.avro"),
        "the commit's manifest is written"
    );

    // Republishing the same snapshot writes and commits nothing.
    let (objects, commits) = (store.objects.len(), catalog.commits.len());
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &partitioned(10, "a2", &dated_files_list, &dated, Some(PARTITION)),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(outcome, PublishOutcome::AlreadyPublished);
    assert_eq!(
        (store.objects.len(), catalog.commits.len()),
        (objects, commits)
    );

    // A table with another spec is a schema change: no spec at all, or another field.
    let refused = |catalog: &mut FakeCatalog,
                   store: &mut FakeStore,
                   column: Option<&'static str>,
                   files: &[IcebergDataFile]| {
        let (objects, commits) = (store.objects.len(), catalog.commits.len());
        let result = publish_snapshot(
            catalog,
            store,
            &partitioned(11, "a3", files, &dated, column),
            TIMEOUT,
        );
        assert_eq!(result, Err(PublishError::SchemaChange));
        assert_eq!(
            (store.objects.len(), catalog.commits.len()),
            (objects, commits)
        );
    };
    refused(&mut catalog, &mut store, None, &files(1));
    refused(&mut catalog, &mut store, Some("id"), &dated_files_list);

    // An unpartitioned table refuses a partitioned publication.
    let (mut plain, mut plain_store) = (FakeCatalog::default(), FakeStore::default());
    let plain_files = files(2);
    publish_snapshot(
        &mut plain,
        &mut plain_store,
        &partitioned(10, "b1", &plain_files, &dated, None),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(plain.created_specs, [json!({"spec-id": 0, "fields": []})]);
    let commits = plain.commits.len();
    assert_eq!(
        publish_snapshot(
            &mut plain,
            &mut plain_store,
            &partitioned(11, "b2", &dated_files_list, &dated, Some(PARTITION)),
            TIMEOUT,
        ),
        Err(PublishError::SchemaChange)
    );
    assert_eq!(plain.commits.len(), commits);

    // A file that disagrees with the table's partitioning, or a schema without the column, is invalid
    // before any catalog call.
    let (mut fresh, mut fresh_store) = (FakeCatalog::default(), FakeStore::default());
    assert_eq!(
        publish_snapshot(
            &mut fresh,
            &mut fresh_store,
            &partitioned(10, "c1", &plain_files, &dated, Some(PARTITION)),
            TIMEOUT,
        ),
        Err(PublishError::Invalid),
        "a partitioned publication needs a partition day on every file"
    );
    assert_eq!(
        publish_snapshot(
            &mut fresh,
            &mut fresh_store,
            &partitioned(10, "c2", &dated_files_list, &dated, None),
            TIMEOUT,
        ),
        Err(PublishError::Invalid),
        "an unpartitioned publication takes no partition day"
    );
    assert_eq!(
        publish_snapshot(
            &mut fresh,
            &mut fresh_store,
            &partitioned(10, "c3", &dated_files_list, &schema(), Some(PARTITION)),
            TIMEOUT,
        ),
        Err(PublishError::Invalid),
        "the partition column must be in the schema"
    );
    assert!(fresh.commits.is_empty() && fresh.table.is_none());
    assert!(fresh_store.objects.is_empty());
}

#[test]
fn first_publication_creates_the_table_and_moves_main_with_a_null_assertion() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert!(matches!(outcome, PublishOutcome::Published { .. }));
    assert_eq!(catalog.main(), Some(10));
    assert_eq!(catalog.commits[0][0]["snapshot-id"], Value::Null);
    assert!(
        store
            .objects
            .contains_key("warehouse/example_records/metadata/10-a1-m0.avro")
    );
    assert!(
        store
            .objects
            .contains_key("warehouse/example_records/metadata/snap-10-a1.avro")
    );
}

fn with_columns(names: &[&str]) -> Value {
    let properties: serde_json::Map<String, Value> = names
        .iter()
        .map(|name| (name.to_string(), json!({"type": "string"})))
        .collect();
    json!({"type": "object", "properties": properties, "required": ["id"]})
}

fn with_typed(column: &str, kind: &str) -> Value {
    json!({"type": "object", "properties": {column: {"type": kind}}, "required": [column]})
}

#[test]
fn an_added_column_evolves_the_schema_and_a_retyped_column_is_refused() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let files = files(2);
    let base = with_columns(&["id"]);
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &base),
        TIMEOUT,
    )
    .unwrap();

    let grown = with_columns(&["id", "name"]);
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(11, "a2", &files, &grown),
        TIMEOUT,
    )
    .unwrap();
    assert!(matches!(outcome, PublishOutcome::Published { .. }));
    let table = catalog.table.clone().unwrap();
    assert_eq!(table.metadata["current-schema-id"], json!(1));
    assert_eq!(table.metadata["schemas"].as_array().unwrap().len(), 2);
    let added = table.metadata["schemas"][1]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["name"] == "name")
        .unwrap()
        .clone();
    // The control columns hold reserved IDs far above the user columns, so the one user column
    // `id` took 1 and the added column takes the next user ID, 2.
    assert_eq!(
        added["id"],
        json!(2),
        "a new column gets the next unused ID"
    );
    assert_eq!(added["required"], json!(false));
    assert_eq!(catalog.commits[1][1]["type"], "assert-current-schema-id");
    assert_eq!(catalog.commits[1][1]["current-schema-id"], json!(0));

    let retyped = with_typed("id", "integer");
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(12, "a3", &files, &retyped),
            TIMEOUT
        ),
        Err(PublishError::SchemaChange)
    );
    assert_eq!(catalog.commits.len(), 2);
    assert_eq!(catalog.main(), Some(11));
}

#[test]
fn a_later_publication_asserts_the_previous_snapshot() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(11, "a2", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(catalog.main(), Some(11));
    assert_eq!(catalog.commits[1][0]["snapshot-id"], json!(10));
    // Each snapshot names the one it replaced, so readers can walk the table's history.
    let snapshots = catalog.table.as_ref().unwrap().metadata["snapshots"].clone();
    assert!(snapshots[0].get("parent-snapshot-id").is_none());
    assert_eq!(snapshots[1]["parent-snapshot-id"], json!(10));
}

#[test]
fn a_retry_of_a_published_snapshot_writes_and_commits_nothing() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    let objects = store.objects.len();
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a2", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(outcome, PublishOutcome::AlreadyPublished);
    assert_eq!(catalog.commits.len(), 1);
    assert_eq!(store.objects.len(), objects);
}

/// A pipeline ID the summary cannot hold as one printable token is refused before any effect.
#[test]
fn a_pipeline_id_that_is_not_printable_ascii_is_refused_before_any_effect() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    let too_long = "c".repeat(257);
    for pipeline_id in ["", "has space", too_long.as_str()] {
        let refused = Publication {
            pipeline_id,
            ..publication(10, "a1", &files, &schema)
        };
        assert_eq!(
            publish_snapshot(&mut catalog, &mut store, &refused, TIMEOUT),
            Err(PublishError::Invalid),
            "{pipeline_id:?}"
        );
    }
    assert!(catalog.commits.is_empty());
    assert!(store.objects.is_empty());
}

#[test]
fn a_lost_commit_reply_is_recovered_by_reading_the_catalog() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    catalog.fail_next_commit = Some((CatalogError::Unexpected, true));
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(11, "a2", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(outcome, PublishOutcome::AlreadyPublished);
    assert_eq!(catalog.main(), Some(11));
    assert_eq!(catalog.commits.len(), 2);
}

/// Finding 2 of the lease review, Iceberg: the catalog applied the commit and neither the reply nor the
/// read-back that follows it reached the publisher (the budget ended the calls). The publication is
/// reported as failed, and the run that finishes it finds the snapshot in place: it commits nothing, the
/// table holds one snapshot of the view, and every file is there once.
#[test]
fn a_commit_applied_but_neither_acknowledged_nor_read_back_is_finished_by_the_next_publication() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    catalog.fail_next_commit = Some((CatalogError::Unexpected, true));
    catalog.stale_read = Some(Some(10));
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(11, "a2", &files, &schema),
            TIMEOUT,
        ),
        Err(PublishError::Catalog(CatalogError::Unexpected)),
        "the publisher cannot tell, so it reports the publication as not done"
    );
    assert_eq!(catalog.main(), Some(11), "the catalog did apply it");

    catalog.stale_read = None;
    let commits = catalog.commits.len();
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(11, "a3", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(outcome, PublishOutcome::AlreadyPublished);
    assert_eq!(catalog.commits.len(), commits, "nothing is committed twice");
    let snapshots = catalog.table.as_ref().unwrap().metadata["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|snapshot| snapshot["snapshot-id"] == 11)
        .count();
    assert_eq!(snapshots, 1, "one snapshot of the view");
}

#[test]
fn a_commit_that_did_not_apply_is_a_retryable_catalog_error() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    catalog.fail_next_commit = Some((CatalogError::Transport, false));
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(10, "a1", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::Catalog(CatalogError::Transport))
    );
    assert_eq!(catalog.main(), None);
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a2", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert!(matches!(outcome, PublishOutcome::Published { .. }));
}

#[test]
fn a_catalog_ahead_of_this_pointer_is_stale_and_nothing_moves_back() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(20, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(10, "a2", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::Stale)
    );
    assert_eq!(catalog.main(), Some(20));
}

#[test]
fn a_reader_that_sees_a_moved_table_is_refused_not_merged() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    // The reads say main is 10, but the catalog moved on to 12 before the commit, so the
    // commit's assertion fails and the read-back confirms another writer.
    catalog.stale_read = Some(Some(10));
    catalog.table.as_mut().unwrap().metadata["refs"] = json!({"main": {"snapshot-id": 12}});
    catalog.table.as_mut().unwrap().metadata["last-sequence-number"] = json!(12);
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(11, "a2", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::Stale)
    );
    assert_eq!(catalog.main(), Some(12));
}

#[test]
fn a_table_outside_the_destination_bucket_is_refused_before_any_write() {
    // A BigLake table lives under the catalog's default location, which may lie in another bucket. The
    // publication writes and reads its manifests in the destination bucket, so such a table would get
    // objects the catalog never looks at. It is refused before anything is written or committed.
    let (files, schema) = (files(2), schema());
    let (mut catalog, mut store) = (
        FakeCatalog {
            table: Some(LoadedTable {
                metadata_location: String::new(),
                metadata: json!({"format-version": 2, "table-uuid": "u", "location": "gs://other-bucket/warehouse/example_records", "last-sequence-number": 0, "refs": {}}),
            }),
            ..FakeCatalog::default()
        },
        FakeStore::default(),
    );
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(10, "a1", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::LocationBucket)
    );
    assert_eq!(
        PublishError::LocationBucket.code(),
        "RNL-ICEBERG-PUBLICATION-LOCATION-BUCKET"
    );
    assert!(catalog.commits.is_empty());
    assert!(store.objects.is_empty());
}

#[test]
fn invalid_location_attempt_or_snapshot_id_is_refused_before_any_effect() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    let mut corrupt = FakeCatalog {
        table: Some(LoadedTable {
            metadata_location: String::new(),
            metadata: json!({"format-version": 2, "table-uuid": "u", "location": "gs://warehouse-bucket/../escape", "last-sequence-number": 0, "refs": {}}),
        }),
        ..FakeCatalog::default()
    };
    assert_eq!(
        publish_snapshot(
            &mut corrupt,
            &mut store,
            &publication(10, "a1", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::Catalog(CatalogError::InvalidResponse))
    );
    assert!(corrupt.commits.is_empty());
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(0, "a1", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::Invalid)
    );
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(10, "a/1", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::Invalid)
    );
    assert!(catalog.commits.is_empty());
    assert!(store.objects.is_empty());
}

/// One data file of two records, named by its sequence number so that every path has the same width.
fn part(sequence: usize) -> IcebergDataFile {
    IcebergDataFile {
        path: format!("gs://warehouse-bucket/data/part-{sequence:05}.parquet"),
        record_count: 2,
        file_size_in_bytes: 1024,
        partition_day: None,
    }
}

/// The manifest list of snapshot `id` as the store holds it.
fn list_of(store: &FakeStore, id: u64, attempt: &str) -> Vec<ManifestListEntry> {
    let path = format!("warehouse/example_records/metadata/snap-{id}-{attempt}.avro");
    decode_manifest_list(&store.objects[&path]).unwrap()
}

/// What each commit of an append run wrote: the bytes of its manifest list and of its new manifest,
/// and the number of entries its list holds.
#[derive(Default)]
struct AppendRun {
    list_bytes: Vec<usize>,
    manifest_bytes: Vec<usize>,
    entries: Vec<usize>,
}

/// Publish `commits` appends, each adding `files_per_commit` new files, and record each commit.
fn run_appends(commits: usize, files_per_commit: usize) -> AppendRun {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let schema = schema();
    let mut view: Vec<IcebergDataFile> = Vec::new();
    let mut run = AppendRun::default();
    for id in 1..=commits as u64 {
        for _ in 0..files_per_commit {
            view.push(part(view.len()));
        }
        let attempt = format!("a{id}");
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(id, &attempt, &view, &schema),
            TIMEOUT,
        )
        .unwrap();
        let list = format!("warehouse/example_records/metadata/snap-{id}-{attempt}.avro");
        run.list_bytes.push(store.objects[&list].len());
        run.entries.push(list_of(&store, id, &attempt).len());
        let manifest = format!("warehouse/example_records/metadata/{id}-{attempt}-m0.avro");
        run.manifest_bytes.push(store.objects[&manifest].len());
    }
    run
}

/// The manifest list grows by one entry per commit, and its bytes do not grow with the files each
/// commit adds. Only the new manifest grows with its own files.
#[test]
fn the_manifest_list_grows_with_commits_and_not_with_files() {
    let one = run_appends(50, 1);
    let twenty = run_appends(50, 20);
    assert_eq!(one.entries, (1..=50).collect::<Vec<_>>());
    assert_eq!(
        twenty.entries, one.entries,
        "one entry per commit, whatever the files"
    );
    // An entry of a twenty-file commit differs from a one-file one only in its counts and its
    // manifest length, a few bytes each, and the list is Deflate-compressed, so the two lists are
    // not byte-equal. They stay within a few bytes an entry, far below the bytes of a file.
    for (commit, (twenty, one)) in twenty.list_bytes.iter().zip(&one.list_bytes).enumerate() {
        let entries = commit + 1;
        assert!(
            twenty.abs_diff(*one) <= 4 * entries,
            "commit {entries}: {twenty} bytes with twenty files a commit, {one} with one"
        );
    }
    // One commit adds one entry to the list: at most the entry's own bytes (about a hundred),
    // and fewer once Deflate has compressed the path it shares with the earlier entries.
    let per_entry = one.list_bytes[49] - one.list_bytes[48];
    assert!((1..=120).contains(&per_entry), "{per_entry} bytes an entry");
    // The new manifest of a commit holds that commit's files, so it grows with them. Deflate
    // compresses entries this alike, so the growth is far below their uncompressed size.
    assert!(
        twenty.manifest_bytes[49] > one.manifest_bytes[49],
        "one: {:?}, twenty: {:?}",
        one.manifest_bytes[49],
        twenty.manifest_bytes[49]
    );
}

/// Fifty appends, each adding one file. Each commit writes one manifest for its file and a list that
/// keeps every earlier manifest by reference. The bytes a commit writes grow by one list entry per
/// commit, not with the files already in the table, and the new manifest's size does not grow at all.
#[test]
fn fifty_appends_write_bytes_that_do_not_grow_with_the_files_already_in_the_table() {
    // One manifest list entry is a path and about a hundred bytes of counts. A commit may grow the list
    // by that much, and no more.
    const PER_COMMIT_GROWTH: usize = 512;
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let schema = schema();
    let mut view: Vec<IcebergDataFile> = Vec::new();
    let mut written = Vec::new();
    let mut manifest_sizes = Vec::new();
    let mut previous: Vec<ManifestListEntry> = Vec::new();
    for id in 1..=50u64 {
        view.push(part(id as usize));
        let attempt = format!("a{id}");
        let before = store.written;
        let outcome = publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(id, &attempt, &view, &schema),
            TIMEOUT,
        )
        .unwrap();
        assert!(matches!(outcome, PublishOutcome::Published { .. }));
        written.push(store.written - before);
        let manifest = format!("warehouse/example_records/metadata/{id}-{attempt}-m0.avro");
        manifest_sizes.push(store.objects[&manifest].len());

        let list = list_of(&store, id, &attempt);
        assert_eq!(list.len() as u64, id, "one list entry per commit");
        let added = list.last().unwrap();
        assert_eq!((added.added_files_count, added.added_rows_count), (1, 2));
        // A carried entry is the entry the earlier list wrote: the manifest file is unchanged, so
        // its counts (ADDED for the snapshot that wrote it) stay as they were.
        for (kept, earlier) in list.iter().zip(&previous) {
            assert_eq!(kept, earlier);
            assert_eq!(kept.existing_files_count, 0);
        }
        previous = list;
    }
    assert!(
        written
            .iter()
            .enumerate()
            .skip(1)
            .all(|(index, bytes)| *bytes <= written[1] + index * PER_COMMIT_GROWTH),
        "{written:?}"
    );
    let sizes = manifest_sizes.iter().skip(1);
    let (low, high) = (sizes.clone().min().unwrap(), sizes.max().unwrap());
    assert!(
        high - low <= 4,
        "the new manifest holds one file in every commit: {manifest_sizes:?}"
    );
    let snapshots = catalog.table.as_ref().unwrap().metadata["snapshots"]
        .as_array()
        .unwrap();
    assert_eq!(snapshots.len(), 50);
    assert_eq!(snapshots[49]["summary"]["total-data-files"], json!("50"));
    assert_eq!(snapshots[49]["summary"]["total-records"], json!("100"));
    assert_eq!(snapshots[49]["summary"]["added-data-files"], json!("1"));
    assert_eq!(snapshots[49]["summary"]["operation"], json!("append"));
}

/// The summary of a snapshot records the origin generation, the run, and the view it lists.
#[test]
fn a_snapshot_summary_records_the_origin_generation_the_run_and_the_view() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    let snapshot = &catalog.table.as_ref().unwrap().metadata["snapshots"][0];
    assert_eq!(snapshot["summary"][ORIGIN_GENERATION_KEY], json!("10"));
    assert_eq!(snapshot["summary"][RUN_ID_KEY], json!(RUN));
    assert_eq!(snapshot["summary"][PIPELINE_ID_KEY], json!(PIPELINE));
    assert_eq!(snapshot["summary"][VIEW_FILES_KEY], json!("1"));
    assert_eq!(
        snapshot["summary"][VIEW_SHA256_KEY],
        json!(view_digest(&files))
    );
}

/// Publishing the same origin commit twice yields one snapshot. The second call reports
/// `AlreadyPublished` and writes nothing, and so does a call that names the same generation with another run.
#[test]
fn publishing_the_same_origin_commit_twice_yields_one_snapshot() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    let first = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert!(matches!(first, PublishOutcome::Published { .. }));
    let (objects, commits) = (store.objects.len(), catalog.commits.len());
    let second = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a2", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(second, PublishOutcome::AlreadyPublished);
    assert_eq!(
        (store.objects.len(), catalog.commits.len()),
        (objects, commits)
    );
    assert_eq!(
        catalog.table.as_ref().unwrap().metadata["snapshots"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // The generation pins the view, so another run that names the same generation writes nothing either.
    let other_run = Publication {
        run_id: "run-2",
        ..publication(10, "a3", &files, &schema)
    };
    assert_eq!(
        publish_snapshot(&mut catalog, &mut store, &other_run, TIMEOUT),
        Ok(PublishOutcome::AlreadyPublished)
    );
    assert_eq!(catalog.commits.len(), commits);
    assert_eq!(store.objects.len(), objects);
}

/// An overwrite lists every live file in one new manifest and carries nothing, whatever the table held.
#[test]
fn an_overwrite_relists_every_live_file() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let schema = schema();
    let first_view = [part(1), part(2)];
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &first_view, &schema),
        TIMEOUT,
    )
    .unwrap();
    let replaced = [part(7), part(8), part(9)];
    let overwrite = Publication {
        operation: "overwrite",
        ..publication(11, "a2", &replaced, &schema)
    };
    publish_snapshot(&mut catalog, &mut store, &overwrite, TIMEOUT).unwrap();
    let list = list_of(&store, 11, "a2");
    assert_eq!(list.len(), 1, "nothing is carried");
    assert_eq!(list[0].added_files_count, 3);
    let snapshots = catalog.table.as_ref().unwrap().metadata["snapshots"].clone();
    assert_eq!(snapshots[1]["summary"]["operation"], json!("overwrite"));
    assert_eq!(snapshots[1]["summary"]["total-data-files"], json!("3"));
}

/// A view that is not an extension of the current snapshot's view is listed whole: a compacted origin
/// replaces its objects, and the table must not keep the replaced ones.
#[test]
fn a_rewritten_view_falls_back_to_the_full_listing() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let schema = schema();
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &[part(1), part(2)], &schema),
        TIMEOUT,
    )
    .unwrap();
    let merged = [IcebergDataFile {
        path: "gs://warehouse-bucket/data/merged.parquet".to_string(),
        record_count: 4,
        file_size_in_bytes: 2048,
        partition_day: None,
    }];
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(11, "a2", &merged, &schema),
        TIMEOUT,
    )
    .unwrap();
    let list = list_of(&store, 11, "a2");
    assert_eq!(list.len(), 1, "the earlier manifest is not kept");
    assert_eq!(list[0].added_files_count, 1);
    let snapshots = catalog.table.as_ref().unwrap().metadata["snapshots"].clone();
    assert_eq!(snapshots[1]["summary"]["operation"], json!("overwrite"));
    assert_eq!(snapshots[1]["summary"]["total-data-files"], json!("1"));
}

/// A current snapshot whose manifest list cannot be read does not stop the table: the publication
/// lists every live file instead.
#[test]
fn an_unreadable_base_falls_back_to_the_full_listing() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let schema = schema();
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &[part(1)], &schema),
        TIMEOUT,
    )
    .unwrap();
    store
        .objects
        .remove("warehouse/example_records/metadata/snap-10-a1.avro");
    let grown = [part(1), part(2)];
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(11, "a2", &grown, &schema),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(list_of(&store, 11, "a2").len(), 1);
    let snapshots = catalog.table.as_ref().unwrap().metadata["snapshots"].clone();
    assert_eq!(snapshots[1]["summary"]["operation"], json!("overwrite"));
    assert_eq!(snapshots[1]["summary"]["total-data-files"], json!("2"));
}

/// The `runnel` profile's control columns reach the table with their reserved field IDs, and a user
/// column keeps an ID counted up from 1.
#[test]
fn a_runnel_profile_table_takes_the_reserved_field_ids() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let profiled = crate::contract::with_control_columns(&schema());
    let files = [IcebergDataFile {
        path: "gs://warehouse-bucket/data/profiled.parquet".to_string(),
        record_count: 2,
        file_size_in_bytes: 1024,
        partition_day: None,
    }];
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &profiled),
        TIMEOUT,
    )
    .unwrap();
    let fields = catalog.table.as_ref().unwrap().metadata["schemas"][0]["fields"]
        .as_array()
        .unwrap()
        .clone();
    let id_of = |name: &str| {
        fields
            .iter()
            .find(|field| field["name"] == name)
            .map(|field| field["id"].as_i64().unwrap())
            .unwrap_or_else(|| panic!("{name} is a table column"))
    };
    assert_eq!(
        id_of("_runnel_raw_id"),
        runnel_formats::iceberg::RUNNEL_FIELD_ID_BASE
    );
    assert_eq!(
        id_of("_runnel_extracted_at"),
        runnel_formats::iceberg::RUNNEL_FIELD_ID_BASE + 2
    );
    assert_eq!(id_of("id"), 1);
    assert_eq!(
        id_of("_runnel_record_json"),
        runnel_formats::iceberg::RUNNEL_FIELD_ID_BASE + 5,
        "_runnel_record_json is a control column and has a reserved ID"
    );
}

/// A catalog that numbers a new table's fields 1..N in column order, whatever IDs the creation request
/// carried. The run wrote its Parquet with the IDs the request carried, so such a table disagrees with it.
#[derive(Default)]
struct RenumberingCatalog(FakeCatalog);
impl IcebergCatalog for RenumberingCatalog {
    fn ensure_namespace(&mut self, namespace: &str, timeout: Duration) -> Result<(), CatalogError> {
        self.0.ensure_namespace(namespace, timeout)
    }
    fn load_table(
        &mut self,
        namespace: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError> {
        self.0.load_table(namespace, table, timeout)
    }
    fn create_table(
        &mut self,
        namespace: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        timeout: Duration,
    ) -> Result<LoadedTable, CatalogError> {
        let mut renumbered = schema.clone();
        for (index, field) in renumbered["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            field["id"] = json!(index + 1);
        }
        self.0.create_table(
            namespace,
            table,
            location,
            &renumbered,
            partition_spec,
            timeout,
        )
    }
    fn commit(
        &mut self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
        timeout: Duration,
    ) -> Result<CommitOutcome, CatalogError> {
        self.0
            .commit(namespace, table, requirements, updates, timeout)
    }
}

/// `(name, field ID)` of each field of a struct schema, in column order.
fn ids_of(schema: &Value) -> Vec<(String, i64)> {
    schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| {
            (
                field["name"].as_str().unwrap().to_owned(),
                field["id"].as_i64().unwrap(),
            )
        })
        .collect()
}

/// A run creates its table before it writes, and writes its Parquet with the field IDs the catalog holds for
/// it. A catalog that renumbers a new table therefore gives the run's files the IDs the table declares, and
/// the snapshot that commits over them keeps those IDs. Before the table was created first, the run's files
/// carried the IDs of the request, and a renumbering catalog left their `_runnel_*` columns NULL.
#[test]
fn a_catalog_that_renumbers_a_new_table_is_never_committed_over_the_runs_files() {
    let (mut catalog, mut store) = (RenumberingCatalog::default(), FakeStore::default());
    let profiled = crate::contract::with_control_columns(&schema());
    let files = [IcebergDataFile {
        path: "gs://warehouse-bucket/data/renumbered.parquet".to_string(),
        record_count: 2,
        file_size_in_bytes: 1024,
        partition_day: None,
    }];
    // The run, before it writes: the table is created, and the run's sink takes its IDs.
    let created = ensure_table(
        &mut catalog,
        "raw",
        "example_records",
        &profiled,
        None,
        TIMEOUT,
    )
    .unwrap();
    let mut run_ids = runnel_formats::iceberg::IcebergFieldIds::from_metadata(&created.metadata);
    let written =
        ids_of(&runnel_formats::iceberg::iceberg_schema_with_ids(&profiled, &mut run_ids).unwrap());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &profiled),
        TIMEOUT,
    )
    .expect("the run's snapshot publishes");
    let table = catalog.0.table.as_ref().unwrap().metadata["schemas"][0].clone();
    assert_eq!(
        ids_of(&table),
        written,
        "the table declares other field IDs than the run's Parquet carries"
    );
}

/// A run that fails after it created the table leaves an empty table. The next run loads that table, with the
/// same field IDs, creates nothing, and its first publication is an ordinary first snapshot.
#[test]
fn a_run_that_fails_after_creating_the_table_leaves_an_empty_table_the_next_run_appends_to() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let profiled = crate::contract::with_control_columns(&schema());
    let created = ensure_table(
        &mut catalog,
        "raw",
        "example_records",
        &profiled,
        None,
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(catalog.created_specs.len(), 1);
    // The first run fails here, before any publication. The next run starts:
    let next = ensure_table(
        &mut catalog,
        "raw",
        "example_records",
        &profiled,
        None,
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(
        catalog.created_specs.len(),
        1,
        "the next run creates nothing"
    );
    assert_eq!(
        runnel_formats::iceberg::IcebergFieldIds::from_metadata(&next.metadata),
        runnel_formats::iceberg::IcebergFieldIds::from_metadata(&created.metadata),
        "the next run takes the first run's field IDs"
    );
    assert_eq!(catalog.main(), None, "the failed run published nothing");
    let files = [IcebergDataFile {
        path: "gs://warehouse-bucket/data/second-run.parquet".to_string(),
        record_count: 2,
        file_size_in_bytes: 1024,
        partition_day: None,
    }];
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a2", &files, &profiled),
        TIMEOUT,
    )
    .expect("the next run publishes");
    assert!(
        matches!(outcome, PublishOutcome::Published { relist: None, .. }),
        "the first snapshot after a failed run lists every file, as a first snapshot does: {outcome:?}"
    );
    assert_eq!(catalog.main(), Some(10));
}

/// A view of `count` one-record files, in view order.
fn view_of(count: usize) -> Vec<IcebergDataFile> {
    (0..count)
        .map(|index| IcebergDataFile {
            path: format!("gs://warehouse-bucket/data/part-{index:05}.parquet"),
            record_count: 1,
            file_size_in_bytes: 1024,
            partition_day: None,
        })
        .collect()
}

/// The catalog's record of snapshot `id`, in the table's metadata.
fn snapshot_record(catalog: &FakeCatalog, id: i64) -> Value {
    catalog.table.as_ref().unwrap().metadata["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|snapshot| snapshot["snapshot-id"] == id)
        .unwrap()
        .clone()
}

/// The number of manifests the manifest list of snapshot `id` names.
fn carried_entries(store: &FakeStore, catalog: &FakeCatalog, id: i64) -> usize {
    let uri = snapshot_record(catalog, id)["manifest-list"]
        .as_str()
        .unwrap()
        .to_owned();
    let (_, path) = split_location(&uri, LocationScheme::Gs).unwrap();
    decode_manifest_list(&store.objects[path]).unwrap().len()
}

fn operation_of(catalog: &FakeCatalog, id: i64) -> String {
    snapshot_record(catalog, id)["summary"]["operation"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Publish the view of `count` files as origin generation `count`, an append over the last. Returns why
/// the publication listed every file, when it did.
fn publish_generation(
    catalog: &mut FakeCatalog,
    store: &mut FakeStore,
    generation: usize,
) -> Option<RelistReason> {
    let (files, schema) = (view_of(generation), schema());
    relist_of(publish_snapshot(
        catalog,
        store,
        &publication(
            generation as u64,
            &format!("a{generation}"),
            &files,
            &schema,
        ),
        TIMEOUT,
    ))
}

/// The reason a publication listed every file, from its outcome.
fn relist_of(outcome: Result<PublishOutcome, PublishError>) -> Option<RelistReason> {
    match outcome {
        Ok(PublishOutcome::Published { relist, .. }) => relist,
        other => panic!("expected a published snapshot, got {other:?}"),
    }
}

#[test]
fn each_full_listing_reports_the_reason_it_relisted() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let schema = schema();
    let publish =
        |catalog: &mut FakeCatalog, store: &mut FakeStore, id: u64, files: &[IcebergDataFile]| {
            relist_of(publish_snapshot(
                catalog,
                store,
                &publication(id, &format!("a{id}"), files, &schema),
                TIMEOUT,
            ))
        };
    // The first publication lists its file by design, and an append carries the list: neither relists.
    assert_eq!(publish(&mut catalog, &mut store, 1, &view_of(1)), None);
    assert_eq!(publish(&mut catalog, &mut store, 2, &view_of(2)), None);
    // A manifest list the read cap refuses cannot be carried.
    let uri = snapshot_record(&catalog, 2)["manifest-list"]
        .as_str()
        .unwrap()
        .to_owned();
    let (_, path) = split_location(&uri, LocationScheme::Gs).unwrap();
    store
        .objects
        .insert(path.to_owned(), vec![0; MAX_MANIFEST_LIST_BYTES + 1]);
    assert_eq!(
        publish(&mut catalog, &mut store, 3, &view_of(3)),
        Some(RelistReason::ManifestListUnreadable)
    );
    // A view that changed under the published prefix was rewritten at the origin.
    let mut rewritten = view_of(4);
    rewritten[0].path = "gs://warehouse-bucket/data/rewritten.parquet".to_string();
    assert_eq!(
        publish(&mut catalog, &mut store, 4, &rewritten),
        Some(RelistReason::ViewRewritten)
    );
    // A current snapshot that records no view digest cannot be shown to be this view's prefix.
    let snapshots = catalog.table.as_mut().unwrap().metadata["snapshots"]
        .as_array_mut()
        .unwrap();
    let four = snapshots
        .iter_mut()
        .find(|snapshot| snapshot["snapshot-id"] == 4)
        .unwrap();
    four["summary"]
        .as_object_mut()
        .unwrap()
        .remove(VIEW_SHA256_KEY);
    assert_eq!(
        publish(&mut catalog, &mut store, 5, &view_of(5)),
        Some(RelistReason::NoViewDigest)
    );
}

#[test]
fn appends_regroup_at_the_carry_limit_so_the_list_never_nears_the_read_cap() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    // Without a regroup the list would gain one entry per append, so after about 4,000 appends
    // it would pass the 1 MiB read cap. Over 1,300 appends it regroups at 257, 513, 769, 1,025
    // and 1,281, and each regroup is followed by an append that carries the list again.
    let publications = 1_300;
    let expected: Vec<usize> = (0..)
        .map(|regroup| 257 + 256 * regroup)
        .take_while(|generation| *generation <= publications)
        .collect();
    let mut regroups = Vec::new();
    for generation in 1..=publications {
        let relist = publish_generation(&mut catalog, &mut store, generation);
        let id = generation as i64;
        if operation_of(&catalog, id) == "overwrite" {
            assert_eq!(relist, Some(RelistReason::CarryLimit), "a planned regroup");
            regroups.push(generation);
            assert_eq!(
                carried_entries(&store, &catalog, id),
                1,
                "a regroup lists one manifest"
            );
        }
        assert!(carried_entries(&store, &catalog, id) <= MAX_CARRIED_MANIFESTS);
    }
    assert_eq!(regroups, expected);
    // The append after the last regroup reuses the list instead of relisting.
    let last = *expected.last().unwrap();
    assert_eq!(operation_of(&catalog, last as i64 + 1), "append");
    assert_eq!(carried_entries(&store, &catalog, last as i64 + 1), 2);
}

#[test]
fn a_manifest_list_over_the_read_cap_is_relisted_and_the_next_append_reuses_it() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    for generation in 1..=3 {
        publish_generation(&mut catalog, &mut store, generation);
    }
    // The stored list of snapshot 3 is now over the read cap, so the next append cannot read it.
    let uri = snapshot_record(&catalog, 3)["manifest-list"]
        .as_str()
        .unwrap()
        .to_owned();
    let (_, path) = split_location(&uri, LocationScheme::Gs).unwrap();
    store
        .objects
        .insert(path.to_owned(), vec![0; MAX_MANIFEST_LIST_BYTES + 1]);
    publish_generation(&mut catalog, &mut store, 4);
    assert_eq!(operation_of(&catalog, 4), "overwrite");
    assert_eq!(carried_entries(&store, &catalog, 4), 1);
    publish_generation(&mut catalog, &mut store, 5);
    assert_eq!(operation_of(&catalog, 5), "append");
    assert_eq!(carried_entries(&store, &catalog, 5), 2);
}

#[test]
fn expiry_keeps_main_and_the_newest_snapshots_and_asserts_main() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    for generation in 1..=5 {
        publish_generation(&mut catalog, &mut store, generation);
    }
    let outcome = expire_snapshots(&mut catalog, "raw", "example_records", 2, TIMEOUT).unwrap();
    assert!(matches!(
        outcome,
        MaintenanceOutcome::Expired { removed: 3, .. }
    ));
    assert_eq!(snapshot_ids_of(&catalog), [4, 5]);
    assert_eq!(catalog.main(), Some(5));
    assert_eq!(
        catalog.commits.last().unwrap()[0],
        json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 5})
    );
    // Expiry removes references only: the next append still carries the kept list.
    publish_generation(&mut catalog, &mut store, 6);
    assert_eq!(operation_of(&catalog, 6), "append");
    assert_eq!(carried_entries(&store, &catalog, 6), 6);
}

#[test]
fn expiry_keeps_the_snapshots_that_tags_and_other_branches_name() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    for generation in 1..=6 {
        publish_generation(&mut catalog, &mut store, generation);
    }
    let refs = &mut catalog.table.as_mut().unwrap().metadata["refs"];
    refs["release-1"] = json!({"snapshot-id": 1, "type": "tag"});
    refs["audit"] = json!({"snapshot-id": 2, "type": "branch"});
    // A tag on a snapshot the newest-two rule keeps anyway counts once.
    refs["latest"] = json!({"snapshot-id": 6, "type": "tag"});

    let outcome = expire_snapshots(&mut catalog, "raw", "example_records", 2, TIMEOUT).unwrap();
    assert!(matches!(
        outcome,
        MaintenanceOutcome::Expired { removed: 2, .. }
    ));
    assert_eq!(snapshot_ids_of(&catalog), [1, 2, 5, 6]);
    let requirements = catalog.commits.last().unwrap();
    assert_eq!(
        requirements[0],
        json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 6}),
        "main stays the first requirement"
    );
    assert_eq!(requirements.len(), 4, "every other ref is asserted too");
}

#[test]
fn a_table_that_was_never_published_has_nothing_to_expire() {
    let mut catalog = FakeCatalog::default();
    assert_eq!(
        expire_snapshots(&mut catalog, "raw", "example_records", 2, TIMEOUT),
        Ok(MaintenanceOutcome::NotPublished)
    );
    assert!(catalog.commits.is_empty(), "nothing is committed");
}

#[test]
fn expiry_refuses_a_ref_without_a_snapshot_id() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    for generation in 1..=4 {
        publish_generation(&mut catalog, &mut store, generation);
    }
    catalog.table.as_mut().unwrap().metadata["refs"]["broken"] = json!({"type": "tag"});
    assert_eq!(
        expire_snapshots(&mut catalog, "raw", "example_records", 1, TIMEOUT),
        Err(PublishError::Catalog(CatalogError::InvalidResponse))
    );
    assert_eq!(snapshot_ids_of(&catalog), [1, 2, 3, 4]);
}

#[test]
fn a_rerun_of_expiry_with_nothing_to_expire_commits_nothing() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    for generation in 1..=3 {
        publish_generation(&mut catalog, &mut store, generation);
    }
    expire_snapshots(&mut catalog, "raw", "example_records", 2, TIMEOUT).unwrap();
    let commits = catalog.commits.len();
    assert_eq!(
        expire_snapshots(&mut catalog, "raw", "example_records", 2, TIMEOUT),
        Ok(MaintenanceOutcome::Unchanged)
    );
    assert_eq!(
        catalog.commits.len(),
        commits,
        "no commit when nothing expires"
    );
}

#[test]
fn expiry_refuses_when_main_moved_and_removes_nothing() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    for generation in 1..=4 {
        publish_generation(&mut catalog, &mut store, generation);
    }
    catalog.fail_next_commit = Some((CatalogError::Conflict, false));
    assert_eq!(
        expire_snapshots(&mut catalog, "raw", "example_records", 1, TIMEOUT),
        Err(PublishError::Stale)
    );
    assert_eq!(snapshot_ids_of(&catalog), [1, 2, 3, 4]);
}

/// A catalog where another writer expires the same snapshots between this process's read and its commit. The
/// commit is refused with a 409, and the reread shows the references already gone.
struct WinnerFirst {
    inner: FakeCatalog,
    removed_by_winner: Vec<i64>,
}
impl IcebergCatalog for WinnerFirst {
    fn ensure_namespace(&mut self, namespace: &str, timeout: Duration) -> Result<(), CatalogError> {
        self.inner.ensure_namespace(namespace, timeout)
    }
    fn load_table(
        &mut self,
        namespace: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError> {
        self.inner.load_table(namespace, table, timeout)
    }
    fn create_table(
        &mut self,
        namespace: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        timeout: Duration,
    ) -> Result<LoadedTable, CatalogError> {
        self.inner
            .create_table(namespace, table, location, schema, partition_spec, timeout)
    }
    fn commit(
        &mut self,
        _namespace: &str,
        _table: &str,
        _requirements: Vec<Value>,
        _updates: Vec<Value>,
        _timeout: Duration,
    ) -> Result<CommitOutcome, CatalogError> {
        let removed = self.removed_by_winner.clone();
        let table = self.inner.table.as_mut().expect("a published table");
        table.metadata["snapshots"]
            .as_array_mut()
            .expect("snapshots")
            .retain(|snapshot| !removed.contains(&snapshot["snapshot-id"].as_i64().unwrap()));
        Err(CatalogError::Conflict)
    }
}

/// A 409 is definitive: this process's commit did not apply. When the references it meant to expire are
/// already gone, another writer removed them. The outcome must not report that this process expired them.
#[test]
fn expiry_refused_by_a_409_does_not_report_removals_another_writer_made() {
    let mut catalog = WinnerFirst {
        inner: FakeCatalog::default(),
        removed_by_winner: vec![1, 2, 3],
    };
    let mut store = FakeStore::default();
    for generation in 1..=4 {
        publish_generation(&mut catalog.inner, &mut store, generation);
    }
    let outcome = expire_snapshots(&mut catalog, "raw", "example_records", 1, TIMEOUT);
    assert_eq!(
        outcome,
        Ok(MaintenanceOutcome::Unchanged),
        "nothing is left to expire, so the refused commit removed nothing"
    );
}

/// The same 409, but another writer removed only snapshot 1. Snapshots 2 and 3 are still to expire, so this
/// process's commit did not apply and the next run must retry.
#[test]
fn expiry_refused_by_a_409_is_stale_while_references_remain_to_expire() {
    let mut catalog = WinnerFirst {
        inner: FakeCatalog::default(),
        removed_by_winner: vec![1],
    };
    let mut store = FakeStore::default();
    for generation in 1..=4 {
        publish_generation(&mut catalog.inner, &mut store, generation);
    }
    assert_eq!(
        expire_snapshots(&mut catalog, "raw", "example_records", 1, TIMEOUT),
        Err(PublishError::Stale)
    );
    assert_eq!(snapshot_ids_of(&catalog.inner), [2, 3, 4]);
}

#[test]
fn expiry_needs_a_positive_retention() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    publish_generation(&mut catalog, &mut store, 1);
    let commits = catalog.commits.len();
    assert_eq!(
        expire_snapshots(&mut catalog, "raw", "example_records", 0, TIMEOUT),
        Err(PublishError::Invalid)
    );
    assert_eq!(
        catalog.commits.len(),
        commits,
        "an invalid retention commits nothing"
    );
}

#[test]
fn enabling_the_runnel_profile_on_an_existing_table_keeps_later_publications_working() {
    // Enabling the profile adds its columns as optional, because the table already holds rows;
    // the profile then requires them. Later publications must still succeed.
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, plain) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &plain),
        TIMEOUT,
    )
    .unwrap();
    let profiled = crate::contract::with_control_columns(&plain);
    for (generation, attempt) in [(11, "a2"), (12, "a3")] {
        assert_eq!(
            publish_snapshot(
                &mut catalog,
                &mut store,
                &publication(generation, attempt, &files, &profiled),
                TIMEOUT
            ),
            Ok(PublishOutcome::Published {
                metadata_location: "gs://warehouse-bucket/warehouse/t/metadata/new.metadata.json"
                    .to_string(),
                relist: None,
            }),
            "publication {generation} of the profiled schema"
        );
    }
    assert_eq!(catalog.main(), Some(12));
}

#[test]
fn a_required_column_of_the_table_may_not_become_optional() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, plain) = (files(2), schema());
    let profiled = crate::contract::with_control_columns(&plain);
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &profiled),
        TIMEOUT,
    )
    .unwrap();
    // The table holds `_runnel_raw_id` as required; the desired schema keeps the column optional.
    let mut optional_raw_id = profiled.clone();
    optional_raw_id["required"] = json!(
        profiled["required"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|name| *name != "_runnel_raw_id")
            .cloned()
            .collect::<Vec<_>>()
    );
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(11, "a2", &files, &optional_raw_id),
            TIMEOUT
        ),
        Err(PublishError::SchemaChange),
        "a required column must not become optional"
    );
    assert_eq!(
        catalog.main(),
        Some(10),
        "the refused publication did not move main"
    );
}

#[test]
fn a_column_the_table_holds_and_the_desired_schema_drops_is_refused() {
    // The doc names a removed column as a schema change. Dropping it silently would leave the
    // table's schema without a column its data files still hold.
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, plain) = (files(2), schema());
    let profiled = crate::contract::with_control_columns(&plain);
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &profiled),
        TIMEOUT,
    )
    .unwrap();
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(11, "a2", &files, &plain),
            TIMEOUT
        ),
        Err(PublishError::SchemaChange),
        "the profile's columns may not be dropped"
    );
    assert_eq!(catalog.main(), Some(10));
    assert_eq!(
        catalog.table.as_ref().unwrap().metadata["current-schema-id"],
        json!(0),
        "the table keeps its schema"
    );
}

#[test]
fn a_generation_published_with_another_view_is_refused_and_a_repeat_is_not() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    let commits = catalog.commits.len();
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(10, "a2", &files, &schema),
            TIMEOUT
        ),
        Ok(PublishOutcome::AlreadyPublished),
        "the same view under the same generation is the same origin commit"
    );
    let other_view = self::files(3);
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(10, "a3", &other_view, &schema),
            TIMEOUT
        ),
        Err(PublishError::ViewMismatch),
        "the same generation with a different view is refused"
    );
    assert_eq!(
        catalog.commits.len(),
        commits,
        "nothing is committed for either call"
    );
    assert_eq!(
        PublishError::ViewMismatch.code(),
        "RNL-ICEBERG-PUBLICATION-VIEW-MISMATCH"
    );
}

#[test]
fn a_table_that_is_not_format_version_2_is_refused_before_any_write() {
    let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
    let (files, schema) = (files(2), schema());
    publish_snapshot(
        &mut catalog,
        &mut store,
        &publication(10, "a1", &files, &schema),
        TIMEOUT,
    )
    .unwrap();
    catalog.table.as_mut().unwrap().metadata["format-version"] = json!(3);
    let (objects, commits) = (store.objects.len(), catalog.commits.len());
    assert_eq!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &publication(11, "a2", &files, &schema),
            TIMEOUT
        ),
        Err(PublishError::FormatVersion)
    );
    assert_eq!(store.objects.len(), objects, "nothing is written");
    assert_eq!(catalog.commits.len(), commits, "nothing is committed");
    assert_eq!(
        PublishError::FormatVersion.code(),
        "RNL-ICEBERG-PUBLICATION-FORMAT-VERSION"
    );
}

/// The IDs of the snapshots in the catalog's metadata, in ascending order.
fn snapshot_ids_of(catalog: &FakeCatalog) -> Vec<i64> {
    let mut ids = snapshot_ids(&catalog.table.as_ref().unwrap().metadata);
    ids.sort_unstable();
    ids
}

mod diff_publication {
    use super::*;
    use runnel_formats::iceberg::{decode_data_manifest, decode_manifest_list};

    fn diff_pub<'a>(
        snapshot_id: u64,
        attempt: &'a str,
        files: &'a [IcebergDataFile],
        schema: &'a Value,
    ) -> Publication<'a> {
        Publication {
            diff: true,
            ..publication(snapshot_id, attempt, files, schema)
        }
    }

    fn file(path: &str, rows: i64) -> IcebergDataFile {
        IcebergDataFile {
            path: path.to_owned(),
            record_count: rows,
            file_size_in_bytes: 1024,
            partition_day: None,
        }
    }

    fn snapshot_of(catalog: &FakeCatalog, id: i64) -> &Value {
        catalog.table.as_ref().unwrap().metadata["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["snapshot-id"] == json!(id))
            .unwrap()
    }

    fn strip_bucket(path: &str) -> &str {
        path.strip_prefix("gs://warehouse-bucket/").unwrap()
    }

    #[test]
    fn new_keys_only_publishes_append_and_unchanged_publishes_nothing() {
        let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
        let schema = schema();
        let f1 = file("gs://warehouse-bucket/data/p1.parquet", 2);
        let f2 = file("gs://warehouse-bucket/data/p2.parquet", 3);
        let f3 = file("gs://warehouse-bucket/data/p3.parquet", 4);

        // Snapshot 1: initial two files -> append listing p1, p2.
        let view1 = vec![f1.clone(), f2.clone()];
        let out1 = publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(1, "a1", &view1, &schema),
            TIMEOUT,
        )
        .unwrap();
        assert!(matches!(
            out1,
            PublishOutcome::Published { relist: None, .. }
        ));

        // Unchanged generation -> AlreadyPublished, zero writes and zero catalog commits.
        let commits_before = catalog.commits.len();
        let written_before = store.written;
        let unchanged = publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(2, "a2", &view1, &schema),
            TIMEOUT,
        )
        .unwrap();
        assert_eq!(unchanged, PublishOutcome::AlreadyPublished);
        assert_eq!(catalog.commits.len(), commits_before);
        assert_eq!(store.written, written_before);

        // New keys only: p3 added, p1+p2 kept -> append listing only p3 and carrying manifest 1.
        let view2 = vec![f1, f2, f3];
        let out2 = publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(3, "a3", &view2, &schema),
            TIMEOUT,
        )
        .unwrap();
        assert!(matches!(
            out2,
            PublishOutcome::Published { relist: None, .. }
        ));
        let s3 = snapshot_of(&catalog, 3);
        assert_eq!(s3["summary"]["operation"], json!("append"));
        assert_eq!(s3["summary"]["added-data-files"], json!("1"));
        assert_eq!(s3["summary"]["added-records"], json!("4"));
        assert!(s3["summary"].get("deleted-data-files").is_none());
        assert_eq!(s3["summary"]["total-data-files"], json!("3"));
        assert_eq!(s3["summary"]["total-records"], json!("9"));

        let list3 = decode_manifest_list(
            &store.objects[strip_bucket(s3["manifest-list"].as_str().unwrap())],
        )
        .unwrap();
        assert_eq!(list3.len(), 2);
        assert_eq!(list3[0].added_snapshot_id, 1);
        assert_eq!(list3[1].added_snapshot_id, 3);
        let m3 =
            decode_data_manifest(&store.objects[strip_bucket(&list3[1].manifest_path)]).unwrap();
        assert_eq!(m3.len(), 1);
        assert_eq!(m3[0].file.path, "gs://warehouse-bucket/data/p3.parquet");
    }

    #[test]
    fn replacing_one_object_publishes_overwrite_with_existing_and_drops_empty_manifest() {
        let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
        let schema = schema();
        let f1 = file("gs://warehouse-bucket/data/p1.parquet", 2);
        let f2 = file("gs://warehouse-bucket/data/p2.parquet", 3);
        let f3 = file("gs://warehouse-bucket/data/p3.parquet", 4);
        let f4 = file("gs://warehouse-bucket/data/p4.parquet", 5);

        // s1 adds [p1, p2] in manifest-1; s2 adds [p3] in manifest-2.
        publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(1, "a1", &[f1.clone(), f2.clone()], &schema),
            TIMEOUT,
        )
        .unwrap();
        publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(2, "a2", &[f1.clone(), f2.clone(), f3.clone()], &schema),
            TIMEOUT,
        )
        .unwrap();

        // s3 drops p2 (in manifest-1, leaving p1) and drops p3 (all of manifest-2), adds p4.
        let out3 = publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(3, "a3", &[f1.clone(), f4.clone()], &schema),
            TIMEOUT,
        )
        .unwrap();
        assert!(matches!(
            out3,
            PublishOutcome::Published { relist: None, .. }
        ));
        let s3 = snapshot_of(&catalog, 3);
        assert_eq!(s3["summary"]["operation"], json!("overwrite"));
        assert_eq!(s3["summary"]["added-data-files"], json!("1"));
        assert_eq!(s3["summary"]["added-records"], json!("5"));
        assert_eq!(s3["summary"]["deleted-data-files"], json!("2"));
        assert_eq!(s3["summary"]["deleted-records"], json!("7"));
        assert_eq!(s3["summary"]["total-data-files"], json!("2"));
        assert_eq!(s3["summary"]["total-records"], json!("7"));

        let list3 = decode_manifest_list(
            &store.objects[strip_bucket(s3["manifest-list"].as_str().unwrap())],
        )
        .unwrap();
        // manifest-2 had only p3 and is dropped; manifest-1 is rewritten as EXISTING (p1 only); plus added (p4).
        assert_eq!(list3.len(), 2);
        assert_eq!(list3[0].added_files_count, 0);
        assert_eq!(list3[0].existing_files_count, 1);
        assert_eq!(list3[0].deleted_files_count, 0);
        let rewritten =
            decode_data_manifest(&store.objects[strip_bucket(&list3[0].manifest_path)]).unwrap();
        assert_eq!(rewritten.len(), 1);
        assert_eq!(rewritten[0].snapshot_id, 1);
        assert_eq!(rewritten[0].sequence_number, 1);
        assert_eq!(rewritten[0].file.path, f1.path);
    }

    #[test]
    fn failed_diff_publication_is_caught_up_by_the_next_run() {
        let (mut catalog, mut store) = (FakeCatalog::default(), FakeStore::default());
        let schema = schema();
        let f1 = file("gs://warehouse-bucket/data/p1.parquet", 2);
        let f2 = file("gs://warehouse-bucket/data/p2.parquet", 3);
        let f3 = file("gs://warehouse-bucket/data/p3.parquet", 5);
        let f4 = file("gs://warehouse-bucket/data/p4.parquet", 7);

        publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(1, "a1", &[f1.clone(), f2.clone()], &schema),
            TIMEOUT,
        )
        .unwrap();

        // Generation 2 (dropped p2, added p3) fails catalog commit -> table stays at snapshot 1.
        catalog.fail_next_commit = Some((CatalogError::Conflict, false));
        assert_eq!(
            publish_snapshot(
                &mut catalog,
                &mut store,
                &diff_pub(2, "a2", &[f1.clone(), f3.clone()], &schema),
                TIMEOUT,
            ),
            Err(PublishError::Stale)
        );
        assert_eq!(catalog.main(), Some(1));

        // Generation 3 (adds p4) catches up from snapshot 1 -> p2 removed, p3+p4 added.
        publish_snapshot(
            &mut catalog,
            &mut store,
            &diff_pub(3, "a3", &[f1, f3, f4], &schema),
            TIMEOUT,
        )
        .unwrap();
        assert_eq!(catalog.main(), Some(3));
        let s3 = snapshot_of(&catalog, 3);
        assert_eq!(s3["parent-snapshot-id"], json!(1));
        assert_eq!(s3["summary"]["operation"], json!("overwrite"));
        assert_eq!(s3["summary"]["added-data-files"], json!("2"));
        assert_eq!(s3["summary"]["added-records"], json!("12"));
        assert_eq!(s3["summary"]["deleted-data-files"], json!("1"));
        assert_eq!(s3["summary"]["deleted-records"], json!("3"));
        assert_eq!(s3["summary"]["total-data-files"], json!("3"));
        assert_eq!(s3["summary"]["total-records"], json!("14"));
    }
}

/// `publication` for an S3 destination.
fn s3_publication<'a>(
    snapshot_id: u64,
    attempt: &'a str,
    files: &'a [IcebergDataFile],
    schema: &'a Value,
) -> Publication<'a> {
    Publication {
        scheme: LocationScheme::S3,
        ..publication(snapshot_id, attempt, files, schema)
    }
}

/// A table in an S3 bucket takes the same publication as a gs:// one: the manifests are written under the
/// table's prefix and name their files with the s3:// scheme the destination writes.
#[test]
fn an_s3_destination_publishes_to_a_table_in_its_bucket() {
    let schema = schema();
    let s3_files = vec![IcebergDataFile {
        path: "s3://warehouse-bucket/data/part-00000.parquet".to_owned(),
        record_count: 2,
        file_size_in_bytes: 1024,
        partition_day: None,
    }];
    let (mut catalog, mut store) = (
        FakeCatalog {
            default_location: Some("s3://warehouse-bucket/warehouse".to_owned()),
            ..FakeCatalog::default()
        },
        FakeStore::default(),
    );
    assert!(matches!(
        publish_snapshot(
            &mut catalog,
            &mut store,
            &s3_publication(10, "a1", &s3_files, &schema),
            TIMEOUT
        ),
        Ok(PublishOutcome::Published { .. })
    ));
    assert!(
        store
            .objects
            .keys()
            .all(|path| path.starts_with("warehouse/example_records/")),
        "{:?}",
        store.objects.keys().collect::<Vec<_>>()
    );
    let list = snapshot_record(&catalog, 10)["manifest-list"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(list.starts_with("s3://warehouse-bucket/warehouse/example_records/"));
    // The next append reads the first snapshot's manifest list back through the same scheme.
    let more = vec![
        s3_files[0].clone(),
        IcebergDataFile {
            path: "s3://warehouse-bucket/data/part-00001.parquet".to_owned(),
            ..s3_files[0].clone()
        },
    ];
    let outcome = publish_snapshot(
        &mut catalog,
        &mut store,
        &s3_publication(11, "a2", &more, &schema),
        TIMEOUT,
    );
    assert!(
        matches!(outcome, Ok(PublishOutcome::Published { relist: None, .. })),
        "{outcome:?}"
    );
}

/// A catalog may name an S3 location `s3a://`; the publication accepts it for an S3 destination only.
#[test]
fn locations_are_checked_against_the_destination_scheme() {
    let table = |location: &str| LoadedTable {
        metadata_location: String::new(),
        metadata: json!({"location": location}),
    };
    assert_eq!(
        check_table_bucket(&table("s3://b/t"), LocationScheme::S3, "b"),
        Ok(())
    );
    assert_eq!(
        check_table_bucket(&table("s3a://b/t"), LocationScheme::S3, "b"),
        Ok(())
    );
    assert_eq!(
        check_table_bucket(&table("s3://other/t"), LocationScheme::S3, "b"),
        Err(PublishError::LocationBucket)
    );
    for (location, scheme) in [
        ("gs://b/t", LocationScheme::S3),
        ("s3://b/t", LocationScheme::Gs),
        ("s3a://b/t", LocationScheme::Gs),
        ("abfss://b/t", LocationScheme::S3),
        ("b/t", LocationScheme::S3),
        ("s3://b/../t", LocationScheme::S3),
    ] {
        assert_eq!(
            check_table_bucket(&table(location), scheme, "b"),
            Err(PublishError::Catalog(CatalogError::InvalidResponse)),
            "{location} for {scheme:?}"
        );
    }
    assert_eq!(
        split_location("s3a://b/x/y", LocationScheme::S3),
        Some(("b", "x/y"))
    );
    assert_eq!(
        split_location("s3://b", LocationScheme::S3),
        Some(("b", ""))
    );
    assert_eq!(split_location("gs://b/x", LocationScheme::S3), None);
}
