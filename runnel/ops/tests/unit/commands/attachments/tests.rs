use super::*;
use runnel_core::commit::{CasResult, CommitControlPort, CommitError, VersionedObject};
use std::time::Duration;

struct Store {
    pointer: VersionedObject,
    reads: usize,
}
impl CommitControlPort for Store {
    fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        self.reads += 1;
        Ok(Some(self.pointer.clone()))
    }
    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        panic!("inventory must never write")
    }
    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        panic!("inventory must never write")
    }
}
fn args() -> InventoryArgs {
    InventoryArgs {
        connection: PathBuf::from("unused.yaml"),
        bucket: "bucket".into(),
        prefix: String::new(),
        connection_id: "connection".into(),
        stream: "[null,\"contacts\"]".into(),
        pointer_generation: 5,
        descriptor: PathBuf::from("unused"),
        format: "parquet".into(),
        max_objects: 10,
        max_object_bytes: 4096,
        max_input_bytes: 4096,
        max_rows: 10,
        memory_bytes: 4_194_304,
        max_summary_bytes: 4096,
        timeout_seconds: 10,
    }
}
fn descriptor() -> runnel_core::attachments::AttachmentDescriptor {
    runnel_core::attachments::AttachmentDescriptor {
        resource: "images".into(),
        parent_id: vec!["id".into()],
        declared_count: None,
        collection: runnel_core::attachments::Collection::Unavailable,
        max_items_per_parent: 10,
        max_item_bytes: 1024,
    }
}
#[test]
fn changed_pointer_fails_before_view_reads_or_output() {
    let mut store = Store {
        pointer: VersionedObject {
            generation: 4,
            bytes: vec![],
        },
        reads: 0,
    };
    assert!(matches!(
        inventory_with(&mut store, &args(), &descriptor()),
        Err("attachments_pointer_changed")
    ));
    assert_eq!(store.reads, 1);
}
#[test]
fn missing_committed_stream_fails_without_writes() {
    let pointer = runnel_core::commit::CommitPointer {
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        ..Default::default()
    };
    let mut store = Store {
        pointer: VersionedObject {
            generation: 5,
            bytes: serde_json::to_vec(&pointer).unwrap(),
        },
        reads: 0,
    };
    assert!(matches!(
        inventory_with(&mut store, &args(), &descriptor()),
        Err("attachments_stream_missing")
    ));
    assert_eq!(store.reads, 2);
}

#[derive(Clone, Default)]
struct Output(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
impl runnel_core::execution::ObjectPort for Output {
    fn put(
        &mut self,
        _: &str,
        data: Vec<u8>,
        _: Duration,
    ) -> Result<u64, runnel_core::execution::ExecutionError> {
        *self.0.lock().unwrap() = data;
        Ok(7)
    }
}
struct FixtureStore {
    pointer: VersionedObject,
    schema: VersionedObject,
    data: Vec<u8>,
    pointer_reads: usize,
    change_pointer: bool,
    bad_generation: bool,
    bad_digest: bool,
    output_reads: usize,
}
impl CommitControlPort for FixtureStore {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        if path.ends_with("commit-pointer.json") {
            self.pointer_reads += 1;
            let mut pointer = self.pointer.clone();
            if self.change_pointer && self.pointer_reads >= 3 {
                pointer.generation += 1;
            }
            Ok(Some(pointer))
        } else if path.contains("/schemas/") {
            Ok(Some(self.schema.clone()))
        } else {
            Err(CommitError::StoreFailure)
        }
    }
    fn read_output(
        &mut self,
        reference: &runnel_core::commit::ObjectRef,
        max: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        use sha2::{Digest, Sha256};
        self.output_reads += 1;
        if self.bad_generation
            || self.bad_digest
            || reference.generation != 7
            || self.data.len() > max
            || reference.bytes != self.data.len() as u64
            || reference.sha256 != hex::encode(Sha256::digest(&self.data))
        {
            return Err(CommitError::ManifestIntegrity);
        }
        Ok(self.data.clone())
    }
    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        panic!("inventory must never write")
    }
    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        panic!("inventory must never write")
    }
}
fn fixture(
    format: &str,
    mapped: bool,
) -> (
    FixtureStore,
    InventoryArgs,
    runnel_core::attachments::AttachmentDescriptor,
) {
    use runnel_core::{execution::RecordSink, mapping::Mapper};
    let properties = if mapped {
        serde_json::json!({"id":{"type":"integer"}})
    } else {
        serde_json::json!({})
    };
    let schema =
        serde_json::json!({"type":"object", "additionalProperties":true, "properties":properties});
    let mapper = Mapper::compile_with_metadata(&schema, format).unwrap();
    let source = serde_json::json!({"id":9, "images_count":1, "images":[{"id":4,"file_size":3,
        "file_url":"https://example.test/path-canary?secret=token-canary"}]});
    let record = mapper
        .map_record_with_metadata(0, 0, &source, chrono::Utc::now(), &[])
        .unwrap();
    let output = Output::default();
    let limits = runnel_formats::BatchLimits::run_default();
    let staged = if format == "parquet" {
        let mut sink = runnel_formats::ParquetRecordSink::new(
            output.clone(),
            "base".into(),
            "connection".into(),
            "run".into(),
            "attempt".into(),
            mapper.format_schema(),
            limits,
        )
        .unwrap();
        sink.page(0, &[record]).unwrap();
        sink.finish().unwrap().objects.remove(0)
    } else {
        let mut sink = runnel_formats::AvroRecordSink::new(
            output.clone(),
            "base".into(),
            "connection".into(),
            "run".into(),
            "attempt".into(),
            mapper.format_schema(),
            limits,
        )
        .unwrap();
        sink.page(0, &[record]).unwrap();
        sink.finish().unwrap().objects.remove(0)
    };
    let mut pointer = runnel_core::commit::CommitPointer {
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        ..Default::default()
    };
    pointer.streams.insert(
        "[null,\"contacts\"]".into(),
        runnel_core::commit::StreamView {
            identity: mapper.identity(),
            objects: vec![staged.object_ref()],
            segments: vec![],
            previous_identities: Vec::new(),
            identity_reset: false,
        },
    );
    let store = FixtureStore {
        pointer: VersionedObject {
            generation: 5,
            bytes: serde_json::to_vec(&pointer).unwrap(),
        },
        schema: VersionedObject {
            generation: 8,
            bytes: serde_json::to_vec(mapper.identity_document()).unwrap(),
        },
        data: output.0.lock().unwrap().clone(),
        pointer_reads: 0,
        change_pointer: false,
        bad_generation: false,
        bad_digest: false,
        output_reads: 0,
    };
    let mut args = args();
    args.format = format.into();
    args.max_object_bytes = 1_048_576;
    args.max_input_bytes = 1_048_576;
    args.memory_bytes = 16_777_216;
    args.max_summary_bytes = 524_288;
    let descriptor = runnel_core::attachments::AttachmentDescriptor {
        resource: "images".into(),
        parent_id: vec!["id".into()],
        declared_count: Some(vec!["images_count".into()]),
        collection: runnel_core::attachments::Collection::Array {
            path: vec!["images".into()],
            item_id: vec!["id".into()],
            url: vec!["file_url".into()],
            size: Some(vec!["file_size".into()]),
            observed_version: None,
        },
        max_items_per_parent: 10,
        max_item_bytes: 1024,
    };
    (store, args, descriptor)
}
#[test]
fn pinned_inventory_reads_both_formats_and_redacts_urls() {
    for format in ["avro", "parquet"] {
        let (mut store, args, descriptor) = fixture(format, false);
        let report = inventory_with(&mut store, &args, &descriptor).unwrap();
        assert!(report.inventory_complete);
        assert!(report.provider_coverage_unverified);
        assert!(!report.binary_files_copied);
        assert_eq!(report.rows, 1);
        let json = serde_json::to_string(&report).unwrap();
        assert!(!json.contains("path-canary"));
        assert!(!json.contains("token-canary"));
        assert_eq!(store.pointer_reads, 3);
    }
}
#[test]
fn second_pass_visits_only_matching_verified_observations() {
    for format in ["avro", "parquet"] {
        let (mut store, args, descriptor) = fixture(format, false);
        let first = inventory_with(&mut store, &args, &descriptor).unwrap();
        let mut visited = 0;
        let second = inventory_pass(
            &mut store,
            &args,
            &descriptor,
            Some(&first.parents),
            &mut |_, parent| {
                visited += 1;
                assert!(
                    parent.items[0]
                        .url
                        .as_ref()
                        .unwrap()
                        .expose()
                        .contains("token-canary")
                );
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(visited, 1);
        assert_eq!(second.parents, first.parents);

        let mut changed = first.parents.clone();
        changed[0].parent_identity.push('0');
        let mut called = false;
        let result = inventory_pass(
            &mut store,
            &args,
            &descriptor,
            Some(&changed),
            &mut |_, _| {
                called = true;
                Ok(())
            },
        );
        assert!(matches!(result, Err("attachments_snapshot_changed")));
        assert!(!called);

        let result = inventory_pass(
            &mut store,
            &args,
            &descriptor,
            Some(&first.parents),
            &mut |store, _| {
                store.change_pointer = true;
                Ok(())
            },
        );
        assert!(matches!(result, Err("attachments_pointer_changed")));
    }
}
#[test]
fn mapped_user_columns_are_rejected_before_reading_either_format() {
    for format in ["avro", "parquet"] {
        let (mut store, args, descriptor) = fixture(format, true);
        assert!(matches!(
            inventory_with(&mut store, &args, &descriptor),
            Err("attachments_schema_unsupported")
        ));
        assert_eq!(store.output_reads, 0);
    }
}
#[test]
fn corrupt_generation_or_digest_and_changed_pointer_fail_closed() {
    for mutation in 0..3 {
        let (mut store, args, descriptor) = fixture("parquet", false);
        match mutation {
            0 => store.bad_generation = true,
            1 => store.bad_digest = true,
            _ => store.change_pointer = true,
        }
        assert!(inventory_with(&mut store, &args, &descriptor).is_err());
    }
}
#[test]
fn budgets_reject_before_oversized_inventory_is_constructed() {
    let (mut store, mut args, descriptor) = fixture("parquet", false);
    args.max_summary_bytes = 1;
    assert!(matches!(
        inventory_with(&mut store, &args, &descriptor),
        Err("attachments_limit_exceeded")
    ));
    let (mut store, mut args, descriptor) = fixture("parquet", false);
    args.max_object_bytes = 1;
    assert!(matches!(
        inventory_with(&mut store, &args, &descriptor),
        Err("attachments_limit_exceeded")
    ));
    assert_eq!(store.output_reads, 0);
}

#[cfg(all(feature = "http", unix))]
mod sync_tests {
    use super::*;
    use runnel_core::execution::{
        ExecutionError, HttpPort, HttpRequest, HttpResponse, HttpStreamResponse,
    };
    use std::{
        collections::BTreeMap,
        fs::File,
        io::{Cursor, Read},
    };

    #[derive(Default)]
    struct Target(BTreeMap<String, VersionedObject>);
    impl CommitControlPort for Target {
        fn read(
            &mut self,
            path: &str,
            _: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            Ok(self.0.get(path).cloned())
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            _: Duration,
        ) -> Result<u64, CommitError> {
            if self.0.contains_key(path) {
                return Err(CommitError::StoreFailure);
            }
            self.0.insert(
                path.into(),
                VersionedObject {
                    generation: 42,
                    bytes,
                },
            );
            Ok(42)
        }
        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<CasResult, CommitError> {
            unreachable!()
        }
    }
    #[derive(Default)]
    struct Sink(BTreeMap<String, Vec<u8>>);
    impl runnel_gcs::BinaryObjectSink for Sink {
        fn create(
            &mut self,
            _: &str,
            path: &str,
            mut file: File,
            _: Duration,
        ) -> Result<u64, ExecutionError> {
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).unwrap();
            self.0.insert(path.into(), bytes);
            Ok(7)
        }
        fn matching_generation(
            &mut self,
            _: &str,
            _: &str,
            _: u64,
            _: &str,
            _: Duration,
        ) -> Result<Option<u64>, ExecutionError> {
            Ok(None)
        }
        fn verify_generation(
            &mut self,
            _: &str,
            path: &str,
            generation: u64,
            bytes: u64,
            digest: &str,
            _: Duration,
        ) -> Result<(), ExecutionError> {
            use sha2::{Digest, Sha256};
            let data = self.0.get(path).ok_or(ExecutionError::Sink)?;
            if generation == 7
                && data.len() as u64 == bytes
                && hex::encode(Sha256::digest(data)) == digest
            {
                Ok(())
            } else {
                Err(ExecutionError::Sink)
            }
        }
    }
    #[derive(Default)]
    struct Http(usize, bool);
    impl HttpPort for Http {
        fn streams_bodies(&self) -> bool {
            true
        }
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            unreachable!()
        }
        fn send_streaming(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpStreamResponse, ExecutionError> {
            assert!(request.headers.is_empty());
            self.0 += 1;
            Ok(HttpStreamResponse {
                status: if self.1 { 503 } else { 200 },
                headers: BTreeMap::new(),
                body: Box::new(Cursor::new(b"abc".to_vec())),
            })
        }
    }
    fn options(inventory: InventoryArgs) -> SyncArgs {
        SyncArgs {
            inventory,
            target_bucket: "valid-bucket".into(),
            target_prefix: "archive/attachments".into(),
            allowed_origin: vec!["https://example.test".into()],
            max_attempts: 10,
            max_transfer_bytes: 4096,
            item_timeout_seconds: 10,
        }
    }
    #[test]
    fn sync_copies_then_reuses_receipts_and_records_bounded_gaps() {
        for format in ["avro", "parquet"] {
            let (mut source, inventory, descriptor) = fixture(format, false);
            let mut args = options(inventory);
            let mut target = Target::default();
            let mut sink = Sink::default();
            let mut http = Http::default();
            let first = sync_with(
                &mut source,
                &mut target,
                &mut sink,
                &mut http,
                &args,
                &descriptor,
                "attempt-1",
            )
            .unwrap();
            assert_eq!(
                (
                    first.copied,
                    first.reused,
                    first.pending_items,
                    first.parent_gaps
                ),
                (1, 0, 0, 0)
            );
            assert!(!first.backup_complete && first.provider_coverage_unverified);
            let second = sync_with(
                &mut source,
                &mut target,
                &mut sink,
                &mut http,
                &args,
                &descriptor,
                "attempt-2",
            )
            .unwrap();
            assert_eq!((second.copied, second.reused, http.0), (0, 1, 1));
            args.max_transfer_bytes = 1;
            let limited = sync_with(
                &mut source,
                &mut target,
                &mut sink,
                &mut http,
                &args,
                &descriptor,
                "attempt-3",
            )
            .unwrap();
            assert_eq!((limited.pending_items, http.0), (1, 1));
            assert!(target.0.keys().any(|k| k.contains("/failures/")));
            assert!(
                target
                    .0
                    .values()
                    .all(|v| !String::from_utf8_lossy(&v.bytes).contains("token-canary"))
            );
            let mut missing_count = descriptor.clone();
            missing_count.declared_count = Some(vec!["missing".into()]);
            args.max_transfer_bytes = 4096;
            let gap = sync_with(
                &mut source,
                &mut target,
                &mut sink,
                &mut http,
                &args,
                &missing_count,
                "attempt-4",
            )
            .unwrap();
            assert_eq!(gap.parent_gaps, 1);
            assert!(target.0.keys().any(|k| k.contains("/gaps/")));
        }
    }

    #[test]
    fn source_snapshot_failure_leaves_only_an_unfinished_run_marker() {
        let (mut source, inventory, descriptor) = fixture("parquet", false);
        source.change_pointer = true;
        let args = options(inventory);
        let mut target = Target::default();
        let mut sink = Sink::default();
        let mut http = Http::default();
        assert!(
            sync_with(
                &mut source,
                &mut target,
                &mut sink,
                &mut http,
                &args,
                &descriptor,
                "attempt-5"
            )
            .is_err()
        );
        assert!(target.0.keys().any(|k| k.ends_with("/started.json")));
        assert!(!target.0.keys().any(|k| k.ends_with("/finished.json")));
        assert_eq!(http.0, 0);
    }

    #[test]
    fn failed_download_is_recorded_as_pending_without_a_success_receipt() {
        let (mut source, inventory, descriptor) = fixture("parquet", false);
        let args = options(inventory);
        let mut target = Target::default();
        let mut sink = Sink::default();
        let mut http = Http(0, true);
        let result = sync_with(
            &mut source,
            &mut target,
            &mut sink,
            &mut http,
            &args,
            &descriptor,
            "attempt-6",
        )
        .unwrap();
        assert_eq!((result.copied, result.pending_items, http.0), (0, 1, 1));
        assert!(target.0.keys().any(|key| key.contains("/failures/")));
        assert!(!target.0.keys().any(|key| key.contains("/receipts/")));
        assert!(target.0.keys().any(|key| key.ends_with("/finished.json")));
    }
}
