use super::*;
use runnel_core::{
    attachments::{Collection, RecordProvenance, inventory_record},
    commit::{CasResult, CommitError, VersionedObject},
    execution::{ExecutionError, HttpResponse, HttpStreamResponse},
};
use std::{
    fs::File,
    io::{Cursor, Read},
};
#[derive(Default)]
struct Store {
    entry: Option<VersionedObject>,
    lose_reply: bool,
}
impl CommitControlPort for Store {
    fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.entry.clone())
    }
    fn create_immutable(
        &mut self,
        _: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.entry.is_some() {
            return Err(CommitError::StoreFailure);
        }
        self.entry = Some(VersionedObject {
            generation: 9,
            bytes,
        });
        if self.lose_reply {
            Err(CommitError::StoreFailure)
        } else {
            Ok(9)
        }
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
struct Http {
    calls: usize,
}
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
        req: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.calls += 1;
        assert!(req.headers.is_empty());
        Ok(HttpStreamResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: Box::new(Cursor::new(b"abc".to_vec())),
        })
    }
}
#[derive(Default)]
struct Sink {
    data: Vec<u8>,
    path: String,
    fail_verify: bool,
}
impl BinaryObjectSink for Sink {
    fn create(
        &mut self,
        _: &str,
        path: &str,
        mut f: File,
        _: Duration,
    ) -> Result<u64, ExecutionError> {
        self.path = path.into();
        f.read_to_end(&mut self.data).unwrap();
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
        g: u64,
        n: u64,
        hash: &str,
        _: Duration,
    ) -> Result<(), ExecutionError> {
        if self.fail_verify
            || path != self.path
            || g != 7
            || n != self.data.len() as u64
            || hash != hex::encode(Sha256::digest(&self.data))
        {
            Err(ExecutionError::Sink)
        } else {
            Ok(())
        }
    }
}
fn item() -> (
    AttachmentDescriptor,
    runnel_core::attachments::ParentInventory,
) {
    let d = AttachmentDescriptor {
        resource: "images".into(),
        parent_id: vec!["id".into()],
        declared_count: Some(vec!["count".into()]),
        collection: Collection::Array {
            path: vec!["images".into()],
            item_id: vec!["id".into()],
            url: vec!["url".into()],
            size: Some(vec!["size".into()]),
            observed_version: None,
        },
        max_items_per_parent: 3,
        max_item_bytes: 100,
    };
    let p = RecordProvenance {
        pointer_generation: 1,
        stream: "images".into(),
        object_path: "x/file.parquet".into(),
        object_generation: 2,
        object_sha256: "a".repeat(64),
        object_bytes: 10,
        row: 0,
    };
    let record = serde_json::json!({"id":1,"count":1,"images":[{"id":2,"url":"https://files.example/a?token=canary","size":3}]});
    let inventory = inventory_record("connection", &d, p, &record).unwrap();
    (d, inventory)
}
#[test]
fn copy_and_reuse_reverify_exact_generation_without_another_http_request() {
    let (d, p) = item();
    let mut store = Store {
        lose_reply: true,
        ..Default::default()
    };
    let mut sink = Sink::default();
    let mut http = Http::default();
    let invoke = |store: &mut Store, sink: &mut Sink, http: &mut Http| {
        copy_attachment_observation(
            store,
            sink,
            http,
            &d,
            &p.items[0],
            "valid-bucket",
            "backup/files",
            &["https://files.example"],
            Duration::from_secs(10),
        )
    };
    let (receipt, reused) = invoke(&mut store, &mut sink, &mut http).unwrap();
    assert!(!reused);
    assert_eq!(receipt.bytes, 3);
    assert_eq!(http.calls, 1);
    assert!(!String::from_utf8_lossy(&store.entry.as_ref().unwrap().bytes).contains("canary"));
    assert!(invoke(&mut store, &mut sink, &mut http).unwrap().1);
    assert_eq!(http.calls, 1);
    sink.fail_verify = true;
    assert_eq!(
        invoke(&mut store, &mut sink, &mut http),
        Err(AttachmentCopyError::VerificationFailed)
    );
    assert_eq!(http.calls, 1);
}
#[test]
fn unsafe_origin_and_conflicting_receipt_fail_closed() {
    let (d, p) = item();
    let mut store = Store::default();
    let mut sink = Sink::default();
    let mut http = Http::default();
    assert_eq!(
        copy_attachment_observation(
            &mut store,
            &mut sink,
            &mut http,
            &d,
            &p.items[0],
            "valid-bucket",
            "backup/files",
            &["https://other.example"],
            Duration::from_secs(10)
        ),
        Err(AttachmentCopyError::TransferFailed)
    );
    assert_eq!(http.calls, 0);
    assert!(store.entry.is_none());
    store.entry = Some(VersionedObject {
        generation: 9,
        bytes: b"{}".to_vec(),
    });
    assert_eq!(
        copy_attachment_observation(
            &mut store,
            &mut sink,
            &mut http,
            &d,
            &p.items[0],
            "valid-bucket",
            "backup/files",
            &["https://files.example"],
            Duration::from_secs(10)
        ),
        Err(AttachmentCopyError::ReceiptConflict)
    );
    assert_eq!(http.calls, 0);
}

#[test]
fn staging_prefix_is_not_an_attachment_archive() {
    assert!(!valid_prefix("raw/example_records/staging"));
    assert!(valid_prefix("raw/example_records/attachments"));
}

#[test]
fn wrong_declared_size_never_publishes_receipt_or_object() {
    let (d, mut p) = item();
    p.items[0].inventory.expected_bytes = Some(4);
    let mut store = Store::default();
    let mut sink = Sink::default();
    let mut http = Http::default();
    assert_eq!(
        copy_attachment_observation(
            &mut store,
            &mut sink,
            &mut http,
            &d,
            &p.items[0],
            "valid-bucket",
            "backup/files",
            &["https://files.example"],
            Duration::from_secs(10),
        ),
        Err(AttachmentCopyError::TransferFailed)
    );
    assert!(store.entry.is_none());
    assert!(sink.path.is_empty());
}

#[test]
fn failure_event_reconciles_lost_reply_and_rejects_conflicting_reason() {
    let (d, p) = item();
    let mut store = Store {
        lose_reply: true,
        ..Default::default()
    };
    let write = |store: &mut Store, reason| {
        record_attachment_failure(
            store,
            &d,
            &p.items[0].inventory,
            "valid-bucket",
            "backup/files",
            "attempt-1",
            reason,
            Duration::from_secs(10),
        )
    };
    write(&mut store, FailureReason::TransferUnclassified).unwrap();
    write(&mut store, FailureReason::TransferUnclassified).unwrap();
    assert!(!String::from_utf8_lossy(&store.entry.as_ref().unwrap().bytes).contains("canary"));
    assert_eq!(
        write(&mut store, FailureReason::Destination),
        Err(AttachmentCopyError::ReceiptConflict)
    );
}

#[test]
fn parent_gap_does_not_store_urls_or_object_paths() {
    let (d, p) = item();
    let mut parent = p.summary();
    parent
        .pending
        .push(runnel_core::attachments::PendingReason::CountMismatch);
    let mut store = Store {
        lose_reply: true,
        ..Default::default()
    };
    let write = |store: &mut Store| {
        record_attachment_parent_gap(
            store,
            &d,
            &parent,
            "valid-bucket",
            "backup/files",
            "attempt-1",
            Duration::from_secs(10),
        )
    };
    write(&mut store).unwrap();
    write(&mut store).unwrap();
    let bytes = &store.entry.unwrap().bytes;
    let text = String::from_utf8_lossy(bytes);
    assert!(!text.contains("canary"));
    assert!(!text.contains("x/file.parquet"));
}
