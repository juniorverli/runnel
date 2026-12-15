use super::*;
use google_cloud_storage::{
    client::{Storage, StorageControl},
    model,
};
use std::sync::{Arc, Mutex};

struct Source {
    data: Option<Result<bytes::Bytes, std::io::Error>>,
}
impl StreamingSource for Source {
    type Error = std::io::Error;
    async fn next(&mut self) -> Option<Result<bytes::Bytes, Self::Error>> {
        self.data.take()
    }
    async fn size_hint(
        &self,
    ) -> Result<google_cloud_storage::streaming_source::SizeHint, Self::Error> {
        Ok(google_cloud_storage::streaming_source::SizeHint::with_exact(7))
    }
}
#[test]
fn streaming_source_hides_size_hints_and_sensitive_source_errors() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut source = UploadSource {
            source: Source {
                data: Some(Err(std::io::Error::other("url-canary token-canary"))),
            },
            chunk_bytes: 256 * 1024,
        };
        assert_eq!(source.size_hint().await.unwrap().exact(), None);
        let error = source.next().await.unwrap().unwrap_err();
        assert_eq!(error, ObjectError::Source);
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(!rendered.contains("canary"));
        }
        let mut source = UploadSource {
            source: Source {
                data: Some(Ok(bytes::Bytes::from(vec![0; 256 * 1024 + 1]))),
            },
            chunk_bytes: 256 * 1024,
        };
        assert_eq!(source.next().await, Some(Err(ObjectError::InvalidInput)));
    });
}
fn stored() -> model::Object {
    model::Object::new()
        .set_generation(42_i64)
        .set_metageneration(2_i64)
        .set_size(7_i64)
        .set_content_type("audio/ogg")
        .set_metadata([("runnel-sha256", "a".repeat(64))])
}
#[derive(Debug)]
struct Control {
    calls: Arc<Mutex<Vec<&'static str>>>,
}
impl google_cloud_storage::stub::StorageControl for Control {
    async fn get_object(
        &self,
        request: model::GetObjectRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<google_cloud_gax::response::Response<model::Object>> {
        assert_eq!(request.bucket, "projects/_/buckets/example-bucket");
        assert_eq!(request.object, "files/example.opus");
        self.calls.lock().unwrap().push("get");
        Ok(google_cloud_gax::response::Response::from(stored()))
    }
    async fn update_object(
        &self,
        request: model::UpdateObjectRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<google_cloud_gax::response::Response<model::Object>> {
        assert_eq!(request.if_generation_match, Some(42));
        assert_eq!(request.if_metageneration_match, Some(1));
        assert_eq!(
            request.update_mask.unwrap().paths,
            ["metadata.runnel-sha256"]
        );
        let object = request.object.unwrap();
        assert_eq!(object.bucket, "projects/_/buckets/example-bucket");
        assert_eq!(object.name, "files/example.opus");
        assert_eq!(object.generation, 42);
        assert_eq!(
            object.metadata,
            HashMap::from([("runnel-sha256".into(), "a".repeat(64))])
        );
        self.calls.lock().unwrap().push("patch");
        Ok(google_cloud_gax::response::Response::from(stored()))
    }
    async fn delete_object(
        &self,
        request: model::DeleteObjectRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<google_cloud_gax::response::Response<()>> {
        assert_eq!(request.bucket, "projects/_/buckets/example-bucket");
        assert_eq!(request.object, "files/example.opus");
        assert_eq!(request.generation, 42);
        assert_eq!(request.if_generation_match, Some(42));
        assert_eq!(request.if_metageneration_match, Some(2));
        let mut calls = self.calls.lock().unwrap();
        calls.push("delete");
        if calls.iter().filter(|call| **call == "delete").count() == 1 {
            Err(google_cloud_gax::error::Error::http(
                412,
                Default::default(),
                bytes::Bytes::new(),
            ))
        } else {
            Err(google_cloud_gax::error::Error::http(
                404,
                Default::default(),
                bytes::Bytes::new(),
            ))
        }
    }
}
#[test]
fn metadata_operations_dispatch_guarded_sdk_requests_and_restore_the_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let storage = runtime
        .block_on(
            Storage::builder()
                .with_endpoint("http://127.0.0.1:1")
                .with_credentials(google_cloud_auth::credentials::anonymous::Builder::new().build())
                .build(),
        )
        .unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let control = StorageControl::from_stub(Control {
        calls: calls.clone(),
    });
    let mut client = GoogleStorageClient::from_bound_clients(runtime, storage, control);
    let timeout = Duration::from_secs(1);
    assert_eq!(
        client.object_metadata("example-bucket", "files/example.opus", timeout),
        Ok(Some(metadata(stored()).unwrap()))
    );
    assert_eq!(
        client.patch_metadata(
            "example-bucket",
            "files/example.opus",
            42,
            1,
            HashMap::from([("runnel-sha256".into(), "a".repeat(64))]),
            timeout
        ),
        metadata(stored())
    );
    assert_eq!(
        client.delete_generation_with_metageneration(
            "example-bucket",
            "files/example.opus",
            42,
            2,
            timeout
        ),
        Err(ObjectError::Conflict)
    );
    assert_eq!(
        client.delete_generation_with_metageneration(
            "example-bucket",
            "files/example.opus",
            42,
            2,
            timeout
        ),
        Ok(false)
    );
    assert_eq!(*calls.lock().unwrap(), ["get", "patch", "delete", "delete"]);
}

#[test]
fn metadata_rejects_missing_versions_and_negative_sizes() {
    for object in [
        stored().set_generation(0_i64),
        stored().set_metageneration(0_i64),
        stored().set_size(-1_i64),
    ] {
        assert_eq!(metadata(object), Err(ObjectError::Storage));
    }
    assert_eq!(
        metadata(stored()).unwrap().metadata["runnel-sha256"],
        "a".repeat(64)
    );
}

#[derive(Debug)]
struct IntegrityControl {
    status: u16,
    calls: Arc<Mutex<usize>>,
}
impl google_cloud_storage::stub::StorageControl for IntegrityControl {
    async fn delete_object(
        &self,
        request: model::DeleteObjectRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<google_cloud_gax::response::Response<()>> {
        assert_eq!(request.bucket, "projects/_/buckets/example-bucket");
        assert_eq!(request.object, "files/example.opus");
        assert_eq!(request.generation, 42);
        assert_eq!(request.if_generation_match, Some(42));
        assert_eq!(request.if_metageneration_match, None);
        *self.calls.lock().unwrap() += 1;
        if self.status == 204 {
            Ok(google_cloud_gax::response::Response::from(()))
        } else {
            Err(google_cloud_gax::error::Error::http(
                self.status,
                Default::default(),
                bytes::Bytes::new(),
            ))
        }
    }
}
#[test]
fn checksum_failure_cleans_only_the_uploaded_generation_and_reports_cleanup_failure() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        for (status, expected) in [
            (204, ObjectError::Integrity),
            (404, ObjectError::Integrity),
            (403, ObjectError::Storage),
        ] {
            let calls = Arc::new(Mutex::new(0));
            let mut client = GoogleStorageClient {
                control_client: Some(StorageControl::from_stub(IntegrityControl {
                    status,
                    calls: calls.clone(),
                })),
                ..Default::default()
            };
            let error = google_cloud_gax::error::Error::ser(
                google_cloud_storage::error::WriteError::ChecksumMismatch {
                    mismatch: google_cloud_storage::error::ChecksumMismatch::Crc32c {
                        got: 0,
                        want: 1,
                    },
                    object: Box::new(stored()),
                },
            );
            assert_eq!(
                client
                    .upload_error("example-bucket", "files/example.opus", error)
                    .await,
                expected
            );
            assert_eq!(*calls.lock().unwrap(), 1);
            let error = google_cloud_gax::error::Error::ser(ObjectError::Source);
            assert_eq!(
                client
                    .upload_error("example-bucket", "files/example.opus", error)
                    .await,
                ObjectError::Source
            );
            assert_eq!(*calls.lock().unwrap(), 1);
        }
    });
}

#[test]
fn a_failed_call_is_classified_by_its_http_status() {
    use google_cloud_gax::error::Error;
    for (status, class) in [
        (401, StorageClass::Unauthenticated),
        (403, StorageClass::Forbidden),
        (404, StorageClass::NotFound),
        (408, StorageClass::Timeout),
        (409, StorageClass::Precondition),
        (412, StorageClass::Precondition),
        (429, StorageClass::RateLimited),
        (500, StorageClass::Server),
        (503, StorageClass::Server),
        (400, StorageClass::Other),
    ] {
        let error = Error::http(status, Default::default(), bytes::Bytes::new());
        assert_eq!(classify(&error), class, "HTTP {status}");
    }
}

#[test]
fn a_failed_call_is_classified_by_its_grpc_code() {
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };
    for (code, class) in [
        (Code::Unauthenticated, StorageClass::Unauthenticated),
        (Code::PermissionDenied, StorageClass::Forbidden),
        (Code::NotFound, StorageClass::NotFound),
        (Code::FailedPrecondition, StorageClass::Precondition),
        (Code::ResourceExhausted, StorageClass::RateLimited),
        (Code::DeadlineExceeded, StorageClass::Timeout),
        (Code::Unavailable, StorageClass::Server),
        (Code::Internal, StorageClass::Server),
        (Code::InvalidArgument, StorageClass::Other),
    ] {
        let error = Error::service(Status::default().set_code(code));
        assert_eq!(classify(&error), class, "{code:?}");
    }
}

#[test]
fn a_failed_call_with_no_status_is_a_timeout_or_a_transport_failure() {
    use google_cloud_gax::error::Error;
    assert_eq!(
        classify(&Error::timeout("timed out")),
        StorageClass::Timeout
    );
    assert_eq!(
        classify(&Error::connect("refused")),
        StorageClass::Transport
    );
    assert_eq!(
        classify(&Error::transport(Default::default(), "interrupted")),
        StorageClass::Transport
    );
    assert_eq!(classify(&Error::io("broken pipe")), StorageClass::Transport);
}

#[test]
fn a_storage_error_leaves_its_class_to_be_taken_once() {
    use google_cloud_gax::error::Error;
    let _ = take_storage_class();
    assert_eq!(take_storage_class(), None);
    let error = Error::http(429, Default::default(), bytes::Bytes::new());
    assert_eq!(storage_error(error), ObjectError::Storage);
    assert_eq!(take_storage_class(), Some(StorageClass::RateLimited));
    assert_eq!(take_storage_class(), None);
    // A precondition and an absence are their own errors and leave no class.
    let missing = Error::http(404, Default::default(), bytes::Bytes::new());
    assert_eq!(storage_error(missing), ObjectError::NotFound);
    let exists = Error::http(412, Default::default(), bytes::Bytes::new());
    assert_eq!(storage_error(exists), ObjectError::Conflict);
    assert_eq!(take_storage_class(), None);
}
