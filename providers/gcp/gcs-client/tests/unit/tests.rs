use super::*;

#[test]
fn production_output_metadata_check_rejects_generation_size_and_digest_mismatch() {
    let expected = runnel_core::commit::ObjectRef {
        path: "staging/conn/run/attempt/stream-00000/part.avro".into(),
        generation: 17,
        sha256: "a".repeat(64),
        bytes: 5,
        records: 1,
    };
    assert!(verify_output_metadata(&expected, 17, 5, &"a".repeat(64)).is_ok());
    assert_eq!(
        verify_output_metadata(&expected, 18, 5, &"a".repeat(64)),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(
        verify_output_metadata(&expected, 17, 4, &"a".repeat(64)),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(
        verify_output_metadata(&expected, 17, 5, &"b".repeat(64)),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn production_output_verification_distinguishes_absence_from_unknown_storage_failures() {
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };

    for status in [404, 403, 408, 429, 500, 503] {
        let error = Error::http(status, Default::default(), bytes::Bytes::new());
        assert_eq!(
            output_verification_error(error),
            if status == 404 {
                CommitError::InvalidPreparedOutput
            } else {
                CommitError::StoreFailure
            },
            "HTTP {status}"
        );
    }
    for (code, expected) in [
        (Code::NotFound, CommitError::InvalidPreparedOutput),
        (Code::FailedPrecondition, CommitError::StoreFailure),
        (Code::PermissionDenied, CommitError::StoreFailure),
        (Code::Unavailable, CommitError::StoreFailure),
    ] {
        let error = Error::service(Status::default().set_code(code));
        assert_eq!(error.http_status_code(), None);
        assert_eq!(output_verification_error(error), expected);
    }
    for error in [
        Error::timeout("verification timed out"),
        Error::connect("connection failed"),
        Error::transport(Default::default(), "interrupted read"),
    ] {
        assert_eq!(output_verification_error(error), CommitError::StoreFailure);
    }
    // The adapter's outer deadline also preserves an unknown result, without a request.
    assert_eq!(
        GoogleStorageClient::default().verify_output_control(
            "bucket",
            &runnel_core::commit::ObjectRef {
                path: "staging/part.avro".into(),
                generation: 1,
                sha256: "a".repeat(64),
                bytes: 5,
                records: 1,
            },
            Duration::ZERO,
        ),
        Err(CommitError::StoreFailure)
    );
}

#[test]
fn parallel_verification_collects_all_successes_and_prioritizes_integrity_failures() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(8));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let barrier = barrier.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                Ok(())
            });
        }
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), collect_verification_tasks(tasks))
                .await
                .unwrap(),
            Ok(())
        );

        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async { Err(CommitError::StoreFailure) });
        tasks.spawn(async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Err(CommitError::InvalidPreparedOutput)
        });
        assert_eq!(
            collect_verification_tasks(tasks).await,
            Err(CommitError::InvalidPreparedOutput)
        );
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async { Err(CommitError::StoreFailure) });
        tasks.spawn(async { Ok(()) });
        assert_eq!(
            collect_verification_tasks(tasks).await,
            Err(CommitError::StoreFailure)
        );
    });
}

/// Explicit opt-in live comparison over one previously committed inline view.
/// This only reads exact generations; it does not change the pointer or objects.
#[test]
#[ignore = "requires explicit committed GCS pointer and credentials"]
fn live_batch_and_sequential_verify_same_committed_objects() {
    let pointer_file = std::env::var("RUNNEL_GCS_AUDIT_POINTER").unwrap();
    let bucket = std::env::var("RUNNEL_GCS_AUDIT_BUCKET").unwrap();
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&std::fs::read(pointer_file).unwrap()).unwrap();
    let objects = pointer
        .streams
        .values()
        .flat_map(|view| view.objects.clone())
        .collect::<Vec<_>>();
    assert!(!objects.is_empty() && objects.len() <= 100);
    let mut sequential = GoogleStorageClient::default();
    let start = std::time::Instant::now();
    for object in &objects {
        sequential
            .verify_output_control(&bucket, object, Duration::from_secs(15))
            .unwrap();
    }
    let sequential_ms = start.elapsed().as_millis();
    let mut batch = GoogleStorageClient::default();
    let start = std::time::Instant::now();
    for chunk in objects.chunks(8) {
        batch
            .verify_outputs_control(&bucket, chunk, Duration::from_secs(30))
            .unwrap();
    }
    let batch_ms = start.elapsed().as_millis();
    let mut corrupt = objects[..objects.len().min(2)].to_vec();
    corrupt[0].sha256 = if corrupt[0].sha256 == "0".repeat(64) {
        "1".repeat(64)
    } else {
        "0".repeat(64)
    };
    assert_eq!(
        batch.verify_outputs_control(&bucket, &corrupt, Duration::from_secs(30)),
        Err(CommitError::InvalidPreparedOutput)
    );
    eprintln!(
        "verified_objects={} sequential_ms={} batch_ms={}",
        objects.len(),
        sequential_ms,
        batch_ms
    );
}

#[test]
fn exact_delete_selects_and_guards_the_requested_generation() {
    let request = exact_delete_request("example-bucket", "staging/part.avro", 42).unwrap();
    assert_eq!(request.bucket, "projects/_/buckets/example-bucket");
    assert_eq!(request.object, "staging/part.avro");
    assert_eq!(request.generation, 42);
    assert_eq!(request.if_generation_match, Some(42));
    assert!(exact_delete_request("example-bucket", "staging/part.avro", 0).is_err());
    assert!(exact_delete_request("example-bucket", "staging/part.avro", u64::MAX).is_err());
}

#[test]
fn production_exact_delete_dispatches_the_requested_generation() {
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };
    use std::sync::{Arc, Mutex};

    #[derive(Debug)]
    struct CaptureDelete(Arc<Mutex<Vec<google_cloud_storage::model::DeleteObjectRequest>>>);
    impl google_cloud_storage::stub::StorageControl for CaptureDelete {
        async fn delete_object(
            &self,
            request: google_cloud_storage::model::DeleteObjectRequest,
            _options: google_cloud_gax::options::RequestOptions,
        ) -> google_cloud_storage::Result<google_cloud_gax::response::Response<()>> {
            self.0.lock().unwrap().push(request);
            Err(Error::service(Status::default().set_code(Code::NotFound)))
        }
    }

    let captured = Arc::new(Mutex::new(Vec::new()));
    let control = StorageControl::from_stub(CaptureDelete(captured.clone()));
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
    let mut client = GoogleStorageClient::from_bound_clients(runtime, storage, control);
    assert_eq!(
        client.delete_generation(
            "example-bucket",
            "staging/part.avro",
            42,
            Duration::from_secs(1)
        ),
        Ok(false)
    );
    let requests = captured.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].bucket, "projects/_/buckets/example-bucket");
    assert_eq!(requests[0].object, "staging/part.avro");
    assert_eq!(requests[0].generation, 42);
    assert_eq!(requests[0].if_generation_match, Some(42));
}

#[test]
fn exact_delete_only_treats_confirmed_absence_as_skipped() {
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };
    for code in [
        Code::NotFound,
        Code::FailedPrecondition,
        Code::PermissionDenied,
        Code::Unavailable,
    ] {
        let error = Error::service(Status::default().set_code(code));
        assert_eq!(error.http_status_code(), None);
        assert_eq!(
            delete_error(&error),
            if code == Code::NotFound {
                Ok(false)
            } else {
                Err(CommitError::StoreFailure)
            }
        );
    }
    for status in [404, 403, 408, 412, 429, 500] {
        let error = Error::http(status, Default::default(), bytes::Bytes::new());
        assert_eq!(
            delete_error(&error),
            if status == 404 {
                Ok(false)
            } else {
                Err(CommitError::StoreFailure)
            }
        );
    }
    assert_eq!(
        delete_error(&Error::timeout("timed out")),
        Err(CommitError::StoreFailure)
    );
}

#[test]
fn a_create_only_copy_pins_the_source_generation_and_requires_an_absent_destination() {
    let request = copy_request(
        "example-bucket",
        "staging/part.parquet",
        42,
        "data/part.parquet",
    )
    .unwrap();
    assert_eq!(request.source_bucket, "projects/_/buckets/example-bucket");
    assert_eq!(
        request.destination_bucket,
        "projects/_/buckets/example-bucket"
    );
    assert_eq!(request.source_object, "staging/part.parquet");
    assert_eq!(request.source_generation, 42);
    assert_eq!(request.destination_name, "data/part.parquet");
    assert_eq!(request.if_generation_match, Some(0));
    // Zero would copy whatever is newest: never sent.
    assert_eq!(
        copy_request("example-bucket", "a", 0, "b").err(),
        Some(CommitError::StoreFailure)
    );
}

#[test]
fn a_copy_reads_an_existing_destination_as_none_and_a_missing_source_as_invalid_output() {
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };
    for (code, expected) in [
        (Code::FailedPrecondition, Ok(None)),
        (Code::NotFound, Err(CommitError::InvalidPreparedOutput)),
        (Code::PermissionDenied, Err(CommitError::StoreFailure)),
        (Code::Unavailable, Err(CommitError::StoreFailure)),
    ] {
        let error = Error::service(Status::default().set_code(code));
        assert_eq!(copy_error(&error), expected, "{code:?}");
    }
    for (status, expected) in [
        (412, Ok(None)),
        (404, Err(CommitError::InvalidPreparedOutput)),
        (403, Err(CommitError::StoreFailure)),
        (500, Err(CommitError::StoreFailure)),
    ] {
        let error = Error::http(status, Default::default(), bytes::Bytes::new());
        assert_eq!(copy_error(&error), expected, "HTTP {status}");
    }
    assert_eq!(
        copy_error(&Error::timeout("timed out")),
        Err(CommitError::StoreFailure)
    );
}

#[test]
fn production_copy_follows_the_rewrite_token_until_done_and_returns_the_new_generation() {
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };
    use std::sync::{Arc, Mutex};

    /// Answers the first call with a partial rewrite and a token, the second with the object;
    /// with `exists`, refuses every call as a failed create-only precondition.
    #[derive(Debug)]
    struct ScriptedRewrite {
        seen: Arc<Mutex<Vec<google_cloud_storage::model::RewriteObjectRequest>>>,
        exists: bool,
    }
    impl google_cloud_storage::stub::StorageControl for ScriptedRewrite {
        async fn rewrite_object(
            &self,
            request: google_cloud_storage::model::RewriteObjectRequest,
            _options: google_cloud_gax::options::RequestOptions,
        ) -> google_cloud_storage::Result<
            google_cloud_gax::response::Response<google_cloud_storage::model::RewriteResponse>,
        > {
            let mut seen = self.seen.lock().unwrap();
            seen.push(request);
            if self.exists {
                return Err(Error::service(
                    Status::default().set_code(Code::FailedPrecondition),
                ));
            }
            let response = if seen.len() == 1 {
                google_cloud_storage::model::RewriteResponse::new()
                    .set_done(false)
                    .set_rewrite_token("continue-here")
            } else {
                google_cloud_storage::model::RewriteResponse::new()
                    .set_done(true)
                    .set_resource(google_cloud_storage::model::Object::new().set_generation(77))
            };
            Ok(google_cloud_gax::response::Response::from(response))
        }
    }

    for exists in [false, true] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let control = StorageControl::from_stub(ScriptedRewrite {
            seen: seen.clone(),
            exists,
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let storage = runtime
            .block_on(
                Storage::builder()
                    .with_endpoint("http://127.0.0.1:1")
                    .with_credentials(
                        google_cloud_auth::credentials::anonymous::Builder::new().build(),
                    )
                    .build(),
            )
            .unwrap();
        let mut client = GoogleStorageClient::from_bound_clients(runtime, storage, control);
        let copied = client.copy_object_create_only(
            "example-bucket",
            "staging/part.parquet",
            42,
            "data/part-00000000.parquet",
            Duration::from_secs(5),
        );
        let seen = seen.lock().unwrap();
        if exists {
            assert_eq!(copied, Ok(None));
            assert_eq!(seen.len(), 1);
        } else {
            assert_eq!(copied, Ok(Some(77)));
            assert_eq!(seen.len(), 2);
            assert_eq!(seen[1].rewrite_token, "continue-here");
            assert!(
                seen.iter().all(|request| request.source_generation == 42
                    && request.if_generation_match == Some(0))
            );
        }
    }
}

#[test]
fn the_access_check_asks_for_every_permission_a_run_uses() {
    // A run creates parts and the pointer, replaces the pointer (which needs `delete` as well as
    // `create`), reads back what it wrote and lists a prefix to recover.
    assert_eq!(
        RUN_PERMISSIONS,
        [
            "storage.objects.create",
            "storage.objects.delete",
            "storage.objects.get",
            "storage.objects.list",
        ]
    );
}

#[test]
fn the_access_check_names_each_permission_the_answer_leaves_out() {
    let all: Vec<String> = RUN_PERMISSIONS
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert!(missing_permissions(&all).is_empty());

    // An identity that may only create objects passes a create-only check, and fails the second
    // commit, which replaces the pointer.
    let create_only = vec!["storage.objects.create".to_owned()];
    assert_eq!(
        missing_permissions(&create_only),
        [
            "storage.objects.delete",
            "storage.objects.get",
            "storage.objects.list"
        ]
    );

    // The service answers only with the permissions the caller holds, in any order and with
    // permissions that were not asked for.
    let shuffled = vec![
        "storage.objects.list".to_owned(),
        "storage.buckets.get".to_owned(),
        "storage.objects.create".to_owned(),
        "storage.objects.get".to_owned(),
    ];
    assert_eq!(missing_permissions(&shuffled), ["storage.objects.delete"]);
    assert_eq!(missing_permissions(&[]), RUN_PERMISSIONS);
}
