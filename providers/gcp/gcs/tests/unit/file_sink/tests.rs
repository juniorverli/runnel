use super::*;

#[test]
fn every_storage_error_keeps_its_own_sink_error() {
    for (error, expected) in [
        (ObjectError::Conflict, FileSinkError::Exists),
        (ObjectError::Source, FileSinkError::Source),
        (ObjectError::Integrity, FileSinkError::Integrity),
        (ObjectError::InvalidInput, FileSinkError::InvalidInput),
        (ObjectError::NotFound, FileSinkError::NotFound),
        (ObjectError::Deadline, FileSinkError::Deadline),
        (ObjectError::Storage, FileSinkError::Storage),
    ] {
        assert_eq!(map_error(error), expected, "{error}");
    }
}

#[test]
fn no_storage_error_is_folded_into_the_general_unavailable() {
    for error in [
        ObjectError::InvalidInput,
        ObjectError::NotFound,
        ObjectError::Deadline,
        ObjectError::Storage,
    ] {
        assert_ne!(map_error(error), FileSinkError::Unavailable, "{error}");
    }
}

#[test]
fn every_store_answer_has_a_class_and_the_other_errors_have_none() {
    let _ = take_storage_class();
    for (error, expected) in [
        (ObjectError::Deadline, Some(StorageClass::Timeout)),
        (ObjectError::Conflict, Some(StorageClass::Precondition)),
        (ObjectError::NotFound, Some(StorageClass::NotFound)),
        // A storage error that carries no class (a client that could not be built) is `other`.
        (ObjectError::Storage, Some(StorageClass::Other)),
        (ObjectError::InvalidInput, None),
        (ObjectError::Source, None),
        (ObjectError::Integrity, None),
    ] {
        assert_eq!(class_of(error), expected, "{error}");
    }
}

#[test]
fn a_call_forgets_what_the_last_one_said_and_the_class_is_read_once() {
    let mut sink = GcsFileSink {
        client: GoogleStorageClient::default(),
        client_factory: Arc::new(|| Ok::<_, &'static str>(GoogleStorageClient::default())),
        bucket: "example-bucket".into(),
        prefix: String::new(),
        run_id: "run-1".into(),
        chunk_bytes: 256 * 1024,
        created: None,
        stage: FileStage::Lookup,
        retries: vec![SinkRetry {
            stage: FileStage::Seal,
            class: StorageClass::Server,
            attempt: 1,
            max_attempts: 4,
        }],
        last_class: Some(StorageClass::Server),
    };
    sink.begin(FileStage::Adopt);
    assert_eq!(sink.stage, FileStage::Adopt);
    assert!(sink.take_retries().is_empty());
    assert_eq!(sink.storage_class(), None);
    let failed: Result<(), ObjectError> = Err(ObjectError::Deadline);
    assert_eq!(sink.track(failed), Err(ObjectError::Deadline));
    assert_eq!(sink.storage_class(), Some(StorageClass::Timeout));
    assert_eq!(sink.track(Ok(7)), Ok(7));
    assert_eq!(sink.storage_class(), None);
}
