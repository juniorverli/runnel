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

/// A sink over a default client, as `begin` leaves it for an upload.
fn upload_sink() -> GcsFileSink {
    let mut sink = GcsFileSink {
        client: GoogleStorageClient::default(),
        client_factory: Arc::new(|| Ok::<_, &'static str>(GoogleStorageClient::default())),
        bucket: "example-bucket".into(),
        prefix: String::new(),
        run_id: "run-1".into(),
        chunk_bytes: 256 * 1024,
        created: None,
        stage: FileStage::Lookup,
        retries: Vec::new(),
        last_class: None,
    };
    sink.begin(FileStage::Upload);
    sink
}

fn stored_object() -> ObjectMetadata {
    ObjectMetadata {
        generation: 1,
        metageneration: 1,
        bytes: 0,
        content_type: String::new(),
        metadata: HashMap::new(),
        crc32c: None,
        updated_at: None,
    }
}

fn data(length: usize) -> Vec<u8> {
    (0..length)
        .map(|at| u8::try_from(at % 251).unwrap())
        .collect()
}

#[test]
fn only_the_four_answers_a_later_try_can_pass_are_repeated() {
    for class in StorageClass::ALL {
        let expected = matches!(
            class,
            StorageClass::RateLimited
                | StorageClass::Server
                | StorageClass::Timeout
                | StorageClass::Transport
        );
        assert_eq!(upload_retryable(class), expected, "{}", class.as_str());
    }
}

#[test]
fn a_timed_out_upload_is_sent_again_from_the_first_byte_and_the_repeat_is_said() {
    let body = data(1000);
    let mut source = std::io::Cursor::new(body.clone());
    let mut sink = upload_sink();
    let mut seen: Vec<Vec<u8>> = Vec::new();
    let mut given: Vec<Duration> = Vec::new();
    let outcome = sink.upload_with_retry(
        &mut source,
        Duration::from_secs(60),
        |_client, _bucket, reader, timeout| {
            given.push(timeout);
            let mut got = Vec::new();
            if seen.is_empty() {
                // The first try reads part of the body and then fails.
                let mut part = [0_u8; 300];
                reader.read_exact(&mut part).unwrap();
                got.extend_from_slice(&part);
                seen.push(got);
                return Err(ObjectError::Deadline);
            }
            reader.read_to_end(&mut got).unwrap();
            seen.push(got);
            Ok(stored_object())
        },
    );
    assert_eq!(outcome, Ok(stored_object()));
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0][..], body[..300]);
    assert_eq!(seen[1], body, "the second try sends the whole body");
    assert_eq!(given[0], Duration::from_secs(60));
    assert!(
        given[1] < given[0] && !given[1].is_zero(),
        "a repeat gets what is left of the time: {given:?}"
    );
    assert_eq!(
        sink.take_retries(),
        [SinkRetry {
            stage: FileStage::Upload,
            class: StorageClass::Timeout,
            attempt: 1,
            max_attempts: 4,
        }]
    );
    assert_eq!(sink.storage_class(), None, "the upload ended well");
}

#[test]
fn an_upload_that_keeps_timing_out_is_tried_four_times_and_ends_with_its_class() {
    let mut source = std::io::Cursor::new(data(10));
    let mut sink = upload_sink();
    let mut calls = 0;
    let outcome = sink.upload_with_retry(
        &mut source,
        Duration::from_secs(60),
        |_client, _bucket, _reader, _timeout| {
            calls += 1;
            Err(ObjectError::Deadline)
        },
    );
    assert_eq!(outcome, Err(ObjectError::Deadline));
    assert_eq!(calls, 4, "the first try and three repeats");
    let retries = sink.take_retries();
    assert_eq!(
        retries
            .iter()
            .map(|retry| retry.attempt)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert!(
        retries
            .iter()
            .all(|retry| retry.stage == FileStage::Upload && retry.max_attempts == 4)
    );
    assert_eq!(sink.storage_class(), Some(StorageClass::Timeout));
}

#[test]
fn an_upload_the_store_refuses_for_good_is_tried_once() {
    for error in [
        ObjectError::Conflict,
        ObjectError::NotFound,
        ObjectError::InvalidInput,
        ObjectError::Source,
        ObjectError::Integrity,
        // A storage error that carries no class is `other`: final.
        ObjectError::Storage,
    ] {
        let mut source = std::io::Cursor::new(data(10));
        let mut sink = upload_sink();
        let mut calls = 0;
        let outcome = sink.upload_with_retry(
            &mut source,
            Duration::from_secs(60),
            |_client, _bucket, _reader, _timeout| {
                calls += 1;
                Err(error)
            },
        );
        assert_eq!(outcome, Err(error), "{error}");
        assert_eq!(calls, 1, "{error}");
        assert!(sink.take_retries().is_empty(), "{error}");
    }
}

#[test]
fn a_body_read_past_what_the_sink_holds_is_never_sent_twice() {
    let mut source = std::io::Cursor::new(data(crate::upload_replay::REPLAY_LIMIT_BYTES + 10));
    let mut sink = upload_sink();
    let mut calls = 0;
    let outcome = sink.upload_with_retry(
        &mut source,
        Duration::from_secs(60),
        |_client, _bucket, reader, _timeout| {
            calls += 1;
            let mut all = Vec::new();
            reader.read_to_end(&mut all).unwrap();
            Err(ObjectError::Deadline)
        },
    );
    assert_eq!(outcome, Err(ObjectError::Deadline));
    assert_eq!(calls, 1, "some of the body is gone: the failure is final");
    assert!(sink.take_retries().is_empty());
    assert_eq!(
        sink.storage_class(),
        Some(StorageClass::Timeout),
        "the class of the failure is still said"
    );
}

#[test]
fn a_repeat_that_does_not_fit_in_the_time_left_is_not_made() {
    let mut source = std::io::Cursor::new(data(10));
    let mut sink = upload_sink();
    let mut calls = 0;
    let outcome = sink.upload_with_retry(
        &mut source,
        // Less than the first pause of 100 ms.
        Duration::from_millis(50),
        |_client, _bucket, _reader, _timeout| {
            calls += 1;
            Err(ObjectError::Deadline)
        },
    );
    assert_eq!(outcome, Err(ObjectError::Deadline));
    assert_eq!(calls, 1);
    assert!(sink.take_retries().is_empty());
}
