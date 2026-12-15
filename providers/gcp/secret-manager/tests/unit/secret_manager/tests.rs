use super::*;
use google_cloud_secretmanager_v1::model::SecretPayload;

/// The registry is process-wide and idempotent; these tests check pins under the Secret Manager rules.
fn register_rules() {
    crate::register_secret_syntax();
}

#[derive(Debug)]
struct FailingSdk;
impl google_cloud_secretmanager_v1::stub::SecretManagerService for FailingSdk {
    async fn access_secret_version(
        &self,
        _: google_cloud_secretmanager_v1::model::AccessSecretVersionRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<AccessSecretVersionResponse>,
    > {
        Err(google_cloud_gax::error::Error::deser(
            "SECRET-canary https://private.invalid/",
        ))
    }
}

#[test]
fn sdk_error_chains_are_discarded() {
    let mut adapter = SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(FailingSdk)),
        cache: Default::default(),
        coordination: None,
        failure: None,
    };
    let error = adapter
        .access(
            "projects/test/secrets/key/versions/latest",
            Duration::from_secs(1),
        )
        .err()
        .unwrap();
    assert_eq!(error, ExecutionError::Secret);
    assert!(!format!("{error:?} {error}").contains("canary"));
    assert!(std::error::Error::source(&error).is_none());
}

#[derive(Debug)]
struct StalledSdk;
impl google_cloud_secretmanager_v1::stub::SecretManagerService for StalledSdk {
    async fn access_secret_version(
        &self,
        _: google_cloud_secretmanager_v1::model::AccessSecretVersionRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<AccessSecretVersionResponse>,
    > {
        std::future::pending().await
    }
}

#[test]
fn sdk_deadline_cancels_inflight_request() {
    let mut adapter = SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(StalledSdk)),
        cache: Default::default(),
        coordination: None,
        failure: None,
    };
    let error = adapter
        .access(
            "projects/test/secrets/key/versions/latest",
            Duration::from_millis(5),
        )
        .err()
        .unwrap();
    assert_eq!(error, ExecutionError::Deadline);
}

#[test]
fn resolved_secret_is_reused_by_its_version_pin() {
    let resource = "projects/test/secrets/key/versions/latest";
    let version = "projects/test/secrets/key/versions/7";
    let value = SecretValue {
        version: version.into(),
        value: "synthetic-secret".into(),
    };
    let mut adapter = SecretManager {
        runtime: Default::default(),
        // Access would fail if either alias missed the in-memory resolution.
        client: Some(SecretManagerService::from_stub(FailingSdk)),
        cache: BTreeMap::from([(resource.into(), value.clone()), (version.into(), value)]),
        coordination: None,
        failure: None,
    };
    assert_eq!(
        adapter
            .access(resource, Duration::from_secs(1))
            .unwrap()
            .version,
        version
    );
    assert_eq!(
        adapter
            .access(version, Duration::from_secs(1))
            .unwrap()
            .value,
        "synthetic-secret"
    );
}

#[test]
fn payload_integrity_and_version_are_required() {
    register_rules();
    let resource = "projects/test/secrets/key/versions/latest";
    let bytes = b"synthetic-secret";
    let response = AccessSecretVersionResponse::new()
        .set_name("projects/test/secrets/key/versions/7")
        .set_payload(
            SecretPayload::new()
                .set_data(bytes.to_vec())
                .set_data_crc32c(i64::from(crc32c::crc32c(bytes))),
        );
    assert_eq!(
        decode(resource, response.clone()).unwrap().value,
        "synthetic-secret"
    );
    let mut bad = response.clone();
    bad.payload.as_mut().unwrap().data_crc32c = Some(0);
    assert!(decode(resource, bad).is_err());
    let mut bad = response;
    bad.name = resource.into();
    assert!(decode(resource, bad).is_err());
}

#[test]
fn a_response_naming_the_project_by_number_is_accepted_for_a_project_id_reference() {
    register_rules();
    let resource = "projects/test-project/secrets/key/versions/latest";
    let bytes = b"synthetic-secret";
    let response = AccessSecretVersionResponse::new()
        .set_name("projects/12345/secrets/key/versions/7")
        .set_payload(
            SecretPayload::new()
                .set_data(bytes.to_vec())
                .set_data_crc32c(i64::from(crc32c::crc32c(bytes))),
        );
    let decoded = decode(resource, response).unwrap();
    assert_eq!(decoded.value, "synthetic-secret");
    assert_eq!(decoded.version, "projects/12345/secrets/key/versions/7");
}

#[derive(Debug, Default)]
struct WritingSdk {
    requests: std::sync::Mutex<Vec<google_cloud_secretmanager_v1::model::AddSecretVersionRequest>>,
    reply: Option<&'static str>,
}
impl google_cloud_secretmanager_v1::stub::SecretManagerService for WritingSdk {
    async fn access_secret_version(
        &self,
        _: google_cloud_secretmanager_v1::model::AccessSecretVersionRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<AccessSecretVersionResponse>,
    > {
        Err(google_cloud_gax::error::Error::deser("no reads here"))
    }

    async fn add_secret_version(
        &self,
        req: google_cloud_secretmanager_v1::model::AddSecretVersionRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<google_cloud_secretmanager_v1::model::SecretVersion>,
    > {
        self.requests.lock().unwrap().push(req);
        match self.reply {
            Some(name) => Ok(google_cloud_gax::response::Response::from(
                google_cloud_secretmanager_v1::model::SecretVersion::new().set_name(name),
            )),
            None => Err(google_cloud_gax::error::Error::deser(
                "SECRET-canary https://private.invalid/",
            )),
        }
    }
}

#[derive(Debug)]
struct Shared(std::sync::Arc<WritingSdk>);
impl google_cloud_secretmanager_v1::stub::SecretManagerService for Shared {
    async fn access_secret_version(
        &self,
        req: google_cloud_secretmanager_v1::model::AccessSecretVersionRequest,
        options: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<AccessSecretVersionResponse>,
    > {
        self.0.access_secret_version(req, options).await
    }
    async fn add_secret_version(
        &self,
        req: google_cloud_secretmanager_v1::model::AddSecretVersionRequest,
        options: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<google_cloud_secretmanager_v1::model::SecretVersion>,
    > {
        self.0.add_secret_version(req, options).await
    }
}

fn writer(sdk: WritingSdk) -> SecretManager {
    SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(sdk)),
        cache: Default::default(),
        coordination: None,
        failure: None,
    }
}

#[test]
fn a_rotated_value_is_added_as_a_checksummed_version_of_the_named_secret_only() {
    register_rules();
    let secret = "projects/test/secrets/key";
    let sdk = std::sync::Arc::new(WritingSdk {
        reply: Some("projects/test/secrets/key/versions/8"),
        ..WritingSdk::default()
    });
    let mut adapter = SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(Shared(sdk.clone()))),
        cache: Default::default(),
        coordination: None,
        failure: None,
    };
    // A secret named with a version (the core strips it; the adapter does too) is the parent.
    for named in [secret, "projects/test/secrets/key/versions/3"] {
        let version = adapter
            .add_version(named, "rotated-value", Duration::from_secs(1))
            .unwrap();
        assert_eq!(version, "projects/test/secrets/key/versions/8");
    }
    let requests = sdk.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        assert_eq!(request.parent, secret);
        let payload = request.payload.as_ref().unwrap();
        assert_eq!(payload.data.as_ref(), b"rotated-value");
        assert_eq!(
            payload.data_crc32c,
            Some(i64::from(crc32c::crc32c(b"rotated-value")))
        );
    }
}

#[test]
fn a_write_is_never_retried_and_its_errors_carry_nothing() {
    let sdk = std::sync::Arc::new(WritingSdk::default());
    let mut adapter = SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(Shared(sdk.clone()))),
        cache: Default::default(),
        coordination: None,
        failure: None,
    };
    let error = adapter
        .add_version(
            "projects/test/secrets/key",
            "rotated-canary",
            Duration::from_secs(1),
        )
        .unwrap_err();
    assert_eq!(error, ExecutionError::Secret);
    let text = format!("{error:?} {error}");
    assert!(!text.contains("canary") && !text.contains("private.invalid"));
    assert_eq!(sdk.requests.lock().unwrap().len(), 1);
}

#[test]
fn a_write_refuses_a_bad_target_or_value_and_a_version_of_another_secret() {
    let mut adapter = writer(WritingSdk {
        reply: Some("projects/test/secrets/other/versions/1"),
        ..WritingSdk::default()
    });
    let second = Duration::from_secs(1);
    for (secret, value) in [
        ("projects/test/secrets/key", ""),
        ("projects/test/secrets/key", "x"),
        ("secrets/key", "x"),
        ("projects/test/secrets/", "x"),
        ("projects/test/secrets/key/extra", "x"),
        ("", "x"),
    ] {
        assert_eq!(
            adapter.add_version(secret, value, second),
            Err(ExecutionError::Secret),
            "{secret:?} {value:?}"
        );
    }
    let big = "x".repeat(65_537);
    assert_eq!(
        adapter.add_version("projects/test/secrets/key", &big, second),
        Err(ExecutionError::Secret)
    );
    assert_eq!(
        adapter.add_version("projects/test/secrets/key", "x", Duration::ZERO),
        Err(ExecutionError::Deadline)
    );
}

#[test]
fn a_stalled_write_hits_the_run_deadline() {
    #[derive(Debug)]
    struct Stalled;
    impl google_cloud_secretmanager_v1::stub::SecretManagerService for Stalled {
        async fn add_secret_version(
            &self,
            _: google_cloud_secretmanager_v1::model::AddSecretVersionRequest,
            _: google_cloud_gax::options::RequestOptions,
        ) -> google_cloud_secretmanager_v1::Result<
            google_cloud_gax::response::Response<
                google_cloud_secretmanager_v1::model::SecretVersion,
            >,
        > {
            std::future::pending().await
        }
    }
    let mut adapter = SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(Stalled)),
        cache: Default::default(),
        coordination: None,
        failure: None,
    };
    assert_eq!(
        adapter.add_version("projects/test/secrets/key", "x", Duration::from_millis(5)),
        Err(ExecutionError::Deadline)
    );
}

#[test]
fn a_write_drops_the_cached_reads_of_its_secret_and_keeps_the_new_version() {
    register_rules();
    let stale = SecretValue {
        version: "projects/test/secrets/key/versions/7".into(),
        value: "old".into(),
    };
    let other = SecretValue {
        version: "projects/test/secrets/other/versions/1".into(),
        value: "other".into(),
    };
    let mut adapter = writer(WritingSdk {
        reply: Some("projects/test/secrets/key/versions/8"),
        ..WritingSdk::default()
    });
    adapter.cache = BTreeMap::from([
        (
            "projects/test/secrets/key/versions/latest".into(),
            stale.clone(),
        ),
        (stale.version.clone(), stale),
        (other.version.clone(), other),
    ]);
    adapter
        .add_version("projects/test/secrets/key", "new", Duration::from_secs(1))
        .unwrap();
    // `latest` is read again (the stub has no read, so it fails); the other secret is kept; the
    // written version reads back without a request.
    assert!(
        adapter
            .access(
                "projects/test/secrets/key/versions/latest",
                Duration::from_secs(1)
            )
            .is_err()
    );
    assert!(
        adapter
            .access(
                "projects/test/secrets/other/versions/1",
                Duration::from_secs(1)
            )
            .is_ok()
    );
    let read = adapter
        .access(
            "projects/test/secrets/key/versions/8",
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(read.value, "new");
    assert!(adapter.writer().is_some());
}

#[test]
fn a_valid_write_answered_with_another_secrets_version_is_refused_and_not_cached() {
    let mut adapter = writer(WritingSdk {
        reply: Some("projects/test/secrets/other/versions/1"),
        ..WritingSdk::default()
    });
    assert_eq!(
        adapter.add_version("projects/test/secrets/key", "x", Duration::from_secs(1)),
        Err(ExecutionError::Secret)
    );
    assert!(adapter.cache.keys().all(|k| !k.contains("/secrets/other/")));
}

#[derive(Debug)]
struct RotationSdk {
    allowed: bool,
    stalled: bool,
    failing_read: bool,
    events: RotationEvents,
}
impl google_cloud_secretmanager_v1::stub::SecretManagerService for RotationSdk {
    async fn test_iam_permissions(
        &self,
        request: google_cloud_iam_v1::model::TestIamPermissionsRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<
            google_cloud_iam_v1::model::TestIamPermissionsResponse,
        >,
    > {
        assert_eq!(request.resource, "projects/test/secrets/key");
        assert_eq!(request.permissions, ["secretmanager.versions.add"]);
        self.events.lock().unwrap().push("permission".into());
        if self.stalled {
            return std::future::pending().await;
        }
        let permissions = if self.allowed {
            vec!["secretmanager.versions.add"]
        } else {
            vec![]
        };
        Ok(google_cloud_gax::response::Response::from(
            google_cloud_iam_v1::model::TestIamPermissionsResponse::new()
                .set_permissions(permissions),
        ))
    }
    async fn access_secret_version(
        &self,
        request: google_cloud_secretmanager_v1::model::AccessSecretVersionRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<AccessSecretVersionResponse>,
    > {
        self.events
            .lock()
            .unwrap()
            .push(format!("read:{}", request.name));
        if self.failing_read {
            return Err(google_cloud_gax::error::Error::deser(
                "SECRET-canary private.invalid",
            ));
        }
        // Simulate an eventually consistent latest alias behind the completed guard version.
        let version = request.name.replace("/latest", "/2");
        let payload = b"fresh-secret";
        Ok(google_cloud_gax::response::Response::from(
            AccessSecretVersionResponse::new()
                .set_name(version)
                .set_payload(
                    SecretPayload::new()
                        .set_data(payload.to_vec())
                        .set_data_crc32c(i64::from(crc32c::crc32c(payload))),
                ),
        ))
    }
}

struct Coordinator {
    events: RotationEvents,
}
impl rotation::RotationCoordinator for Coordinator {
    fn claim(&mut self, secret: &str, _: Duration) -> Result<Option<String>, ExecutionError> {
        self.events.lock().unwrap().push(format!("claim:{secret}"));
        Ok(Some(format!("{secret}/versions/3")))
    }
    fn release(
        &mut self,
        secret: &str,
        version: Option<&str>,
        _: Duration,
    ) -> Result<(), ExecutionError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("release:{secret}:{}", version.unwrap()));
        Ok(())
    }
}

type RotationEvents = std::sync::Arc<std::sync::Mutex<Vec<String>>>;

fn rotating_adapter(allowed: bool, stalled: bool) -> (SecretManager, RotationEvents) {
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let adapter = SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(RotationSdk {
            allowed,
            stalled,
            failing_read: false,
            events: events.clone(),
        })),
        cache: BTreeMap::from([(
            "projects/test/secrets/key/versions/latest".into(),
            SecretValue {
                version: "projects/test/secrets/key/versions/1".into(),
                value: "stale".into(),
            },
        )]),
        coordination: Some(Box::new(Coordinator {
            events: events.clone(),
        })),
        failure: None,
    };
    (adapter, events)
}

#[test]
fn permission_is_checked_then_claimed_latest_is_read_without_the_old_cache() {
    register_rules();
    let (mut adapter, events) = rotating_adapter(true, false);
    // A numbered alias still claims the same credential, independent of pipeline/run IDs.
    let value = adapter
        .begin_rotation(
            "projects/test/secrets/key/versions/1",
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(value.version, "projects/test/secrets/key/versions/3");
    assert_eq!(value.value, "fresh-secret");
    assert_eq!(
        *events.lock().unwrap(),
        [
            "permission",
            "claim:projects/test/secrets/key",
            "read:projects/test/secrets/key/versions/latest",
            "read:projects/test/secrets/key/versions/3",
        ]
    );
    adapter
        .finish_rotation(
            "projects/test/secrets/key",
            &value.version,
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(
        events.lock().unwrap().last().unwrap(),
        "release:projects/test/secrets/key:projects/test/secrets/key/versions/3"
    );
}

#[test]
fn denied_or_timed_out_permission_never_claims_or_reads_the_credential() {
    for (allowed, stalled) in [(false, false), (true, true)] {
        let (mut adapter, events) = rotating_adapter(allowed, stalled);
        let error = adapter
            .begin_rotation("projects/test/secrets/key", Duration::from_millis(10))
            .err()
            .unwrap();
        assert_eq!(error, ExecutionError::Secret);
        assert_eq!(*events.lock().unwrap(), ["permission"]);
    }
}

#[test]
fn a_failed_fresh_read_releases_the_unspent_claim_without_leaking_sdk_errors() {
    let (mut adapter, events) = rotating_adapter(true, false);
    adapter.client = Some(SecretManagerService::from_stub(RotationSdk {
        allowed: true,
        stalled: false,
        failing_read: true,
        events: events.clone(),
    }));
    let error = adapter
        .begin_rotation("projects/test/secrets/key", Duration::from_secs(1))
        .err()
        .unwrap();
    assert_eq!(error, ExecutionError::Secret);
    assert!(!format!("{error:?} {error}").contains("canary"));
    assert_eq!(
        events.lock().unwrap().last().unwrap(),
        "release:projects/test/secrets/key:projects/test/secrets/key/versions/3"
    );
}
