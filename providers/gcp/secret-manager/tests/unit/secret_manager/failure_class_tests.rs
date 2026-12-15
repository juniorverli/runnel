//! A failed call is told by a closed class from the store's status alone: never its text.
use super::*;
use google_cloud_gax::error::{
    Error,
    rpc::{Code, Status},
};
use google_cloud_secretmanager_v1::model::AccessSecretVersionRequest;

/// A store that answers every read with the error its maker builds, and a canary in its text.
#[derive(Debug)]
struct Answering(fn() -> Error);
impl google_cloud_secretmanager_v1::stub::SecretManagerService for Answering {
    async fn access_secret_version(
        &self,
        _: AccessSecretVersionRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_secretmanager_v1::Result<
        google_cloud_gax::response::Response<AccessSecretVersionResponse>,
    > {
        Err((self.0)())
    }
}

fn status(code: Code) -> Error {
    Error::service(
        Status::default()
            .set_code(code)
            .set_message("SECRET-canary https://private.invalid/"),
    )
}

fn adapter(maker: fn() -> Error) -> SecretManager {
    SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(Answering(maker))),
        cache: Default::default(),
        coordination: None,
        failure: None,
    }
}

const RESOURCE: &str = "projects/test/secrets/key/versions/latest";

#[test]
fn a_failed_read_is_told_by_the_class_of_the_stores_status() {
    let cases: [(fn() -> Error, SecretClass); 9] = [
        (|| status(Code::PermissionDenied), SecretClass::Denied),
        (|| status(Code::Unauthenticated), SecretClass::Denied),
        (|| status(Code::NotFound), SecretClass::NotFound),
        (|| status(Code::FailedPrecondition), SecretClass::NotFound),
        (|| status(Code::DeadlineExceeded), SecretClass::Deadline),
        (|| status(Code::Unavailable), SecretClass::Unavailable),
        (|| status(Code::Internal), SecretClass::Unavailable),
        (|| Error::timeout("SECRET-canary"), SecretClass::Deadline),
        (|| Error::io("SECRET-canary"), SecretClass::Unavailable),
    ];
    for (maker, class) in cases {
        let mut adapter = adapter(maker);
        let error = adapter
            .access(RESOURCE, Duration::from_secs(1))
            .err()
            .unwrap();
        // The error is the value-free one it always was; the class is told apart from it.
        assert_eq!(error, ExecutionError::Secret, "{class:?}");
        assert_eq!(adapter.failure_class(&error), class);
        assert!(!format!("{error:?} {error}").contains("canary"));
        assert!(!class.as_str().contains("canary"));
    }
}

#[test]
fn a_deadline_error_is_a_deadline_whatever_was_kept_and_the_class_clears_on_the_next_call() {
    let mut adapter = adapter(|| status(Code::PermissionDenied));
    let error = adapter
        .access(RESOURCE, Duration::from_secs(1))
        .err()
        .unwrap();
    assert_eq!(adapter.failure_class(&error), SecretClass::Denied);
    assert_eq!(
        adapter.failure_class(&ExecutionError::Deadline),
        SecretClass::Deadline
    );
    // A zero time is refused before any call, and the earlier class is gone.
    assert_eq!(
        adapter.access(RESOURCE, Duration::ZERO).err().unwrap(),
        ExecutionError::Deadline
    );
    assert_eq!(
        adapter.failure_class(&ExecutionError::Secret),
        SecretClass::Unavailable
    );
}

#[test]
fn a_payload_that_fails_its_checks_is_invalid_not_unreachable() {
    crate::register_secret_syntax();
    #[derive(Debug)]
    struct BadChecksum;
    impl google_cloud_secretmanager_v1::stub::SecretManagerService for BadChecksum {
        async fn access_secret_version(
            &self,
            _: AccessSecretVersionRequest,
            _: google_cloud_gax::options::RequestOptions,
        ) -> google_cloud_secretmanager_v1::Result<
            google_cloud_gax::response::Response<AccessSecretVersionResponse>,
        > {
            Ok(google_cloud_gax::response::Response::from(
                AccessSecretVersionResponse::new()
                    .set_name("projects/test/secrets/key/versions/7")
                    .set_payload(
                        SecretPayload::new()
                            .set_data(b"synthetic-secret".to_vec())
                            .set_data_crc32c(0),
                    ),
            ))
        }
    }
    let mut adapter = SecretManager {
        runtime: Default::default(),
        client: Some(SecretManagerService::from_stub(BadChecksum)),
        cache: Default::default(),
        coordination: None,
        failure: None,
    };
    let error = adapter
        .access(RESOURCE, Duration::from_secs(1))
        .err()
        .unwrap();
    assert_eq!(adapter.failure_class(&error), SecretClass::Invalid);
}

#[test]
fn an_unusable_write_is_invalid_before_any_call() {
    let mut adapter = adapter(|| status(Code::Internal));
    for (secret, value) in [
        ("projects/test/secrets", "value"),
        ("projects/test/secrets/key", ""),
    ] {
        let error = adapter
            .add_version(secret, value, Duration::from_secs(1))
            .err()
            .unwrap();
        assert_eq!(adapter.failure_class(&error), SecretClass::Invalid);
    }
}
