//! Bounded HTTP-to-object transfer for immutable binary objects.
//!
//! The source URL and request headers are deliberately never included in errors. The HTTP
//! transport must stream and must not follow redirects. Only a complete 200 response is accepted.
use runnel_core::execution::{
    ExecutionError, HttpMethod, HttpPort, HttpRequest, check_download_request,
};
use runnel_gcs_client::{GoogleStorageClient, StorageClient};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

/// The identity of a successfully stored immutable object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinaryObjectReceipt {
    pub path: String,
    pub generation: u64,
    pub bytes: u64,
    pub sha256: String,
}

/// A sink must create only when no object exists and verify bytes on recovery.
/// Implementations must not include request URLs or credentials in errors.
pub trait BinaryObjectSink {
    fn create(
        &mut self,
        bucket: &str,
        object: &str,
        spool: File,
        timeout: Duration,
    ) -> Result<u64, ExecutionError>;
    fn matching_generation(
        &mut self,
        bucket: &str,
        object: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, ExecutionError>;
    /// Read back the specified immutable generation and verify both size and SHA-256.
    fn verify_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError>;
}

/// Stream a complete HTTP response to a create-only object, with bounded memory and disk use.
///
/// `max_bytes` is a hard bound even when Content-Length is missing or false. The transport
/// must not follow redirects, as required by `HttpPort`. The target must match an explicit
/// HTTPS origin in `allowed_origins`; all headers are forbidden outside `credential_origin`.
/// The allowlist must be independently configured and reviewed, never derived from untrusted
/// payload URLs. HTTPS origin checks do not block private IPs or DNS rebinding; enforce suitable
/// DNS and network-egress policy separately and do not expose this as an arbitrary URL fetcher.
/// `expected_bytes`, when supplied, must match the complete body before any upload. A failed
/// create is reconciled by reading and hashing the existing object. Every receipt requires
/// exact-generation read-back verification. The operation shares one timeout; the anonymous
/// spool is removed on every exit, including error.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
pub fn transfer_binary(
    http: &mut dyn HttpPort,
    sink: &mut dyn BinaryObjectSink,
    request: &HttpRequest,
    bucket: &str,
    object: &str,
    allowed_origins: &[&str],
    credential_origin: &str,
    max_bytes: usize,
    expected_bytes: Option<u64>,
    timeout: Duration,
) -> Result<BinaryObjectReceipt, ExecutionError> {
    transfer_binary_inner(
        http,
        sink,
        request,
        bucket,
        ObjectKey::Fixed(object),
        allowed_origins,
        credential_origin,
        max_bytes,
        expected_bytes,
        timeout,
    )
}

/// Transfer to `<prefix>/<sha256>` so a change to the bytes creates a new immutable object.
/// The caller supplies a reviewed, stable identity prefix; URLs and credentials must not be
/// used as that identity. The same origin and network restrictions as [`transfer_binary`] apply.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
pub fn transfer_binary_content_addressed(
    http: &mut dyn HttpPort,
    sink: &mut dyn BinaryObjectSink,
    request: &HttpRequest,
    bucket: &str,
    prefix: &str,
    allowed_origins: &[&str],
    credential_origin: &str,
    max_bytes: usize,
    expected_bytes: Option<u64>,
    timeout: Duration,
) -> Result<BinaryObjectReceipt, ExecutionError> {
    if !valid_content_prefix(prefix) {
        return Err(ExecutionError::Configuration);
    }
    transfer_binary_inner(
        http,
        sink,
        request,
        bucket,
        ObjectKey::ContentAddressed(prefix),
        allowed_origins,
        credential_origin,
        max_bytes,
        expected_bytes,
        timeout,
    )
}

#[cfg(unix)]
enum ObjectKey<'a> {
    Fixed(&'a str),
    ContentAddressed(&'a str),
}

#[cfg(unix)]
fn valid_content_prefix(prefix: &str) -> bool {
    !prefix.is_empty()
        && prefix.len() <= 959
        && prefix.split('/').all(|segment| {
            !segment.is_empty()
                && segment != "."
                && segment != ".."
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        })
}

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn transfer_binary_inner(
    http: &mut dyn HttpPort,
    sink: &mut dyn BinaryObjectSink,
    request: &HttpRequest,
    bucket: &str,
    object_key: ObjectKey<'_>,
    allowed_origins: &[&str],
    credential_origin: &str,
    max_bytes: usize,
    expected_bytes: Option<u64>,
    timeout: Duration,
) -> Result<BinaryObjectReceipt, ExecutionError> {
    check_download_request(request, allowed_origins, credential_origin)?;
    if request.method != HttpMethod::Get
        || request.body.is_some()
        || !http.streams_bodies()
        || !http.supports_transport_options(&request.transport)
    {
        return Err(ExecutionError::UnsafeRequest);
    }
    if max_bytes == 0 || timeout.is_zero() {
        return Err(ExecutionError::Budget);
    }
    let limit = u64::try_from(max_bytes).map_err(|_| ExecutionError::Budget)?;
    if expected_bytes.is_some_and(|expected| expected > limit) {
        return Err(ExecutionError::Budget);
    }
    let started = Instant::now();
    let remaining = || {
        timeout
            .checked_sub(started.elapsed())
            .filter(|v| !v.is_zero())
            .ok_or(ExecutionError::Deadline)
    };
    let mut response = http.send_streaming(request, max_bytes, remaining()?)?;
    if response.status != 200 {
        return Err(ExecutionError::Response);
    }
    let lengths = response
        .headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map(|(_, value)| value.parse::<u64>().map_err(|_| ExecutionError::Response))
        .collect::<Result<Vec<_>, _>>()?;
    if lengths.len() > 1 {
        return Err(ExecutionError::Response);
    }
    let mut spool = anonymous_spool()?;
    let mut digest = Sha256::new();
    let mut size = 0_u64;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        remaining()?;
        let n = response
            .body
            .read(&mut buffer)
            .map_err(|_| ExecutionError::Http)?;
        if n == 0 {
            break;
        }
        size = size.checked_add(n as u64).ok_or(ExecutionError::Budget)?;
        if size > limit {
            return Err(ExecutionError::Budget);
        }
        digest.update(&buffer[..n]);
        spool
            .write_all(&buffer[..n])
            .map_err(|_| ExecutionError::Sink)?;
    }
    if lengths.first().is_some_and(|expected| *expected != size) {
        return Err(ExecutionError::Response);
    }
    if expected_bytes.is_some_and(|expected| expected != size) {
        return Err(ExecutionError::Response);
    }
    spool
        .seek(SeekFrom::Start(0))
        .map_err(|_| ExecutionError::Sink)?;
    let sha256 = hex::encode(digest.finalize());
    let object = match object_key {
        ObjectKey::Fixed(object) => object.to_owned(),
        ObjectKey::ContentAddressed(prefix) => format!("{prefix}/{sha256}"),
    };
    let generation = match sink.create(bucket, &object, spool, remaining()?) {
        Ok(generation) if generation > 0 => generation,
        _ => sink
            .matching_generation(bucket, &object, size, &sha256, remaining()?)?
            .filter(|generation| *generation > 0)
            .ok_or(ExecutionError::Sink)?,
    };
    sink.verify_generation(bucket, &object, generation, size, &sha256, remaining()?)?;
    Ok(BinaryObjectReceipt {
        path: object,
        generation,
        bytes: size,
        sha256,
    })
}

// Open exclusively with private permissions and unlink immediately, leaving only an open file
// descriptor. Predictable names do not allow substitution (create_new rejects existing paths).
#[cfg(unix)]
fn anonymous_spool() -> Result<File, ExecutionError> {
    use std::os::unix::fs::OpenOptionsExt;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    for _ in 0..128 {
        let path = std::env::temp_dir().join(format!(
            "runnel-binary-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
        {
            Ok(file) => {
                if std::fs::remove_file(&path).is_err() {
                    return Err(ExecutionError::Sink);
                }
                return Ok(file);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(ExecutionError::Sink),
        }
    }
    Err(ExecutionError::Sink)
}

impl BinaryObjectSink for GoogleStorageClient {
    fn create(
        &mut self,
        bucket: &str,
        object: &str,
        spool: File,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.create_object(bucket, object, spool, timeout)
    }

    fn matching_generation(
        &mut self,
        bucket: &str,
        object: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, ExecutionError> {
        self.existing_object(bucket, object, bytes, sha256, timeout)
            .map_err(|_| ExecutionError::Sink)
    }

    fn verify_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        let expected = runnel_core::commit::ObjectRef {
            path: object.to_owned(),
            generation,
            sha256: sha256.to_owned(),
            bytes,
            records: 0,
        };
        self.verify_output_control(bucket, &expected, timeout)
            .map_err(|_| ExecutionError::Sink)
    }
}

#[cfg(all(test, unix))]
#[path = "../tests/unit/binary_transfer/tests.rs"]
mod tests;
