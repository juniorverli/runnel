//! The Blob service client: the object store's [`StorageClient`] over the Blob service REST API.
//! Conditional writes use `If-None-Match: *` and `If-Match`, on Put Blob, Put Block List, Copy Blob
//! and Delete Blob. A generation is the blob's ETag (see [`crate::generation`]).
use crate::credential::BlobCredential;
use crate::endpoint::BlobEndpoint;
use crate::errors::Kind;
use crate::generation::{etag_of_generation, generation_of_etag};
use crate::rest::{self, Call, Reply};
use crate::signing;
use base64::Engine as _;
use runnel_core::commit::{
    CasResult, CommitError, ListedObject, MAX_POINTER_BYTES, ObjectRef, StagedListing,
    VersionedObject,
};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{
    ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpTransportOptions,
};
use runnel_core::file_download::StorageClass;
use runnel_core::object_failure::{class_of_status, cleanup_failed};
use runnel_http::{ClientSettings, HttpsClient};
use runnel_object_store::{ListingFailure, StorageClient, log_unreadable_etag};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Objects above this size are uploaded as blocks and committed with one Put Block List.
pub const BLOCK_THRESHOLD: usize = 64 * 1024 * 1024;
/// The size of one block of a block upload. The service accepts up to 4000 MiB per block.
pub const BLOCK_SIZE: usize = 16 * 1024 * 1024;
/// The page size of a listing: the service's maximum.
const LIST_PAGE_SIZE: u32 = 5000;
/// The largest reply of a call that expects no body or a small one.
const SMALL_REPLY_BYTES: usize = 64 * 1024;
/// The largest listing page read.
const LIST_REPLY_BYTES: usize = 16 * 1024 * 1024;
/// The component the client names in the events it says.
const COMPONENT: &str = "azure_blob";
/// The step of the abort of a copy that is still pending at the deadline.
const COPY_ABORT_STEP: &str = "copy_abort";
/// How often a pending copy is polled.
const COPY_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// How long an abort of a pending copy may take.
const COPY_ABORT_TIMEOUT: Duration = Duration::from_secs(10);
/// The blob a write-access check puts one uncommitted block to. An uncommitted block creates no blob.
const ACCESS_PROBE_BLOB: &str = "runnel-write-probe";
/// The location prefix that messages print for this client.
const LOCATION_SCHEME: &str = "azure-blob://";

/// Whether a request sets a precondition on its blob.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Condition {
    None,
    /// `If-None-Match: *`: the blob must not exist.
    Absent,
    /// `If-Match: <etag>`: the blob must still carry this ETag.
    Match(String),
}

impl Condition {
    fn apply(&self, headers: &mut BTreeMap<String, String>) {
        match self {
            Self::None => {}
            Self::Absent => {
                headers.insert("if-none-match".to_owned(), "*".to_owned());
            }
            Self::Match(etag) => {
                headers.insert("if-match".to_owned(), etag.clone());
            }
        }
    }
}

/// The Blob service client over the HTTP port `H`. Production uses [`HttpsClient`], which applies
/// the egress and plain-HTTP rules of `common/http`; a test may pass its own port.
pub struct AzureBlobClient<H = HttpsClient> {
    http: H,
    endpoint: BlobEndpoint,
    credential: BlobCredential,
}

impl AzureBlobClient<HttpsClient> {
    /// The production client: the hardened HTTP stack, with the egress and plain-HTTP settings given.
    ///
    /// # Errors
    /// `Configuration` or `Http` when the HTTP client cannot be built from the settings.
    pub fn new(
        endpoint: BlobEndpoint,
        credential: BlobCredential,
        settings: ClientSettings,
    ) -> Result<Self, ExecutionError> {
        Ok(Self::with_http(
            HttpsClient::with_settings(settings)?,
            endpoint,
            credential,
        ))
    }
}

impl<H: HttpPort> AzureBlobClient<H> {
    /// A client over `http`, for the endpoint and credential given.
    pub fn with_http(http: H, endpoint: BlobEndpoint, credential: BlobCredential) -> Self {
        Self {
            http,
            endpoint,
            credential,
        }
    }

    /// The endpoint this client sends to.
    pub fn endpoint(&self) -> &BlobEndpoint {
        &self.endpoint
    }
}

/// The time left before `deadline`, or `Deadline` once it has passed.
fn remaining(deadline: Instant) -> Result<Duration, ExecutionError> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or(ExecutionError::Deadline)
}

/// As [`remaining`], for the commit port's errors.
fn remaining_commit(deadline: Instant) -> Result<Duration, CommitError> {
    remaining(deadline).map_err(|_| CommitError::StoreFailure)
}

/// The block ID of block `index`: the base64 of its eight-digit number, so that every ID of one
/// blob has the same length.
fn block_id(index: usize) -> String {
    base64::engine::general_purpose::STANDARD.encode(format!("{index:08}"))
}

fn query(name: &str, value: &str) -> (String, String) {
    (name.to_owned(), value.to_owned())
}

/// The generation of a successful reply, from its ETag.
fn generation_of_reply(reply: &Reply) -> Option<u64> {
    reply.etag().and_then(generation_of_etag)
}

/// The store failure for a successful reply whose ETag names no generation. The refusal is logged
/// with its operation and blob name, so the reason survives the port's bare `StoreFailure`.
fn unreadable_reply(operation: &str, blob: &str, reply: &Reply) -> CommitError {
    log_unreadable_etag("azure_blob", operation, blob, reply.etag());
    CommitError::StoreFailure
}

/// The listing entry of one `<Blob>` element.
fn listed_object(blob: &str) -> Result<ListedObject, CommitError> {
    let path = crate::xml::text_of(blob, "Name").ok_or(CommitError::StoreFailure)?;
    let etag = crate::xml::text_of(blob, "Etag");
    let generation = etag
        .as_deref()
        .and_then(generation_of_etag)
        .ok_or_else(|| {
            log_unreadable_etag("azure_blob", "list_page", &path, etag.as_deref());
            CommitError::StoreFailure
        })?;
    let updated_at = crate::xml::text_of(blob, "Last-Modified")
        .and_then(|text| chrono::DateTime::parse_from_rfc2822(&text).ok())
        .map(|time| time.with_timezone(&chrono::Utc))
        .ok_or(CommitError::StoreFailure)?;
    let bytes = crate::xml::text_of(blob, "Content-Length")
        .and_then(|text| text.parse::<u64>().ok())
        .ok_or(CommitError::StoreFailure)?;
    Ok(ListedObject {
        path,
        generation,
        updated_at,
        bytes,
    })
}

impl<H: HttpPort + Send> AzureBlobClient<H> {
    /// Signs and sends one call. Any status is an answer; a transport failure is an error, and a
    /// reply over `max_bytes` is `HttpResponseBudget`.
    fn send(
        &mut self,
        call: Call,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Reply, ExecutionError> {
        let Call {
            method,
            path,
            query,
            mut headers,
            body,
        } = call;
        headers.insert("x-ms-version".to_owned(), rest::API_VERSION.to_owned());
        headers.insert("x-ms-date".to_owned(), rest::http_date(chrono::Utc::now()));
        let body_len = body.as_ref().map_or(0, Vec::len);
        let mut shared_access_signature = None;
        match &mut self.credential {
            BlobCredential::SharedKey { account, key } => {
                let request = signing::Request {
                    method: method.as_str(),
                    headers: &headers,
                    body_len,
                    account: account.as_str(),
                    path: &path,
                    query: &query,
                };
                let authorization =
                    signing::authorization(account.as_str(), key.as_slice(), &request)?;
                headers.insert("authorization".to_owned(), authorization);
            }
            BlobCredential::SharedAccessSignature(signature) => {
                shared_access_signature = Some(signature.clone());
            }
            BlobCredential::Token(source) => {
                let token = source.access_token(timeout)?;
                headers.insert("authorization".to_owned(), format!("Bearer {token}"));
            }
        }
        let request = HttpRequest {
            url: rest::url(
                &self.endpoint,
                &path,
                &query,
                shared_access_signature.as_deref(),
            ),
            method,
            headers,
            body,
            json_rpc_id: None,
            transport: HttpTransportOptions::default(),
        };
        let response = self.http.send(&request, max_bytes, timeout)?;
        Ok(rest::reply(response))
    }

    /// Get Blob, with an optional precondition. The reply's body is at most `max_bytes`.
    fn get_blob(
        &mut self,
        container: &str,
        blob: &str,
        condition: Condition,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Reply, ExecutionError> {
        let mut headers = BTreeMap::new();
        condition.apply(&mut headers);
        let path = self.endpoint.resource_path(container, Some(blob));
        self.send(
            Call {
                method: HttpMethod::Get,
                path,
                query: Vec::new(),
                headers,
                body: None,
            },
            max_bytes,
            timeout,
        )
    }

    /// Get Blob Properties (a HEAD), with an optional precondition.
    fn head_blob(
        &mut self,
        container: &str,
        blob: &str,
        condition: Condition,
        timeout: Duration,
    ) -> Result<Reply, ExecutionError> {
        let mut headers = BTreeMap::new();
        condition.apply(&mut headers);
        let path = self.endpoint.resource_path(container, Some(blob));
        self.send(
            Call {
                method: HttpMethod::Head,
                path,
                query: Vec::new(),
                headers,
                body: None,
            },
            SMALL_REPLY_BYTES,
            timeout,
        )
    }

    /// Put Blob of a whole body, with a precondition.
    fn put_blob(
        &mut self,
        container: &str,
        blob: &str,
        data: Vec<u8>,
        condition: Condition,
        timeout: Duration,
    ) -> Result<Reply, ExecutionError> {
        let mut headers = BTreeMap::new();
        headers.insert("x-ms-blob-type".to_owned(), "BlockBlob".to_owned());
        condition.apply(&mut headers);
        let path = self.endpoint.resource_path(container, Some(blob));
        self.send(
            Call {
                method: HttpMethod::Put,
                path,
                query: Vec::new(),
                headers,
                body: Some(data),
            },
            SMALL_REPLY_BYTES,
            timeout,
        )
    }

    /// The block upload of an object: one Put Block per block, then one Put Block List that commits
    /// them under `condition`. A failure before the list leaves uncommitted blocks, which the
    /// service discards after a week; they name no blob.
    fn put_blocks(
        &mut self,
        container: &str,
        blob: &str,
        data: &[u8],
        condition: Condition,
        deadline: Instant,
    ) -> Result<Reply, ExecutionError> {
        let mut ids = Vec::new();
        for (index, block) in data.chunks(BLOCK_SIZE).enumerate() {
            let id = block_id(index);
            let path = self.endpoint.resource_path(container, Some(blob));
            let reply = self.send(
                Call {
                    method: HttpMethod::Put,
                    path,
                    query: vec![query("comp", "block"), query("blockid", &id)],
                    headers: BTreeMap::new(),
                    body: Some(block.to_vec()),
                },
                SMALL_REPLY_BYTES,
                remaining(deadline)?,
            )?;
            if reply.status != 201 {
                return Err(ExecutionError::Response);
            }
            ids.push(id);
        }
        let mut headers = BTreeMap::new();
        condition.apply(&mut headers);
        let path = self.endpoint.resource_path(container, Some(blob));
        self.send(
            Call {
                method: HttpMethod::Put,
                path,
                query: vec![query("comp", "blocklist")],
                headers,
                body: Some(crate::xml::block_list(&ids).into_bytes()),
            },
            SMALL_REPLY_BYTES,
            remaining(deadline)?,
        )
    }

    /// Delete Blob of the blob at exactly the ETag of `generation`.
    fn delete_blob_at(
        &mut self,
        container: &str,
        blob: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<Reply, ExecutionError> {
        let mut headers = BTreeMap::new();
        Condition::Match(etag_of_generation(generation)).apply(&mut headers);
        let path = self.endpoint.resource_path(container, Some(blob));
        self.send(
            Call {
                method: HttpMethod::Delete,
                path,
                query: Vec::new(),
                headers,
                body: None,
            },
            SMALL_REPLY_BYTES,
            timeout,
        )
    }

    /// Lists the container's blobs under `prefix`, page by page, with the service's markers. More
    /// than `max_objects` fails with `StagingLimitExceeded`, and the paging stops there. A failure
    /// also carries how many blobs the listing held by then.
    fn list_sized_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, ListingFailure> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure.into());
        }
        let mut listed = Vec::new();
        match self.list_pages(bucket, prefix, max_objects, timeout, &mut listed) {
            Ok(()) => Ok(listed),
            Err(error) => Err(ListingFailure::new(error, listed.len() as u64)),
        }
    }

    /// Page through the listing into `listed`, so a failure leaves what was listed before it.
    fn list_pages(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
        listed: &mut Vec<ListedObject>,
    ) -> Result<(), CommitError> {
        let deadline = Instant::now() + timeout;
        let mut marker: Option<String> = None;
        loop {
            let page_timeout = remaining_commit(deadline)?;
            let reply = self
                .list_page(bucket, prefix, marker.as_deref(), page_timeout)
                .map_err(|_| CommitError::StoreFailure)?;
            if reply.status != 200 {
                return Err(CommitError::StoreFailure);
            }
            let xml = std::str::from_utf8(&reply.body).map_err(|_| CommitError::StoreFailure)?;
            for blob in crate::xml::elements(xml, "Blob") {
                if listed.len() >= max_objects {
                    return Err(CommitError::StagingLimitExceeded);
                }
                listed.push(listed_object(blob)?);
            }
            marker = crate::xml::text_of(xml, "NextMarker").filter(|next| !next.is_empty());
            if marker.is_none() {
                return Ok(());
            }
        }
    }

    /// One page of a container listing.
    fn list_page(
        &mut self,
        container: &str,
        prefix: &str,
        marker: Option<&str>,
        timeout: Duration,
    ) -> Result<Reply, ExecutionError> {
        let mut parameters = vec![query("restype", "container"), query("comp", "list")];
        if !prefix.is_empty() {
            parameters.push(query("prefix", prefix));
        }
        if let Some(marker) = marker {
            parameters.push(query("marker", marker));
        }
        parameters.push(query("maxresults", &LIST_PAGE_SIZE.to_string()));
        let path = self.endpoint.resource_path(container, None);
        self.send(
            Call {
                method: HttpMethod::Get,
                path,
                query: parameters,
                headers: BTreeMap::new(),
                body: None,
            },
            LIST_REPLY_BYTES,
            timeout,
        )
    }

    /// The version of a blob read under `condition`: its bytes and generation. `None` when the blob
    /// is missing. A body over `max_bytes` fails with `too_large`.
    fn read_versioned(
        &mut self,
        container: &str,
        blob: &str,
        max_bytes: usize,
        timeout: Duration,
        too_large: CommitError,
    ) -> Result<Option<VersionedObject>, CommitError> {
        match self.get_blob(container, blob, Condition::None, max_bytes, timeout) {
            Ok(reply) if reply.status == 200 => {
                let generation = generation_of_reply(&reply)
                    .ok_or_else(|| unreadable_reply("read_versioned", blob, &reply))?;
                Ok(Some(VersionedObject {
                    bytes: reply.body,
                    generation,
                }))
            }
            Ok(reply) if reply.kind() == Kind::Missing => Ok(None),
            Ok(_) => Err(CommitError::StoreFailure),
            Err(ExecutionError::HttpResponseBudget { .. }) => Err(too_large),
            Err(_) => Err(CommitError::StoreFailure),
        }
    }

    /// The bytes of exactly the generation an object reference names, checked against its size and
    /// digest. A missing or replaced generation, or different content, is `InvalidPreparedOutput`.
    fn read_expected(
        &mut self,
        container: &str,
        expected: &ObjectRef,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        if expected.generation == 0 {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let max_bytes = usize::try_from(expected.bytes)
            .ok()
            .and_then(|bytes| bytes.checked_add(1))
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let condition = Condition::Match(etag_of_generation(expected.generation));
        match self.get_blob(container, &expected.path, condition, max_bytes, timeout) {
            Ok(reply) if reply.status == 200 => {
                // An ETag this crate cannot read leaves the blob's identity unknown: a store failure,
                // not evidence that the output is wrong.
                let generation = generation_of_reply(&reply)
                    .ok_or_else(|| unreadable_reply("read_expected", &expected.path, &reply))?;
                if generation != expected.generation
                    || reply.body.len() as u64 != expected.bytes
                    || sha256_hex(&reply.body) != expected.sha256
                {
                    return Err(CommitError::InvalidPreparedOutput);
                }
                Ok(reply.body)
            }
            Ok(reply) if matches!(reply.kind(), Kind::Missing | Kind::Condition) => {
                Err(CommitError::InvalidPreparedOutput)
            }
            Ok(_) => Err(CommitError::StoreFailure),
            Err(ExecutionError::HttpResponseBudget { .. }) => {
                Err(CommitError::InvalidPreparedOutput)
            }
            Err(_) => Err(CommitError::StoreFailure),
        }
    }

    /// Waits for a pending copy of `blob` to finish, polling its properties until the deadline. A
    /// copy still pending at the deadline is aborted and the call fails: its outcome is then not
    /// known to the caller, as with any unanswered write.
    fn await_copy(
        &mut self,
        container: &str,
        blob: &str,
        copy_id: Option<String>,
        deadline: Instant,
    ) -> Result<u64, CommitError> {
        loop {
            std::thread::sleep(COPY_POLL_INTERVAL);
            let Ok(timeout) = remaining(deadline) else {
                break;
            };
            let reply = self
                .head_blob(container, blob, Condition::None, timeout)
                .map_err(|_| CommitError::StoreFailure)?;
            if reply.status == 200 {
                return match reply.header("x-ms-copy-status") {
                    Some("pending") => continue,
                    Some("success") => generation_of_reply(&reply).ok_or(CommitError::StoreFailure),
                    _ => Err(CommitError::StoreFailure),
                };
            }
            // The destination may not be visible yet; any other answer ends the wait.
            if reply.kind() != Kind::Missing {
                return Err(CommitError::StoreFailure);
            }
        }
        if let Some(copy_id) = copy_id {
            let path = self.endpoint.resource_path(container, Some(blob));
            let mut headers = BTreeMap::new();
            headers.insert("x-ms-copy-action".to_owned(), "abort".to_owned());
            // The outcome of the abort changes nothing: the call fails either way. An abort that
            // fails is said once, with its step and the class of the answer, never its text.
            let aborted = self.send(
                Call {
                    method: HttpMethod::Put,
                    path,
                    query: vec![query("comp", "copy"), query("copyid", &copy_id)],
                    headers,
                    body: Some(Vec::new()),
                },
                SMALL_REPLY_BYTES,
                COPY_ABORT_TIMEOUT,
            );
            let class = match aborted {
                Ok(reply) if (200..300).contains(&reply.status) => None,
                Ok(reply) => Some(class_of_status(reply.status)),
                Err(ExecutionError::Deadline) => Some(StorageClass::Timeout),
                Err(_) => Some(StorageClass::Transport),
            };
            if let Some(class) = class {
                cleanup_failed(COMPONENT, COPY_ABORT_STEP, class);
            }
        }
        Err(CommitError::StoreFailure)
    }
}

impl<H: HttpPort + Send> StorageClient for AzureBlobClient<H> {
    fn location_scheme(&self) -> &'static str {
        LOCATION_SCHEME
    }

    fn read_latest_bounded(
        &mut self,
        bucket: &str,
        object: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if timeout.is_zero() || max_bytes == 0 {
            return Err(CommitError::StoreFailure);
        }
        self.read_versioned(
            bucket,
            object,
            max_bytes,
            timeout,
            CommitError::ViewMaterializationLimitExceeded,
        )
    }

    /// Writes one uncommitted block to a probe name. Put Block needs write permission, as creating
    /// an object does, and an uncommitted block creates no blob, so no object is written.
    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let path = self.endpoint.resource_path(bucket, Some(ACCESS_PROBE_BLOB));
        let reply = self.send(
            Call {
                method: HttpMethod::Put,
                path,
                query: vec![query("comp", "block"), query("blockid", &block_id(0))],
                headers: BTreeMap::new(),
                body: Some(vec![0]),
            },
            SMALL_REPLY_BYTES,
            timeout,
        )?;
        if reply.status == 201 {
            Ok(())
        } else {
            Err(ExecutionError::Sink)
        }
    }

    /// Creates the blob only when none exists: a single Put Blob, or a block upload above
    /// [`BLOCK_THRESHOLD`]. The generation is the ETag the service returned.
    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let deadline = Instant::now() + timeout;
        let reply = if data.len() <= BLOCK_THRESHOLD {
            self.put_blob(bucket, object, data, Condition::Absent, timeout)?
        } else {
            self.put_blocks(bucket, object, &data, Condition::Absent, deadline)?
        };
        if reply.status != 201 {
            return Err(ExecutionError::Sink);
        }
        generation_of_reply(&reply).ok_or(ExecutionError::Sink)
    }

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        self.read_versioned(
            bucket,
            object,
            MAX_POINTER_BYTES,
            timeout,
            CommitError::PointerTooLarge,
        )
    }

    /// Replaces the blob only while it carries `expected_generation`'s ETag (or, for `None`, does not
    /// exist). A 412 is a conflict, unless the blob already holds exactly `data`: then an earlier
    /// attempt, whose answer was lost, applied this write, and its generation is the result.
    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if timeout.is_zero() || data.len() > MAX_POINTER_BYTES {
            return Err(CommitError::StoreFailure);
        }
        let condition = match expected_generation {
            None => Condition::Absent,
            Some(0) => return Err(CommitError::StoreFailure),
            Some(generation) => Condition::Match(etag_of_generation(generation)),
        };
        let deadline = Instant::now() + timeout;
        let reply = self
            .put_blob(bucket, object, data.clone(), condition, timeout)
            .map_err(|_| CommitError::StoreFailure)?;
        if reply.status == 201 {
            let generation = generation_of_reply(&reply).ok_or(CommitError::StoreFailure)?;
            return Ok(CasResult::Written { generation });
        }
        match reply.kind() {
            Kind::Condition => {
                let current = self.read_versioned(
                    bucket,
                    object,
                    MAX_POINTER_BYTES,
                    remaining_commit(deadline)?,
                    CommitError::PointerTooLarge,
                )?;
                match current {
                    Some(current) if current.bytes == data => Ok(CasResult::Written {
                        generation: current.generation,
                    }),
                    _ => Ok(CasResult::Conflict),
                }
            }
            // A conditional write to a blob that is gone fails with 404 (the Cloud Storage client's
            // generation match on a missing object fails with 412, which is the same conflict).
            Kind::Missing if expected_generation.is_some() => Ok(CasResult::Conflict),
            _ => Err(CommitError::StoreFailure),
        }
    }

    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        self.read_expected(bucket, object, timeout).map(|_| ())
    }

    fn read_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        if timeout.is_zero()
            || max_bytes == 0
            || object.bytes > u64::try_from(max_bytes).unwrap_or(u64::MAX)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        self.read_expected(bucket, object, timeout)
    }

    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.list_objects_limited(bucket, prefix, usize::MAX, timeout)
    }

    fn list_objects_limited(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        self.list_objects_limited_counted(bucket, prefix, max_objects, timeout)
            .map_err(|failure| failure.error)
    }

    fn list_objects_limited_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, ListingFailure> {
        Ok(self
            .list_sized_counted(bucket, prefix, max_objects, timeout)?
            .into_iter()
            .map(|object| StagedListing {
                path: object.path,
                generation: object.generation,
                updated_at: object.updated_at,
                bytes: object.bytes,
            })
            .collect())
    }

    fn list_sized_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.list_sized_counted(bucket, prefix, max_objects, timeout)
            .map_err(|failure| failure.error)
    }

    /// Delete Blob at exactly the generation's ETag. `false` when that ETag is no longer the blob's,
    /// because the blob is gone or was rewritten.
    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        if generation == 0 || timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        match self.delete_blob_at(bucket, object, generation, timeout) {
            Ok(reply) if reply.status == 202 => Ok(true),
            Ok(reply) if matches!(reply.kind(), Kind::Missing | Kind::Condition) => Ok(false),
            _ => Err(CommitError::StoreFailure),
        }
    }

    /// Copy Blob of the source at exactly its generation's ETag, to a destination that must not
    /// exist. A synchronous copy answers `success`; a pending one is polled until the deadline.
    /// `None` when the destination already exists.
    fn copy_object_create_only(
        &mut self,
        bucket: &str,
        source: &str,
        source_generation: u64,
        destination: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        if source_generation == 0 || timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let deadline = Instant::now() + timeout;
        let source_path = self.endpoint.resource_path(bucket, Some(source));
        let source_url = self.endpoint.url(&source_path);
        let mut headers = BTreeMap::new();
        headers.insert("x-ms-copy-source".to_owned(), source_url);
        headers.insert(
            "x-ms-source-if-match".to_owned(),
            etag_of_generation(source_generation),
        );
        Condition::Absent.apply(&mut headers);
        let path = self.endpoint.resource_path(bucket, Some(destination));
        let reply = self
            .send(
                Call {
                    method: HttpMethod::Put,
                    path,
                    query: Vec::new(),
                    headers,
                    body: Some(Vec::new()),
                },
                SMALL_REPLY_BYTES,
                remaining_commit(deadline)?,
            )
            .map_err(|_| CommitError::StoreFailure)?;
        if reply.status == 202 {
            return match reply.header("x-ms-copy-status") {
                Some("success") => generation_of_reply(&reply)
                    .map(Some)
                    .ok_or(CommitError::StoreFailure),
                Some("pending") => {
                    let copy_id = reply.header("x-ms-copy-id").map(str::to_owned);
                    self.await_copy(bucket, destination, copy_id, deadline)
                        .map(Some)
                }
                _ => Err(CommitError::StoreFailure),
            };
        }
        match reply.kind() {
            // The destination exists (If-None-Match), or the source ETag changed. The source's own
            // ETag tells the two apart: it still matches, so the destination is the reason.
            Kind::Condition => {
                let source_still_matches = Condition::Match(etag_of_generation(source_generation));
                match self.head_blob(
                    bucket,
                    source,
                    source_still_matches,
                    remaining_commit(deadline)?,
                ) {
                    Ok(check) if check.status == 200 => Ok(None),
                    _ => Err(CommitError::InvalidPreparedOutput),
                }
            }
            Kind::Missing => Err(CommitError::InvalidPreparedOutput),
            _ => Err(CommitError::StoreFailure),
        }
    }

    /// The generation and size of the object at `object` when it holds exactly `bytes` bytes with
    /// this SHA-256; `None` when it is absent or differs.
    fn existing_object(
        &mut self,
        bucket: &str,
        object: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let max_bytes =
            usize::try_from(bytes.saturating_add(1)).map_err(|_| CommitError::StoreFailure)?;
        match self.get_blob(bucket, object, Condition::None, max_bytes, timeout) {
            Ok(reply) if reply.status == 200 => {
                let generation = generation_of_reply(&reply).ok_or(CommitError::StoreFailure)?;
                Ok(
                    (reply.body.len() as u64 == bytes && sha256_hex(&reply.body) == sha256)
                        .then_some(generation),
                )
            }
            Ok(reply) if reply.kind() == Kind::Missing => Ok(None),
            Err(ExecutionError::HttpResponseBudget { .. }) => Ok(None),
            _ => Err(CommitError::StoreFailure),
        }
    }

    /// The bytes of exactly `generation`, or `None` when that ETag is no longer the blob's.
    fn read_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        if generation == 0 || timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let condition = Condition::Match(etag_of_generation(generation));
        match self.get_blob(bucket, object, condition, max_bytes, timeout) {
            Ok(reply) if reply.status == 200 => Ok(Some(reply.body)),
            Ok(reply) if matches!(reply.kind(), Kind::Missing | Kind::Condition) => Ok(None),
            Err(ExecutionError::HttpResponseBudget { .. }) => {
                Err(CommitError::ViewMaterializationLimitExceeded)
            }
            _ => Err(CommitError::StoreFailure),
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/client.rs"]
mod tests;
