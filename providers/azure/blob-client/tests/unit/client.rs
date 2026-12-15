use super::*;
use runnel_core::execution::HttpResponse;
use std::collections::VecDeque;

const ACCOUNT: &str = "exampleacct";
const CONTAINER: &str = "cont";
/// The account key of these tests: the base64 of `test`.
const KEY: &str = "dGVzdA==";
const LONG: Duration = Duration::from_secs(30);
/// The ETag of generation 31, and of generation 42.
const ETAG_31: &str = "\"0x1F\"";
const ETAG_42: &str = "\"0x2A\"";
const CONDITION_NOT_MET: &str = "<Error><Code>ConditionNotMet</Code></Error>";
const BLOB_NOT_FOUND: &str = "<Error><Code>BlobNotFound</Code></Error>";
const PAGE_ONE: &str = "<EnumerationResults><Blobs><Blob><Name>a/one</Name><Properties>\
<Last-Modified>Sun, 01 Feb 2026 03:04:05 GMT</Last-Modified><Etag>0x1F</Etag>\
<Content-Length>3</Content-Length></Properties></Blob></Blobs>\
<NextMarker>page-2</NextMarker></EnumerationResults>";
const PAGE_TWO: &str = "<EnumerationResults><Blobs><Blob><Name>a/two</Name><Properties>\
<Last-Modified>Sun, 01 Feb 2026 03:04:06 GMT</Last-Modified><Etag>0x2A</Etag>\
<Content-Length>5</Content-Length></Properties></Blob></Blobs><NextMarker /></EnumerationResults>";

/// A request the scripted port received.
struct Sent {
    method: String,
    url: String,
    headers: BTreeMap<String, String>,
    body: Option<Vec<u8>>,
}

/// An HTTP port that answers its scripted replies in order, and records every request.
struct Scripted {
    replies: VecDeque<Result<HttpResponse, ExecutionError>>,
    sent: Vec<Sent>,
}

impl Scripted {
    fn new(replies: Vec<Result<HttpResponse, ExecutionError>>) -> Self {
        Self {
            replies: replies.into(),
            sent: Vec::new(),
        }
    }
}

impl HttpPort for Scripted {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.sent.push(Sent {
            method: request.method.as_str().to_owned(),
            url: request.url.clone(),
            headers: request.headers.clone(),
            body: request.body.clone(),
        });
        self.replies
            .pop_front()
            .unwrap_or(Err(ExecutionError::Http))
    }
}

/// A scripted answer with the given status, headers (lower-case names) and body.
fn answer(
    status: u16,
    headers: &[(&str, &str)],
    body: &str,
) -> Result<HttpResponse, ExecutionError> {
    Ok(HttpResponse {
        status,
        headers: headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        body: body.as_bytes().to_vec(),
    })
}

/// A client over the scripted port, for the public endpoint of the test account.
fn fake_client(replies: Vec<Result<HttpResponse, ExecutionError>>) -> AzureBlobClient<Scripted> {
    AzureBlobClient::with_http(
        Scripted::new(replies),
        BlobEndpoint::public(ACCOUNT).unwrap(),
        BlobCredential::shared_key(ACCOUNT, KEY).unwrap(),
    )
}

fn header<'a>(sent: &'a Sent, name: &str) -> Option<&'a str> {
    sent.headers.get(name).map(String::as_str)
}

#[test]
fn every_request_is_versioned_dated_and_shared_key_signed() {
    let mut client = fake_client(vec![answer(200, &[("etag", ETAG_31)], "new")]);
    let read = client.read_control(CONTAINER, "pointer", LONG);
    assert!(matches!(
        read,
        Ok(Some(VersionedObject { generation: 31, .. }))
    ));
    let sent = &client.http.sent[0];
    assert_eq!(sent.method, "GET");
    assert_eq!(
        sent.url,
        "https://exampleacct.blob.core.windows.net/cont/pointer"
    );
    assert_eq!(header(sent, "x-ms-version"), Some("2023-11-03"));
    assert!(header(sent, "x-ms-date").is_some_and(|date| date.ends_with(" GMT")));
    assert!(
        header(sent, "authorization")
            .is_some_and(|value| value.starts_with("SharedKey exampleacct:"))
    );
}

#[test]
fn a_shared_access_signature_is_appended_and_no_key_is_sent() {
    let credential = BlobCredential::shared_access_signature("?sv=2023-11-03&sig=abc%3D").unwrap();
    let mut client = AzureBlobClient::with_http(
        Scripted::new(vec![answer(200, &[("etag", ETAG_31)], "new")]),
        BlobEndpoint::public(ACCOUNT).unwrap(),
        credential,
    );
    assert!(client.read_control(CONTAINER, "pointer", LONG).is_ok());
    let sent = &client.http.sent[0];
    assert_eq!(
        sent.url,
        "https://exampleacct.blob.core.windows.net/cont/pointer?sv=2023-11-03&sig=abc%3D"
    );
    assert_eq!(header(sent, "authorization"), None);
}

#[test]
fn a_create_whose_answer_was_lost_is_written_and_not_reported_as_a_race() {
    // The first write applied and its 201 was lost. The retry meets 412 over the same bytes.
    let mut client = fake_client(vec![
        answer(412, &[], CONDITION_NOT_MET),
        answer(200, &[("etag", ETAG_31)], "new"),
    ]);
    let result = client.compare_exchange_control(CONTAINER, "pointer", None, b"new".to_vec(), LONG);
    assert!(matches!(result, Ok(CasResult::Written { generation: 31 })));
    assert_eq!(client.http.sent[0].method, "PUT");
    assert_eq!(header(&client.http.sent[0], "if-none-match"), Some("*"));
    assert_eq!(client.http.sent[1].method, "GET");
}

#[test]
fn a_create_refused_by_different_bytes_is_a_conflict() {
    let mut client = fake_client(vec![
        answer(412, &[], CONDITION_NOT_MET),
        answer(200, &[("etag", ETAG_42)], "other"),
    ]);
    let result = client.compare_exchange_control(CONTAINER, "pointer", None, b"new".to_vec(), LONG);
    assert!(matches!(result, Ok(CasResult::Conflict)));
}

#[test]
fn a_compare_and_set_sends_if_match_and_returns_the_new_generation() {
    let mut client = fake_client(vec![answer(201, &[("etag", ETAG_42)], "")]);
    let result =
        client.compare_exchange_control(CONTAINER, "pointer", Some(31), b"new".to_vec(), LONG);
    assert!(matches!(result, Ok(CasResult::Written { generation: 42 })));
    assert_eq!(header(&client.http.sent[0], "if-match"), Some(ETAG_31));
}

#[test]
fn a_compare_and_set_on_a_missing_blob_is_a_conflict() {
    let mut client = fake_client(vec![answer(404, &[], BLOB_NOT_FOUND)]);
    let result =
        client.compare_exchange_control(CONTAINER, "pointer", Some(31), b"new".to_vec(), LONG);
    assert!(matches!(result, Ok(CasResult::Conflict)));
}

#[test]
fn a_compare_and_set_refused_by_a_server_error_is_a_store_failure() {
    let mut client = fake_client(vec![answer(
        500,
        &[],
        "<Error><Code>InternalError</Code></Error>",
    )]);
    let result =
        client.compare_exchange_control(CONTAINER, "pointer", Some(31), b"new".to_vec(), LONG);
    assert!(matches!(result, Err(CommitError::StoreFailure)));
}

#[test]
fn a_create_only_put_returns_the_generation_of_its_etag() {
    let mut client = fake_client(vec![answer(201, &[("etag", ETAG_42)], "")]);
    assert_eq!(client.put(CONTAINER, "object", b"x".to_vec(), LONG), Ok(42));
    let sent = &client.http.sent[0];
    assert_eq!(header(sent, "if-none-match"), Some("*"));
    assert_eq!(header(sent, "x-ms-blob-type"), Some("BlockBlob"));
}

#[test]
fn a_create_only_put_of_an_existing_blob_is_a_sink_failure() {
    let mut client = fake_client(vec![answer(
        409,
        &[],
        "<Error><Code>BlobAlreadyExists</Code></Error>",
    )]);
    assert_eq!(
        client.put(CONTAINER, "object", b"x".to_vec(), LONG),
        Err(ExecutionError::Sink)
    );
}

#[test]
fn a_delete_at_a_generation_reports_whether_it_removed_the_blob() {
    let mut client = fake_client(vec![
        answer(202, &[], ""),
        answer(412, &[], CONDITION_NOT_MET),
        answer(404, &[], BLOB_NOT_FOUND),
        answer(500, &[], "<Error><Code>InternalError</Code></Error>"),
    ]);
    assert_eq!(
        client.delete_generation(CONTAINER, "object", 31, LONG),
        Ok(true)
    );
    assert_eq!(
        client.delete_generation(CONTAINER, "object", 31, LONG),
        Ok(false)
    );
    assert_eq!(
        client.delete_generation(CONTAINER, "object", 31, LONG),
        Ok(false)
    );
    assert_eq!(
        client.delete_generation(CONTAINER, "object", 31, LONG),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(client.http.sent[0].method, "DELETE");
    assert_eq!(header(&client.http.sent[0], "if-match"), Some(ETAG_31));
}

#[test]
fn a_synchronous_copy_returns_the_destination_generation() {
    let mut client = fake_client(vec![answer(
        202,
        &[("x-ms-copy-status", "success"), ("etag", ETAG_42)],
        "",
    )]);
    assert_eq!(
        client.copy_object_create_only(CONTAINER, "source", 31, "destination", LONG),
        Ok(Some(42))
    );
    let sent = &client.http.sent[0];
    assert_eq!(
        header(sent, "x-ms-copy-source"),
        Some("https://exampleacct.blob.core.windows.net/cont/source")
    );
    assert_eq!(header(sent, "x-ms-source-if-match"), Some(ETAG_31));
    assert_eq!(header(sent, "if-none-match"), Some("*"));
}

#[test]
fn a_copy_refused_by_an_existing_destination_is_none_while_the_source_matches() {
    let mut client = fake_client(vec![
        answer(412, &[], CONDITION_NOT_MET),
        answer(200, &[("etag", ETAG_31)], ""),
    ]);
    assert_eq!(
        client.copy_object_create_only(CONTAINER, "source", 31, "destination", LONG),
        Ok(None)
    );
    assert_eq!(client.http.sent[1].method, "HEAD");
    assert_eq!(header(&client.http.sent[1], "if-match"), Some(ETAG_31));
}

#[test]
fn a_copy_refused_because_the_source_changed_is_an_invalid_prepared_output() {
    let mut client = fake_client(vec![
        answer(412, &[], CONDITION_NOT_MET),
        answer(412, &[], CONDITION_NOT_MET),
    ]);
    assert_eq!(
        client.copy_object_create_only(CONTAINER, "source", 31, "destination", LONG),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn a_pending_copy_is_polled_until_it_succeeds() {
    let mut client = fake_client(vec![
        answer(
            202,
            &[("x-ms-copy-status", "pending"), ("x-ms-copy-id", "copy-1")],
            "",
        ),
        answer(
            200,
            &[("x-ms-copy-status", "success"), ("etag", ETAG_42)],
            "",
        ),
    ]);
    assert_eq!(
        client.copy_object_create_only(CONTAINER, "source", 31, "destination", LONG),
        Ok(Some(42))
    );
    assert_eq!(client.http.sent[1].method, "HEAD");
}

#[test]
fn a_copy_still_pending_at_the_deadline_is_aborted_and_fails() {
    let mut client = fake_client(vec![
        answer(
            202,
            &[("x-ms-copy-status", "pending"), ("x-ms-copy-id", "copy-1")],
            "",
        ),
        answer(202, &[], ""),
    ]);
    let result = client.copy_object_create_only(
        CONTAINER,
        "source",
        31,
        "destination",
        Duration::from_millis(50),
    );
    assert_eq!(result, Err(CommitError::StoreFailure));
    let abort = &client.http.sent[1];
    assert_eq!(abort.method, "PUT");
    assert!(abort.url.ends_with("?comp=copy&copyid=copy-1"));
    assert_eq!(header(abort, "x-ms-copy-action"), Some("abort"));
}

#[test]
fn an_abort_of_a_pending_copy_that_fails_is_said_with_its_step_and_class_and_no_text() {
    let mut client = fake_client(vec![
        answer(
            202,
            &[
                ("x-ms-copy-status", "pending"),
                ("x-ms-copy-id", "secret-copy-id"),
            ],
            "",
        ),
        answer(
            403,
            &[],
            "<Error><Code>AuthorizationFailure</Code><Message>secret-store-text</Message></Error>",
        ),
    ]);
    let (result, events) = runnel_core::object_failure::capture(|| {
        client.copy_object_create_only(
            CONTAINER,
            "secret-source-name",
            31,
            "secret-destination-name",
            Duration::from_millis(50),
        )
    });
    assert_eq!(result, Err(CommitError::StoreFailure));
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_destination_cleanup_failed");
    assert_eq!(event["component"], "azure_blob");
    assert_eq!(event["step"], "copy_abort");
    assert_eq!(event["reason"], "forbidden");
    let line = event.to_string();
    for text in [
        "secret-copy-id",
        "secret-source-name",
        "secret-destination-name",
        "secret-store-text",
        "AuthorizationFailure",
    ] {
        assert!(!line.contains(text), "{line}");
    }
}

#[test]
fn a_listing_follows_the_markers_across_pages() {
    let mut client = fake_client(vec![answer(200, &[], PAGE_ONE), answer(200, &[], PAGE_TWO)]);
    let listed = client
        .list_objects(CONTAINER, "a/", LONG)
        .unwrap_or_else(|_| panic!("listing"));
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].path, "a/one");
    assert_eq!(listed[0].generation, 31);
    assert_eq!(listed[0].bytes, 3);
    assert_eq!(listed[1].path, "a/two");
    assert_eq!(listed[1].generation, 42);
    assert!(client.http.sent[1].url.contains("marker=page-2"));
}

#[test]
fn a_listing_over_the_object_limit_fails_with_staging_limit_exceeded() {
    let mut client = fake_client(vec![answer(200, &[], PAGE_ONE)]);
    let result = client.list_objects_limited(CONTAINER, "", 0, LONG);
    assert!(matches!(result, Err(CommitError::StagingLimitExceeded)));
}

#[test]
fn a_pointer_over_its_size_bound_is_pointer_too_large() {
    let mut client = fake_client(vec![Err(ExecutionError::HttpResponseBudget {
        status: 200,
    })]);
    assert!(matches!(
        client.read_control(CONTAINER, "pointer", LONG),
        Err(CommitError::PointerTooLarge)
    ));
}

#[test]
fn an_object_over_the_view_read_bound_is_a_materialization_limit() {
    let mut client = fake_client(vec![Err(ExecutionError::HttpResponseBudget {
        status: 200,
    })]);
    assert!(matches!(
        client.read_latest_bounded(CONTAINER, "view", 1024, LONG),
        Err(CommitError::ViewMaterializationLimitExceeded)
    ));
}

#[test]
fn a_missing_pointer_reads_as_none() {
    let mut client = fake_client(vec![answer(404, &[], BLOB_NOT_FOUND)]);
    assert_eq!(client.read_control(CONTAINER, "pointer", LONG), Ok(None));
}

#[test]
fn a_pointer_without_an_etag_is_a_store_failure() {
    let mut client = fake_client(vec![answer(200, &[], "new")]);
    assert_eq!(
        client.read_control(CONTAINER, "pointer", LONG),
        Err(CommitError::StoreFailure)
    );
}

#[test]
fn a_write_access_check_puts_one_uncommitted_block_to_the_probe_name() {
    let mut client = fake_client(vec![answer(201, &[], "")]);
    assert_eq!(client.check_write_access(CONTAINER, LONG), Ok(()));
    let sent = &client.http.sent[0];
    assert_eq!(sent.method, "PUT");
    assert!(
        sent.url
            .contains("/cont/runnel-write-probe?comp=block&blockid=")
    );
    assert_eq!(sent.body.as_deref(), Some(&[0u8][..]));
}

#[test]
fn a_denied_write_access_check_is_a_sink_failure() {
    let mut client = fake_client(vec![answer(
        403,
        &[],
        "<Error><Code>AuthorizationFailure</Code></Error>",
    )]);
    assert_eq!(
        client.check_write_access(CONTAINER, LONG),
        Err(ExecutionError::Sink)
    );
}

#[test]
fn a_block_upload_puts_each_block_then_commits_the_list_under_the_condition() {
    let mut client = fake_client(vec![
        answer(201, &[], ""),
        answer(201, &[("etag", ETAG_42)], ""),
    ]);
    let deadline = Instant::now() + LONG;
    let reply = client
        .put_blocks(CONTAINER, "big", b"0123", Condition::Absent, deadline)
        .unwrap_or_else(|_| panic!("block upload"));
    assert_eq!(reply.status, 201);
    assert_eq!(block_id(0), "MDAwMDAwMDA=");
    let block = &client.http.sent[0];
    assert!(block.url.contains("?comp=block&blockid="));
    assert_eq!(block.body.as_deref(), Some(&b"0123"[..]));
    let list = &client.http.sent[1];
    assert!(list.url.ends_with("?comp=blocklist"));
    assert_eq!(header(list, "if-none-match"), Some("*"));
    let body = String::from_utf8(list.body.clone().unwrap_or_default()).unwrap();
    assert!(body.ends_with(&format!(
        "<BlockList><Latest>{}</Latest></BlockList>",
        block_id(0)
    )));
}

#[test]
fn an_existing_object_is_found_by_its_size_and_digest() {
    let mut client = fake_client(vec![
        answer(200, &[("etag", ETAG_42)], "abc"),
        answer(200, &[("etag", ETAG_42)], "abc"),
    ]);
    assert_eq!(
        client.existing_object(CONTAINER, "object", 3, &sha256_hex(b"abc"), LONG),
        Ok(Some(42))
    );
    assert_eq!(
        client.existing_object(CONTAINER, "object", 3, &sha256_hex(b"abd"), LONG),
        Ok(None)
    );
}

fn object_ref(generation: u64) -> ObjectRef {
    ObjectRef {
        path: "object".to_owned(),
        generation,
        sha256: sha256_hex(b"abc"),
        bytes: 3,
        records: 1,
    }
}

#[test]
fn a_verified_output_has_the_generation_and_bytes_its_reference_names() {
    let mut client = fake_client(vec![answer(200, &[("etag", ETAG_31)], "abc")]);
    assert_eq!(
        client.verify_output_control(CONTAINER, &object_ref(31), LONG),
        Ok(())
    );
    assert_eq!(header(&client.http.sent[0], "if-match"), Some(ETAG_31));
}

#[test]
fn an_output_that_changed_generation_or_content_is_invalid() {
    let mut client = fake_client(vec![
        answer(200, &[("etag", ETAG_42)], "abc"),
        answer(200, &[("etag", ETAG_31)], "abd"),
    ]);
    assert_eq!(
        client.verify_output_control(CONTAINER, &object_ref(31), LONG),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert_eq!(
        client.verify_output_control(CONTAINER, &object_ref(31), LONG),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn an_output_larger_than_its_read_bound_is_refused_before_any_request() {
    let mut client = fake_client(vec![]);
    assert_eq!(
        client.read_output_control(CONTAINER, &object_ref(31), 2, LONG),
        Err(CommitError::InvalidPreparedOutput)
    );
    assert!(client.http.sent.is_empty());
}

#[test]
fn a_generation_read_returns_the_bytes_of_that_generation_only() {
    let mut client = fake_client(vec![
        answer(200, &[("etag", ETAG_31)], "abc"),
        answer(412, &[], CONDITION_NOT_MET),
    ]);
    assert_eq!(
        client.read_generation(CONTAINER, "object", 31, 16, LONG),
        Ok(Some(b"abc".to_vec()))
    );
    assert_eq!(
        client.read_generation(CONTAINER, "object", 31, 16, LONG),
        Ok(None)
    );
}

#[test]
fn messages_name_the_client_by_its_location_scheme() {
    assert_eq!(fake_client(vec![]).location_scheme(), "azure-blob://");
}
