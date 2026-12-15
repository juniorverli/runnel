//! Conditional requests for a stream that pulls a snapshot the publisher replaces.
//!
//! A stream that declares `conditional_get` sends the validators of the response its last commit
//! stored (`If-None-Match` from the `ETag`, `If-Modified-Since` from the `Last-Modified`) with its
//! first request. A `304 Not Modified` ends the read with no record; a `200` brings the validators
//! of its own response, which the commit stores beside the stream's cursor, so they never run
//! ahead of the data they describe. The persisted form is
//! [`HttpValidators`](crate::commit::HttpValidators).
use super::auth::Authenticator;
use super::cursor::CursorKind;
use super::request::{QueryParameter, header_value_ok};
use super::{ExecutionError, HttpMethod, HttpRequest, Result, Stream};
use crate::commit::HttpValidators;
use serde_json::Value;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// The request headers the validators travel in, as `HttpRequest.headers` spells them.
const IF_NONE_MATCH: &str = "if-none-match";
const IF_MODIFIED_SINCE: &str = "if-modified-since";

/// Whether the retriever asks for conditional requests (`conditional_get: true`).
pub(super) fn declared(retriever: &Value) -> Result<bool> {
    match retriever.get("conditional_get") {
        None => Ok(false),
        Some(Value::Bool(flag)) => Ok(*flag),
        Some(_) => Err(ExecutionError::Configuration),
    }
}

/// A conditional stream is one request whose answer stands for the whole stream: the validators
/// of one response say nothing about the page after it, the partition beside it or the chunk of
/// properties it was asked for. Its cursor is the incrementing one, whose value the commit stores
/// in the same checkpoint as the validators, and the validators are bound to a URL that holds no
/// secret (a key goes in a header, never in the path or the query), because the checkpoint keeps
/// a digest of that URL.
pub(super) fn validate_stream(stream: &Stream) -> Result<()> {
    if !stream.conditional_get {
        return Ok(());
    }
    if stream.method != HttpMethod::Get
        || stream.body.is_some()
        || !stream.url_secrets.is_empty()
        || stream.pagination.is_some()
        || stream.partition.is_some()
        || stream.async_retriever.is_some()
        || stream.streaming.is_some()
        || stream.pagination_reset.is_some()
        || stream.request_window_splitting.is_some()
        || stream.legacy_partition_state_migration
        || matches!(stream.auth, Some(Authenticator::TokenPool(_)))
        // A credential in the URL's query would go into the digest of the URL.
        || stream
            .auth
            .as_ref()
            .and_then(Authenticator::option)
            .is_some_and(|option| !option.header)
        || stream.query.iter().any(|(_, parameter)| {
            matches!(
                parameter,
                QueryParameter::PropertyChunks { .. } | QueryParameter::DynamicProperties { .. }
            )
        })
        || !stream
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.kind == CursorKind::Incrementing)
    {
        return Err(ExecutionError::Unsupported);
    }
    Ok(())
}

/// The URL digest the validators are bound to.
fn url_digest(url: &str) -> String {
    crate::digest::sha256_hex(url)
}

/// The headers that send `validators` to `url`: none when they came from another URL (a config
/// value changed since) or when a value is not a header value.
pub(super) fn request_headers(
    validators: &HttpValidators,
    url: &str,
) -> Vec<(&'static str, String)> {
    if validators.url_sha256 != url_digest(url) {
        return Vec::new();
    }
    [
        (IF_NONE_MATCH, validators.etag.as_deref()),
        (IF_MODIFIED_SINCE, validators.last_modified.as_deref()),
    ]
    .into_iter()
    .filter_map(|(name, value)| {
        value
            .filter(|value| header_value_ok(value))
            .map(|value| (name, value.to_owned()))
    })
    .collect()
}

/// Whether the request carried a validator: only then is a `304` an answer to it.
pub(super) fn carries_validators(request: &HttpRequest) -> bool {
    request.headers.contains_key(IF_NONE_MATCH) || request.headers.contains_key(IF_MODIFIED_SINCE)
}

/// The digest a conditional request's response is stored under, from the URL it was sent to.
pub(super) fn digest_of_request(request: &HttpRequest) -> String {
    url_digest(&request.url)
}

/// The validators of a `200` response, bound to the digest of the URL it answered. `None` when
/// the response carries no validator or one the checkpoint would refuse (too long, not
/// printable): the stream then reads without conditional requests until a response brings some.
pub(super) fn from_response(
    headers: &BTreeMap<String, String>,
    url_sha256: &str,
) -> Option<HttpValidators> {
    let header = |name: &str| {
        headers
            .get(name)
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    };
    let validators = HttpValidators {
        etag: header("etag"),
        last_modified: header("last-modified"),
        url_sha256: url_sha256.to_owned(),
    };
    crate::commit::http_validators_are_valid(&validators).then_some(validators)
}

thread_local! {
    static NOT_MODIFIED: RefCell<BTreeSet<String>> = const { RefCell::new(BTreeSet::new()) };
}

/// Note the streams a run read that answered `304`, for [`take_not_modified`].
pub(super) fn note_not_modified(streams: &BTreeSet<String>) {
    if !streams.is_empty() {
        NOT_MODIFIED.with(|noted| noted.borrow_mut().extend(streams.iter().cloned()));
    }
}

/// The streams the runs of this thread read that answered `304 Not Modified` since the last
/// take, by name and in order, taken. `runnel run` reports them as `not_modified`.
pub fn take_not_modified() -> Vec<String> {
    NOT_MODIFIED.with(|noted| {
        std::mem::take(&mut *noted.borrow_mut())
            .into_iter()
            .collect()
    })
}

#[cfg(test)]
#[path = "../../tests/unit/execution/conditional_get/tests.rs"]
mod tests;
