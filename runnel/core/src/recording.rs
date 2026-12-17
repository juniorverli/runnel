//! Record and replay of a source's HTTP exchanges, so that a source manifest can be tested
//! offline.
//!
//! A recording is a set of named files, which the caller reads and writes (the core performs no
//! I/O): `index.json`, and for each exchange a `NNNN.request.json` and a `NNNN.response.json`.
//! The format is [`FORMAT`]. A recording never holds a credential, by construction:
//!
//! * a request keeps only the headers of [`REQUEST_HEADERS`]; every other header, the
//!   `authorization` header among them, is dropped, not scrubbed;
//! * a response drops the headers of [`DROPPED_RESPONSE_HEADERS`];
//! * every secret value the run read, in its plain, percent-encoded, JSON-escaped and Base64
//!   spellings, is replaced by [`REDACTED`] in every URL, body and header value, and a replay
//!   serves that same word for every secret reference, so the requests still match;
//! * a header value that is dropped and that also appears in an answer or in a URL (a token the
//!   source handed out) refuses the recording;
//! * a secret shorter than [`MIN_SECRET_BYTES`], or one that is still found in the finished
//!   files, refuses the recording. Refusing is the rule: nothing is written.
//!
//! A recording is bounded: at most [`MAX_EXCHANGES`] exchanges, [`MAX_BODY_BYTES`] for a body and
//! [`MAX_TOTAL_BYTES`] for all of them. A bound is a refusal too: a cut body would not be the
//! answer the source gave.
//!
//! A replay matches a request by method, URL and body against the recorded exchanges that were
//! not served yet. The body is compared byte for byte; the URL is compared with its query
//! parameters in sorted order, because the order a requester writes them in decides nothing. A request that matches none fails, and so does a recorded exchange
//! that no request asked for: the manifest then differs from the one that was recorded.
use crate::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, HttpTransportOptions, SecretPort,
    SecretValue, SecretWritePort,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// The format of a recording, written in its index.
pub const FORMAT: &str = "runnel-recording/v1";
/// The most exchanges a recording holds.
pub const MAX_EXCHANGES: usize = 64;
/// The most bytes of one request or response body.
pub const MAX_BODY_BYTES: usize = 256 * 1024;
/// The most bytes of all bodies together.
pub const MAX_TOTAL_BYTES: usize = 2 * 1024 * 1024;
/// A secret shorter than this is refused: replacing it would damage the recording, and keeping it
/// would leak it.
pub const MIN_SECRET_BYTES: usize = 8;
/// What a recording holds in place of a secret value, and what a replay answers for every secret.
pub const REDACTED: &str = "redacted";
/// The only request headers a recording keeps, by lower-case name.
pub const REQUEST_HEADERS: &[&str] = &["accept", "content-type"];
/// The response headers a recording never keeps, by lower-case name.
pub const DROPPED_RESPONSE_HEADERS: &[&str] = &[
    "authorization",
    "cookie",
    "proxy-authenticate",
    "proxy-authorization",
    "set-cookie",
    "set-cookie2",
    "www-authenticate",
    "x-api-key",
];
/// The name of the index file of a recording.
pub const INDEX_FILE: &str = "index.json";

/// Why a recording was not written, or could not be replayed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordingError {
    /// The recording would hold a credential, or exceed a bound, or hold nothing.
    Refused(String),
    /// The files of a recording are not a recording of this format, or were changed.
    Invalid(String),
    /// A request of the replayed run is in no recorded exchange.
    Unmatched(String),
    /// A recorded exchange was not asked for by the replayed run.
    Unused(String),
}

impl RecordingError {
    /// The text that says what happened, without a secret, a URL query value or a body.
    pub fn message(&self) -> &str {
        match self {
            Self::Refused(text)
            | Self::Invalid(text)
            | Self::Unmatched(text)
            | Self::Unused(text) => text,
        }
    }
}

impl std::fmt::Display for RecordingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.message())
    }
}

/// A body as a file holds it: text when it is UTF-8, Base64 otherwise.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Body {
    /// `utf8` or `base64`.
    pub encoding: String,
    pub data: String,
}

impl Body {
    fn of(bytes: &[u8]) -> Self {
        match std::str::from_utf8(bytes) {
            Ok(text) => Self {
                encoding: "utf8".to_owned(),
                data: text.to_owned(),
            },
            Err(_) => Self {
                encoding: "base64".to_owned(),
                data: STANDARD.encode(bytes),
            },
        }
    }

    fn bytes(&self) -> Result<Vec<u8>, RecordingError> {
        match self.encoding.as_str() {
            "utf8" => Ok(self.data.as_bytes().to_vec()),
            "base64" => STANDARD
                .decode(&self.data)
                .map_err(|_| RecordingError::Invalid("a body is not valid Base64".to_owned())),
            _ => Err(RecordingError::Invalid(
                "a body has an encoding other than utf8 or base64".to_owned(),
            )),
        }
    }
}

/// The request file of one exchange.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestFile {
    pub method: String,
    pub url: String,
    /// Only the headers of [`REQUEST_HEADERS`], by lower-case name.
    pub headers: BTreeMap<String, String>,
    pub body: Option<Body>,
}

/// The response file of one exchange.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseFile {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Body,
}

/// One request and its answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exchange {
    pub request: RequestFile,
    pub response: ResponseFile,
}

/// What the index says about one exchange: the two files and their digests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexEntry {
    pub request: String,
    pub response: String,
    pub request_sha256: String,
    pub response_sha256: String,
}

/// The index file of a recording.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Index {
    pub format: String,
    /// `dry-run` or `check`: the command that made the recording.
    pub command: String,
    pub sample_pages: usize,
    /// Where the recording came from, when it was not made by `--record` against a live source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub exchanges: Vec<IndexEntry>,
}

/// One exchange as it happened, before anything is removed from it.
struct Captured {
    method: &'static str,
    url: String,
    headers: BTreeMap<String, String>,
    body: Option<Vec<u8>>,
    status: u16,
    response_headers: BTreeMap<String, String>,
    response_body: Vec<u8>,
}

/// A transport that passes every request to `inner` and keeps what was sent and answered, to
/// write a recording afterwards with [`Recorder::finish`]. It streams nothing, forks nothing and
/// opens no socket: a source that needs one cannot be recorded.
pub struct Recorder<H> {
    inner: H,
    captured: Vec<Captured>,
    overflowed: bool,
}

impl<H: HttpPort> Recorder<H> {
    pub fn new(inner: H) -> Self {
        Self {
            inner,
            captured: Vec::new(),
            overflowed: false,
        }
    }

    /// The files of the recording of what this transport carried, or why there is none.
    ///
    /// `secrets` are the values of every secret the run read, `command` and `sample_pages` are
    /// written to the index, and `also_scanned` are other files the caller writes beside the
    /// recording (the pipeline document): they are checked for a secret and not changed.
    pub fn finish(
        self,
        secrets: &[String],
        command: &str,
        sample_pages: usize,
        also_scanned: &[&[u8]],
    ) -> Result<Vec<(String, Vec<u8>)>, RecordingError> {
        let refused = |text: &str| RecordingError::Refused(text.to_owned());
        if self.overflowed || self.captured.len() > MAX_EXCHANGES {
            return Err(RecordingError::Refused(format!(
                "the run sent more than {MAX_EXCHANGES} requests; lower --sample-pages or the page size"
            )));
        }
        if self.captured.is_empty() {
            return Err(refused(
                "the run sent no request, so there is nothing to record",
            ));
        }
        if secrets.iter().any(|secret| secret.len() < MIN_SECRET_BYTES) {
            return Err(RecordingError::Refused(format!(
                "a secret of this run is shorter than {MIN_SECRET_BYTES} bytes and cannot be removed from a recording safely; record with a longer credential"
            )));
        }
        let secrets = SecretForms::new(secrets);
        check_no_echoed_credential(&self.captured, &secrets)?;

        let mut exchanges = Vec::with_capacity(self.captured.len());
        let mut total = 0_usize;
        for captured in &self.captured {
            let request_body = captured
                .body
                .as_deref()
                .map(|bytes| redact_body(bytes, &secrets))
                .transpose()?;
            let response_body = redact_body(&captured.response_body, &secrets)?;
            for body in request_body.iter().chain([&response_body]) {
                let size = body.data.len();
                if size > MAX_BODY_BYTES {
                    return Err(RecordingError::Refused(format!(
                        "a body of {size} bytes is over the limit of {MAX_BODY_BYTES}; lower the page size of the source"
                    )));
                }
                total = total.saturating_add(size);
            }
            exchanges.push(Exchange {
                request: RequestFile {
                    method: captured.method.to_owned(),
                    url: secrets.redact(&captured.url),
                    headers: captured
                        .headers
                        .iter()
                        .filter(|(name, _)| REQUEST_HEADERS.contains(&name.as_str()))
                        .map(|(name, value)| (name.clone(), secrets.redact(value)))
                        .collect(),
                    body: request_body,
                },
                response: ResponseFile {
                    status: captured.status,
                    headers: captured
                        .response_headers
                        .iter()
                        .filter(|(name, _)| !DROPPED_RESPONSE_HEADERS.contains(&name.as_str()))
                        .map(|(name, value)| (name.clone(), secrets.redact(value)))
                        .collect(),
                    body: response_body,
                },
            });
        }
        if total > MAX_TOTAL_BYTES {
            return Err(RecordingError::Refused(format!(
                "the bodies together are {total} bytes, over the limit of {MAX_TOTAL_BYTES}"
            )));
        }
        let files = to_files(&exchanges, command, sample_pages)?;
        // The last line of defence: no spelling of a secret is in any file that will be written.
        for (name, bytes) in &files {
            if secrets.found_in(bytes) {
                return Err(RecordingError::Refused(format!(
                    "a secret value is still in {name} after it was removed"
                )));
            }
        }
        if also_scanned.iter().any(|bytes| secrets.found_in(bytes)) {
            return Err(refused(
                "a secret value is in the pipeline document that would be copied beside the recording",
            ));
        }
        Ok(files)
    }
}

impl<H: HttpPort> HttpPort for Recorder<H> {
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.inner.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let response = self.inner.send(request, max_bytes, timeout)?;
        if self.captured.len() >= MAX_EXCHANGES {
            self.overflowed = true;
        } else {
            self.captured.push(Captured {
                method: request.method.as_str(),
                url: request.url.clone(),
                headers: request
                    .headers
                    .iter()
                    .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()))
                    .collect(),
                body: request.body.clone(),
                status: response.status,
                response_headers: response
                    .headers
                    .iter()
                    .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()))
                    .collect(),
                response_body: response.body.clone(),
            });
        }
        Ok(response)
    }
}

/// The spellings of the secrets of a run, longest first.
struct SecretForms {
    forms: Vec<String>,
}

impl SecretForms {
    fn new(secrets: &[String]) -> Self {
        let mut forms = Vec::new();
        for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
            let escaped = serde_json::to_string(secret).unwrap_or_default();
            forms.push(secret.clone());
            forms.push(percent_encode(secret));
            forms.push(escaped.trim_matches('"').to_owned());
            forms.push(STANDARD.encode(secret));
        }
        forms.sort();
        forms.dedup();
        forms.retain(|form| !form.is_empty());
        forms.sort_by_key(|form| std::cmp::Reverse(form.len()));
        Self { forms }
    }

    fn redact(&self, text: &str) -> String {
        let mut text = text.to_owned();
        for form in &self.forms {
            text = text.replace(form.as_str(), REDACTED);
        }
        text
    }

    fn found_in(&self, bytes: &[u8]) -> bool {
        let text = String::from_utf8_lossy(bytes);
        self.forms.iter().any(|form| text.contains(form.as_str()))
    }
}

fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// A body with the secrets taken out: text is replaced, and bytes that are not text are refused
/// when a secret is among them.
fn redact_body(bytes: &[u8], secrets: &SecretForms) -> Result<Body, RecordingError> {
    match std::str::from_utf8(bytes) {
        Ok(text) => Ok(Body {
            encoding: "utf8".to_owned(),
            data: secrets.redact(text),
        }),
        Err(_) if secrets.found_in(bytes) => Err(RecordingError::Refused(
            "a body that is not text holds a secret value".to_owned(),
        )),
        Err(_) => Ok(Body::of(bytes)),
    }
}

/// Refuse a recording in which a header that is dropped carries a credential that the source
/// itself handed out (an access token from a token endpoint): the answer that holds the token
/// would be recorded, and a secret value cannot be known to remove it.
fn check_no_echoed_credential(
    captured: &[Captured],
    secrets: &SecretForms,
) -> Result<(), RecordingError> {
    let mut places: Vec<String> = Vec::new();
    for exchange in captured {
        places.push(exchange.url.clone());
        if let Some(body) = &exchange.body {
            places.push(String::from_utf8_lossy(body).into_owned());
        }
        places.push(String::from_utf8_lossy(&exchange.response_body).into_owned());
        places.extend(exchange.response_headers.values().cloned());
    }
    for exchange in captured {
        for (name, value) in &exchange.headers {
            if REQUEST_HEADERS.contains(&name.as_str()) {
                continue;
            }
            let leftover = secrets.redact(value).replace(REDACTED, " ");
            for part in leftover.split_whitespace() {
                if part.len() >= MIN_SECRET_BYTES && places.iter().any(|place| place.contains(part))
                {
                    return Err(RecordingError::Refused(format!(
                        "the value of the {name} header also appears in an answer or a URL of this run, so the source handed out a credential that cannot be removed; record a source that takes its credential from a secret"
                    )));
                }
            }
        }
    }
    Ok(())
}

fn file_name(index: usize, side: &str) -> String {
    format!("{:04}.{side}.json", index + 1)
}

fn serialize<T: Serialize>(value: &T) -> Result<Vec<u8>, RecordingError> {
    let mut bytes = serde_json::to_vec_pretty(value)
        .map_err(|_| RecordingError::Refused("a file could not be serialized".to_owned()))?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// The files of a recording of `exchanges`, index first.
pub fn to_files(
    exchanges: &[Exchange],
    command: &str,
    sample_pages: usize,
) -> Result<Vec<(String, Vec<u8>)>, RecordingError> {
    let mut entries = Vec::with_capacity(exchanges.len());
    let mut files = Vec::with_capacity(exchanges.len() * 2 + 1);
    for (position, exchange) in exchanges.iter().enumerate() {
        let request = serialize(&exchange.request)?;
        let response = serialize(&exchange.response)?;
        entries.push(IndexEntry {
            request: file_name(position, "request"),
            response: file_name(position, "response"),
            request_sha256: crate::digest::sha256_hex(&request),
            response_sha256: crate::digest::sha256_hex(&response),
        });
        files.push((file_name(position, "request"), request));
        files.push((file_name(position, "response"), response));
    }
    let index = Index {
        format: FORMAT.to_owned(),
        command: command.to_owned(),
        sample_pages,
        note: None,
        exchanges: entries,
    };
    files.insert(0, (INDEX_FILE.to_owned(), serialize(&index)?));
    Ok(files)
}

/// Whether `name` is a file name a recording uses: a file of its own folder, never a path.
fn valid_file_name(name: &str) -> bool {
    let Some((number, rest)) = name.split_once('.') else {
        return false;
    };
    number.len() == 4
        && number.bytes().all(|byte| byte.is_ascii_digit())
        && (rest == "request.json" || rest == "response.json")
}

/// The exchanges of a recording, and the index that named them. `read` returns the bytes of a
/// file of the recording by name; each file must match the digest the index holds.
pub fn from_files(
    mut read: impl FnMut(&str) -> Result<Vec<u8>, String>,
) -> Result<(Index, Vec<Exchange>), RecordingError> {
    let invalid = |text: String| RecordingError::Invalid(text);
    let index_bytes = read(INDEX_FILE).map_err(invalid)?;
    let index: Index = serde_json::from_slice(&index_bytes)
        .map_err(|_| invalid("index.json is not a recording index".to_owned()))?;
    if index.format != FORMAT {
        return Err(invalid(format!(
            "the recording has format {:?}, and this build reads {FORMAT:?}",
            index.format
        )));
    }
    if index.exchanges.is_empty() || index.exchanges.len() > MAX_EXCHANGES {
        return Err(invalid(format!(
            "the recording holds {} exchanges, and a recording holds 1 to {MAX_EXCHANGES}",
            index.exchanges.len()
        )));
    }
    let mut exchanges = Vec::with_capacity(index.exchanges.len());
    for entry in &index.exchanges {
        if !valid_file_name(&entry.request) || !valid_file_name(&entry.response) {
            return Err(invalid(
                "the index names a file that is not a recording file".to_owned(),
            ));
        }
        let request_bytes = read(&entry.request).map_err(invalid)?;
        let response_bytes = read(&entry.response).map_err(invalid)?;
        if crate::digest::sha256_hex(&request_bytes) != entry.request_sha256
            || crate::digest::sha256_hex(&response_bytes) != entry.response_sha256
        {
            return Err(invalid(format!(
                "{} or {} was changed after the recording was made",
                entry.request, entry.response
            )));
        }
        let request: RequestFile = serde_json::from_slice(&request_bytes)
            .map_err(|_| invalid(format!("{} is not a request file", entry.request)))?;
        let response: ResponseFile = serde_json::from_slice(&response_bytes)
            .map_err(|_| invalid(format!("{} is not a response file", entry.response)))?;
        exchanges.push(Exchange { request, response });
    }
    Ok((index, exchanges))
}

/// A recorded exchange with what a request is matched on.
struct Recorded {
    exchange: Exchange,
    body: Vec<u8>,
    url: String,
}

/// A URL with its query parameters in sorted order and its fragment dropped.
fn match_url(url: &str) -> String {
    let url = url.split('#').next().unwrap_or(url);
    match url.split_once('?') {
        None => url.to_owned(),
        Some((path, query)) => {
            let mut pairs: Vec<&str> = query.split('&').collect();
            pairs.sort_unstable();
            format!("{path}?{}", pairs.join("&"))
        }
    }
}

/// A transport that answers from a recording and sends nothing. A request that matches no
/// unserved recorded exchange fails with [`ExecutionError::Http`] and is remembered for
/// [`Replayer::finish`].
pub struct Replayer {
    exchanges: Vec<Recorded>,
    served: Vec<bool>,
    unmatched: Vec<String>,
}

impl Replayer {
    pub fn new(exchanges: Vec<Exchange>) -> Result<Self, RecordingError> {
        let mut keyed = Vec::with_capacity(exchanges.len());
        for exchange in exchanges {
            let body = match &exchange.request.body {
                Some(body) => body.bytes()?,
                None => Vec::new(),
            };
            let url = match_url(&exchange.request.url);
            keyed.push(Recorded {
                exchange,
                body,
                url,
            });
        }
        let served = vec![false; keyed.len()];
        Ok(Self {
            exchanges: keyed,
            served,
            unmatched: Vec::new(),
        })
    }

    /// Whether the replay was exact: every request had a recorded exchange, and every recorded
    /// exchange was asked for. The error names the first request without one, or the number of
    /// exchanges nobody asked for.
    pub fn finish(&self) -> Result<(), RecordingError> {
        if let Some(first) = self.unmatched.first() {
            return Err(RecordingError::Unmatched(format!(
                "{} request(s) are in no recorded exchange; the first is {first}",
                self.unmatched.len()
            )));
        }
        let unused = self.served.iter().filter(|served| !**served).count();
        if unused > 0 {
            return Err(RecordingError::Unused(format!(
                "{unused} recorded exchange(s) were not asked for by this run, so the manifest or the pipeline differs from the recording"
            )));
        }
        Ok(())
    }
}

/// A request as the failure names it: method, URL up to the query and the names of the query
/// parameters. No value of a query is printed.
fn describe(method: &str, url: &str) -> String {
    match url.split_once('?') {
        None => format!("{method} {url}"),
        Some((path, query)) => {
            let names: Vec<&str> = query
                .split('&')
                .map(|pair| pair.split_once('=').map_or(pair, |(name, _)| name))
                .collect();
            format!(
                "{method} {path} with the query parameters {}",
                names.join(", ")
            )
        }
    }
}

impl HttpPort for Replayer {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let method = request.method.as_str();
        let body = request.body.as_deref().unwrap_or_default();
        let url = match_url(&request.url);
        let found = self
            .exchanges
            .iter()
            .enumerate()
            .position(|(position, recorded)| {
                !self.served[position]
                    && recorded.exchange.request.method == method
                    && recorded.url == url
                    && recorded.body.as_slice() == body
            });
        let Some(position) = found else {
            self.unmatched.push(describe(method, &request.url));
            return Err(ExecutionError::Http);
        };
        self.served[position] = true;
        let response = &self.exchanges[position].exchange.response;
        Ok(HttpResponse {
            status: response.status,
            headers: response.headers.clone(),
            body: response.body.bytes().map_err(|_| ExecutionError::Http)?,
        })
    }
}

/// Reads secrets through `inner` and remembers each value, so a recording can remove it. It
/// offers no writer: a run that records never rotates a credential.
pub struct RecordingSecrets<S> {
    inner: S,
    seen: Vec<String>,
}

impl<S: SecretPort> RecordingSecrets<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            seen: Vec::new(),
        }
    }

    /// The values of the secrets this run read.
    pub fn seen(&self) -> &[String] {
        &self.seen
    }
}

impl<S: SecretPort> SecretPort for RecordingSecrets<S> {
    fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue, ExecutionError> {
        let secret = self.inner.access(resource, timeout)?;
        if !self.seen.contains(&secret.value) {
            self.seen.push(secret.value.clone());
        }
        Ok(secret)
    }

    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        None
    }

    fn failure_class(&self, error: &ExecutionError) -> crate::execution::SecretClass {
        self.inner.failure_class(error)
    }
}

/// The secrets of a replay: every reference answers [`REDACTED`], which is what a recording
/// holds in place of every secret value.
pub struct ReplaySecrets;

impl SecretPort for ReplaySecrets {
    fn access(
        &mut self,
        _resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: "replay".to_owned(),
            value: REDACTED.to_owned(),
        })
    }
}

#[cfg(test)]
#[path = "../tests/unit/recording/tests.rs"]
mod tests;
