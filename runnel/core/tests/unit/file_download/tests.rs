use super::*;
use crate::execution::HttpResponse;
use std::collections::VecDeque;
use std::io::Cursor;

const CANARY: &str = "canary-9f3a";

struct Step {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Body,
}

enum Body {
    Bytes(Vec<u8>),
    /// These bytes, then a transport error of this kind.
    Then(Vec<u8>, ErrorKind),
}

struct Failing(Vec<u8>, usize, ErrorKind);

impl Read for Failing {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.1 < self.0.len() {
            let n = buffer.len().min(self.0.len() - self.1);
            buffer[..n].copy_from_slice(&self.0[self.1..self.1 + n]);
            self.1 += n;
            return Ok(n);
        }
        // The transport's own text names the URL, as a real one may.
        Err(std::io::Error::new(
            self.2,
            format!("https://files.example.com/x?sig={CANARY}"),
        ))
    }
}

fn step(status: u16, headers: &[(&'static str, &str)], body: Body) -> Step {
    Step {
        status,
        headers: headers.iter().map(|(k, v)| (*k, (*v).to_owned())).collect(),
        body,
    }
}

fn ok(body: &[u8]) -> Step {
    step(
        200,
        &[
            ("content-type", "Audio/Ogg; codecs=opus"),
            ("content-length", &body.len().to_string()),
        ],
        Body::Bytes(body.to_vec()),
    )
}

fn status(code: u16) -> Step {
    step(code, &[], Body::Bytes(b"provider body".to_vec()))
}

fn redirect(location: &str) -> Step {
    step(302, &[("location", location)], Body::Bytes(Vec::new()))
}

#[derive(Default)]
struct Script {
    steps: VecDeque<Step>,
    /// URL and header names of every request, in order.
    seen: Vec<(String, Vec<String>)>,
}

impl HttpPort for Script {
    fn streams_bodies(&self) -> bool {
        true
    }
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        unreachable!("the engine streams")
    }
    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<crate::execution::HttpStreamResponse, ExecutionError> {
        self.seen.push((
            request.url.clone(),
            request.headers.keys().cloned().collect(),
        ));
        let step = self.steps.pop_front().expect("an unscripted request");
        Ok(crate::execution::HttpStreamResponse {
            status: step.status,
            headers: step
                .headers
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect(),
            body: match step.body {
                Body::Bytes(bytes) => Box::new(Cursor::new(bytes)),
                Body::Then(bytes, kind) => Box::new(Failing(bytes, 0, kind)),
            },
        })
    }
}

fn script(steps: Vec<Step>) -> Script {
    Script {
        steps: steps.into(),
        seen: Vec::new(),
    }
}

/// An in-memory create-only sink. Nothing is visible until a source reads to its end.
#[derive(Default)]
struct MemorySink {
    objects: BTreeMap<String, (Vec<u8>, Option<String>, u64)>,
    touched: Vec<String>,
    adopted: Vec<String>,
    /// A competing writer lands this object during the next create.
    racing: Option<(String, Vec<u8>)>,
    broken: bool,
    /// Refuse every create before it reads the body.
    fail_create: bool,
    /// The `max` each adoption was bounded by, in order.
    adopt_caps: Vec<u64>,
    next_generation: u64,
    /// The error `existing` returns, whatever the object.
    existing_error: Option<FileSinkError>,
    /// The error every create returns before it reads the body.
    create_error: Option<FileSinkError>,
    /// The errors the next seals return, in order. The object stays as the upload left it (all
    /// its bytes, no digest) unless `seal_failure_drops_object` is set.
    seal_errors: VecDeque<FileSinkError>,
    /// A failed seal also removes the object, as a sink does that cannot keep an unsealed one.
    seal_failure_drops_object: bool,
    /// What the stage said before it tried a stage again: the stage, the attempt that failed and
    /// the most attempts.
    retrying_calls: Vec<(FileStage, u32, u32)>,
}

impl MemorySink {
    fn with_object(name: &str, bytes: &[u8], sha256: Option<&str>) -> Self {
        let mut sink = Self::default();
        sink.objects.insert(
            name.to_owned(),
            (bytes.to_vec(), sha256.map(str::to_owned), 7),
        );
        sink
    }

    fn existing_file(&self, name: &str) -> Option<ExistingFile> {
        self.objects
            .get(name)
            .map(|(bytes, sha256, generation)| ExistingFile {
                path: format!("mem://{name}"),
                generation: Some(*generation),
                bytes: bytes.len() as u64,
                sha256: sha256.clone(),
                content_type: Some("audio/ogg".into()),
            })
    }
}

fn digest(bytes: &[u8]) -> String {
    crate::digest::sha256_hex(bytes)
}

impl FileSink for MemorySink {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        if let Some(error) = self.existing_error {
            return Err(error);
        }
        if self.broken {
            return Err(FileSinkError::Unavailable);
        }
        Ok(self.existing_file(name))
    }

    fn touch(&mut self, file: &ExistingFile) -> Result<(), FileSinkError> {
        self.touched.push(file.path.clone());
        Ok(())
    }

    fn adopt(&mut self, file: &ExistingFile, max: u64) -> Result<FileObject, FileSinkError> {
        self.adopted.push(file.path.clone());
        self.adopt_caps.push(max);
        let name = file.path.strip_prefix("mem://").unwrap().to_owned();
        let entry = self.objects.get_mut(&name).unwrap();
        assert!(entry.0.len() as u64 <= max);
        let sha256 = digest(&entry.0);
        entry.1 = Some(sha256.clone());
        Ok(FileObject {
            path: file.path.clone(),
            generation: file.generation,
            bytes: entry.0.len() as u64,
            sha256,
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        if let Some(error) = self.create_error {
            return Err(error);
        }
        if self.broken || self.fail_create {
            return Err(FileSinkError::Unavailable);
        }
        if let Some((name, bytes)) = self.racing.take() {
            self.objects.insert(name, (bytes, Some("other".into()), 3));
        }
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 1000];
        loop {
            match source.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => bytes.extend_from_slice(&chunk[..n]),
                // Nothing becomes visible: the session never completes.
                Err(_) => return Err(FileSinkError::Source),
            }
        }
        if self.objects.contains_key(request.name) {
            return Err(FileSinkError::Exists);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(request.name.to_owned(), (bytes, None, generation));
        Ok(CreatedFile {
            path: format!("mem://{}", request.name),
            generation: Some(generation),
        })
    }

    fn supports_empty_replacement(&self) -> bool {
        true
    }

    fn replace_empty(
        &mut self,
        request: &FileCreate<'_>,
        existing: &ExistingFile,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        if let Some((name, bytes)) = self.racing.take() {
            self.objects.insert(name, (bytes, Some("other".into()), 8));
        }
        let mut bytes = Vec::new();
        source
            .read_to_end(&mut bytes)
            .map_err(|_| FileSinkError::Source)?;
        let entry = self
            .objects
            .get(request.name)
            .ok_or(FileSinkError::Exists)?;
        if !entry.0.is_empty() || Some(entry.2) != existing.generation {
            return Err(FileSinkError::Exists);
        }
        self.next_generation = entry.2 + 1;
        self.objects
            .insert(request.name.to_owned(), (bytes, None, self.next_generation));
        Ok(CreatedFile {
            path: format!("mem://{}", request.name),
            generation: Some(self.next_generation),
        })
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        let name = created.path.strip_prefix("mem://").unwrap();
        if let Some(error) = self.seal_errors.pop_front() {
            if self.seal_failure_drops_object {
                self.objects.remove(name);
            }
            return Err(error);
        }
        let entry = self.objects.get_mut(name).unwrap();
        assert_eq!(entry.0.len() as u64, bytes);
        entry.1 = Some(sha256.to_owned());
        Ok(FileObject {
            path: created.path.clone(),
            generation: created.generation,
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }

    fn retrying(&mut self, stage: FileStage, attempt: u32, max_attempts: u32) {
        self.retrying_calls.push((stage, attempt, max_attempts));
    }
}

fn policy() -> FileFetchPolicy {
    let mut policy = FileFetchPolicy::new(
        OriginPolicy::new(&["https://files.example.com", "https://cdn.example.com:8443"]).unwrap(),
        vec!["audio/ogg".into(), "audio/mpeg".into()],
        1000,
        FileFetchTimeouts {
            first_byte: Duration::from_secs(5),
            idle: Duration::from_secs(5),
            file: Duration::from_secs(30),
        },
    );
    policy.retry_delay = Duration::ZERO;
    policy
}

fn request(url: &str) -> FileRequest {
    FileRequest {
        name: "c1/r1.opus".into(),
        url: Some(SensitiveUrl::new(url)),
        headers: BTreeMap::new(),
        credential_origin: None,
    }
}

fn credentialed(url: &str) -> FileRequest {
    FileRequest {
        headers: BTreeMap::from([("authorization".into(), format!("Bearer {CANARY}"))]),
        credential_origin: Some("https://files.example.com".into()),
        ..request(url)
    }
}

fn run(
    steps: Vec<Step>,
    sink: &mut MemorySink,
    request: &FileRequest,
) -> (Result<FileOutcome, ExecutionError>, Script) {
    run_with(steps, sink, request, &policy())
}

fn run_with(
    steps: Vec<Step>,
    sink: &mut MemorySink,
    request: &FileRequest,
    policy: &FileFetchPolicy,
) -> (Result<FileOutcome, ExecutionError>, Script) {
    let mut http = script(steps);
    let outcome = fetch_file(&mut http, sink, policy, request, None);
    (outcome, http)
}

fn outcome(steps: Vec<Step>, request: &FileRequest) -> (FileOutcome, Script, MemorySink) {
    let mut sink = MemorySink::default();
    let (result, http) = run(steps, &mut sink, request);
    (result.unwrap(), http, sink)
}

fn pair(outcome: &FileOutcome) -> (FileStatus, Option<FileReason>) {
    (outcome.status, outcome.reason)
}

const URL: &str = "https://files.example.com/a/r1.opus?sig=abc";

#[test]
fn a_200_streams_into_the_sink_with_digest_size_and_content_type() {
    let body = vec![7_u8; 500];
    let (result, http, sink) = outcome(vec![ok(&body)], &request(URL));
    assert_eq!(pair(&result), (FileStatus::Stored, None));
    let object = result.object.unwrap();
    assert_eq!(object.bytes, 500);
    assert_eq!(object.sha256, digest(&body));
    assert_eq!(object.content_type.as_deref(), Some("audio/ogg"));
    assert_eq!(result.http_status, Some(200));
    assert_eq!(sink.objects["c1/r1.opus"].0, body);
    assert_eq!(http.seen.len(), 1);
}

#[test]
fn an_existing_object_with_a_digest_is_reused_without_a_source_call() {
    let mut sink = MemorySink::with_object("c1/r1.opus", b"old", Some("abc"));
    let (result, http) = run(vec![], &mut sink, &request(URL));
    let result = result.unwrap();
    assert_eq!(pair(&result), (FileStatus::Reused, None));
    assert_eq!(result.object.unwrap().sha256, "abc");
    assert!(http.seen.is_empty());
    assert_eq!(sink.touched, ["mem://c1/r1.opus"]);
}

#[test]
fn an_existing_object_with_no_digest_is_hashed_by_the_sink_and_reused() {
    let mut sink = MemorySink::with_object("c1/r1.opus", b"left behind", None);
    let (result, http) = run(vec![], &mut sink, &request(URL));
    let result = result.unwrap();
    assert_eq!(pair(&result), (FileStatus::Reused, None));
    assert_eq!(result.object.unwrap().sha256, digest(b"left behind"));
    assert!(http.seen.is_empty());
    assert_eq!(sink.adopted.len(), 1);
}

#[test]
fn a_reused_file_needs_no_url() {
    let mut sink = MemorySink::with_object("c1/r1.opus", b"old", Some("abc"));
    let mut no_url = request(URL);
    no_url.url = None;
    let (result, _) = run(vec![], &mut sink, &no_url);
    assert_eq!(result.unwrap().status, FileStatus::Reused);
}

#[test]
fn a_record_with_no_url_is_skipped() {
    let mut no_url = request(URL);
    no_url.url = None;
    let (result, http, _) = outcome(vec![], &no_url);
    assert_eq!(
        pair(&result),
        (FileStatus::Skipped, Some(FileReason::NoUrl))
    );
    assert!(http.seen.is_empty());
}

#[test]
fn the_content_type_is_checked_on_the_headers_before_the_sink_reads() {
    let wrong = step(
        200,
        &[("content-type", "text/html"), ("content-length", "3")],
        Body::Bytes(b"abc".to_vec()),
    );
    let none = step(200, &[], Body::Bytes(b"abc".to_vec()));
    for response in [wrong, none] {
        let (result, _, sink) = outcome(vec![response], &request(URL));
        assert_eq!(
            pair(&result),
            (FileStatus::Skipped, Some(FileReason::ContentType))
        );
        assert!(sink.objects.is_empty());
    }
}

#[test]
fn a_content_length_over_the_cap_is_refused_before_the_sink_reads() {
    let big = step(
        200,
        &[("content-type", "audio/ogg"), ("content-length", "1001")],
        Body::Bytes(vec![1; 1001]),
    );
    let (result, _, sink) = outcome(vec![big], &request(URL));
    assert_eq!(
        pair(&result),
        (FileStatus::Skipped, Some(FileReason::TooLarge))
    );
    assert!(sink.objects.is_empty());
}

#[test]
fn the_cap_is_enforced_while_streaming_when_the_length_is_missing_or_false() {
    for headers in [
        vec![("content-type", "audio/ogg")],
        vec![("content-type", "audio/ogg"), ("content-length", "10")],
    ] {
        let response = step(200, &headers, Body::Bytes(vec![1; 5000]));
        let (result, http, sink) = outcome(vec![response], &request(URL));
        let expected = (FileStatus::Skipped, Some(FileReason::TooLarge));
        assert_eq!(pair(&result), expected);
        assert!(sink.objects.is_empty());
        assert_eq!(http.seen.len(), 1, "an oversize file is not retried");
    }
}

#[test]
fn a_redirect_chain_is_followed_and_every_hop_is_checked() {
    let (result, http, _) = outcome(
        vec![
            redirect("https://cdn.example.com:8443/step"),
            redirect("/final?x=1"),
            ok(b"abc"),
        ],
        &request(URL),
    );
    assert_eq!(result.status, FileStatus::Stored);
    let urls: Vec<_> = http.seen.iter().map(|(url, _)| url.as_str()).collect();
    assert_eq!(
        urls,
        [
            URL,
            "https://cdn.example.com:8443/step",
            "https://cdn.example.com:8443/final?x=1"
        ]
    );
}

#[test]
fn a_redirect_to_an_origin_that_is_not_allowed_is_refused_and_never_requested() {
    for target in [
        "https://evil.example.net/x",
        "https://files.example.com.evil.net/x",
        "https://files.example.com:8443/x",
        "http://files.example.com/x",
        "ftp://files.example.com/x",
    ] {
        let (result, http, _) = outcome(vec![redirect(target)], &request(URL));
        assert_eq!(
            pair(&result),
            (FileStatus::Skipped, Some(FileReason::OriginRefused)),
            "{target}"
        );
        assert_eq!(http.seen.len(), 1, "{target}");
    }
}

#[test]
fn a_fourth_hop_is_refused() {
    let hops = (0..4).map(|n| redirect(&format!("https://files.example.com/{n}")));
    let (result, http, _) = outcome(hops.collect(), &request(URL));
    assert_eq!(
        pair(&result),
        (FileStatus::Skipped, Some(FileReason::OriginRefused))
    );
    assert_eq!(http.seen.len(), 4);
}

#[test]
fn a_redirect_without_a_location_is_a_bad_response_refusal() {
    let (result, _, _) = outcome(vec![step(302, &[], Body::Bytes(Vec::new()))], &request(URL));
    assert_eq!(result.status, FileStatus::Skipped);
}

#[test]
fn plain_http_needs_the_opt_in_and_an_allowed_origin() {
    let mut open = policy();
    open.origins = OriginPolicy::new(&["https://files.example.com:9000"]).unwrap();
    let plain = "http://files.example.com:9000/a";
    let (refused, _) = run_with(vec![], &mut MemorySink::default(), &request(plain), &open);
    assert_eq!(refused.unwrap().reason, Some(FileReason::OriginRefused));

    open.insecure_http = InsecureHttpHosts::parse(["files.example.com:9000"]).unwrap();
    let (stored, http) = run_with(
        vec![ok(b"abc")],
        &mut MemorySink::default(),
        &request(plain),
        &open,
    );
    assert_eq!(stored.unwrap().status, FileStatus::Stored);
    assert_eq!(http.seen[0].0, plain);
}

#[test]
fn credentials_go_to_the_credential_origin_only_and_are_dropped_across_origins() {
    let (result, http, _) = outcome(
        vec![
            redirect("https://files.example.com/same-origin"),
            redirect("https://cdn.example.com:8443/other"),
            redirect("https://files.example.com/back"),
            ok(b"abc"),
        ],
        &credentialed(URL),
    );
    assert_eq!(result.status, FileStatus::Stored);
    let sent: Vec<usize> = http.seen.iter().map(|(_, names)| names.len()).collect();
    // Kept on the same origin; dropped on the other; not restored on coming back.
    assert_eq!(sent, [1, 1, 0, 0]);
}

#[test]
fn headers_without_a_credential_origin_or_to_another_origin_are_refused_before_any_call() {
    let mut no_origin = credentialed(URL);
    no_origin.credential_origin = None;
    let elsewhere = credentialed("https://cdn.example.com:8443/a");
    let mut host_header = credentialed(URL);
    host_header.headers.insert("Host".into(), "x".into());
    for request in [no_origin, elsewhere, host_header] {
        let (result, http, _) = outcome(vec![], &request);
        assert_eq!(
            pair(&result),
            (FileStatus::Skipped, Some(FileReason::OriginRefused))
        );
        assert!(http.seen.is_empty());
    }
}

#[test]
fn statuses_map_to_the_design_table() {
    type Case = (u16, bool, FileStatus, FileReason);
    let cases: [Case; 9] = [
        (404, false, FileStatus::Missing, FileReason::NotFound),
        // `URL` is presigned (`sig`), so a 410 is its lapsed signature, not a file the host lost.
        (410, false, FileStatus::Expired, FileReason::Signature),
        (403, false, FileStatus::Expired, FileReason::Signature),
        (400, false, FileStatus::Expired, FileReason::Signature),
        (401, true, FileStatus::AuthFailed, FileReason::Credentials),
        (403, true, FileStatus::AuthFailed, FileReason::Credentials),
        (401, false, FileStatus::AuthFailed, FileReason::Credentials),
        (418, false, FileStatus::Failed, FileReason::Http4xx),
        (204, false, FileStatus::Failed, FileReason::BadResponse),
    ];
    for (code, with_credentials, expected_status, reason) in cases {
        let request = if with_credentials {
            credentialed(URL)
        } else {
            request(URL)
        };
        let (result, http, sink) = outcome(vec![status(code)], &request);
        assert_eq!(pair(&result), (expected_status, Some(reason)), "{code}");
        assert_eq!(result.http_status, Some(code));
        assert_eq!(http.seen.len(), 1, "{code} is not retried");
        assert!(sink.objects.is_empty());
    }
}

#[test]
fn a_presigned_link_the_host_no_longer_honours_is_expired_on_403_and_410() {
    let signed = [
        "https://files.example.com/r1?X-Amz-Signature=secret&X-Amz-Expires=60",
        "https://files.example.com/r1?sig=secret",
        "https://files.example.com/r1?Expires=1700000000&Key=k",
        "https://files.example.com/r1?se=2026-11-20T00%3A00%3A00Z",
    ];
    for url in signed {
        for code in [403, 410] {
            let (result, http, _) = outcome(vec![status(code)], &request(url));
            assert_eq!(
                pair(&result),
                (FileStatus::Expired, Some(FileReason::Signature)),
                "{code} {url}"
            );
            assert_eq!(result.http_status, Some(code));
            assert_eq!(http.seen.len(), 1, "an expired link is not retried");
        }
    }
    // A 410 on a link that carries no signature or expiry is a file the host lost.
    let (result, ..) = outcome(
        vec![status(410)],
        &request("https://files.example.com/r1?page=2"),
    );
    assert_eq!(
        pair(&result),
        (FileStatus::Missing, Some(FileReason::NotFound))
    );
    // With credentials the link's own parameters say nothing about them.
    let mut with_credentials = credentialed("https://files.example.com/r1?sig=secret");
    with_credentials
        .headers
        .insert("x-extra".into(), "1".into());
    let (result, ..) = outcome(vec![status(410)], &with_credentials);
    assert_eq!(
        pair(&result),
        (FileStatus::Missing, Some(FileReason::NotFound))
    );
}

#[test]
fn a_file_still_being_prepared_is_deferred_as_not_ready_after_two_retries() {
    let steps = vec![status(202), status(202), status(202), ok(b"unused")];
    let (result, http, sink) = outcome(steps, &request(URL));
    assert_eq!(
        pair(&result),
        (FileStatus::Deferred, Some(FileReason::NotReady))
    );
    assert_eq!(result.http_status, Some(202));
    assert_eq!(http.seen.len(), 3, "one attempt and two retries");
    assert!(
        sink.objects.is_empty(),
        "nothing is stored for a file not ready"
    );
}

#[test]
fn a_file_that_becomes_ready_within_the_retries_is_stored() {
    let preparing = step(202, &[("retry-after", "0")], Body::Bytes(Vec::new()));
    let (result, http, sink) = outcome(vec![preparing, ok(b"ready")], &request(URL));
    assert_eq!(pair(&result), (FileStatus::Stored, None));
    assert_eq!(http.seen.len(), 2);
    assert_eq!(sink.objects.len(), 1);
}

#[test]
fn rate_limits_and_server_errors_retry_twice_then_fail() {
    for (code, reason) in [
        (429, FileReason::RateLimited),
        (500, FileReason::Http5xx),
        (503, FileReason::Http5xx),
        (408, FileReason::Timeout),
    ] {
        let steps = vec![status(code), status(code), status(code), ok(b"unused")];
        let (result, http, _) = outcome(steps, &request(URL));
        assert_eq!(pair(&result), (FileStatus::Failed, Some(reason)), "{code}");
        assert_eq!(http.seen.len(), 3, "{code}: one attempt and two retries");
    }
}

#[test]
fn a_retry_that_succeeds_stores_the_file() {
    let retry = step(429, &[("retry-after", "0")], Body::Bytes(Vec::new()));
    let (result, http, _) = outcome(vec![retry, status(502), ok(b"abc")], &request(URL));
    assert_eq!(pair(&result), (FileStatus::Stored, None));
    assert_eq!(http.seen.len(), 3);
}

#[test]
fn a_retry_after_that_does_not_fit_the_file_timeout_is_not_waited_for() {
    let mut short = policy();
    short.timeouts.file = Duration::from_secs(2);
    let slow = step(429, &[("retry-after", "30")], Body::Bytes(Vec::new()));
    let started = Instant::now();
    let (result, http) = run_with(
        vec![slow],
        &mut MemorySink::default(),
        &request(URL),
        &short,
    );
    assert_eq!(result.unwrap().reason, Some(FileReason::RateLimited));
    assert_eq!(http.seen.len(), 1);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn a_truncated_body_leaves_no_object_and_is_retried_then_failed() {
    let truncated = || {
        step(
            200,
            &[("content-type", "audio/ogg"), ("content-length", "100")],
            Body::Bytes(vec![1; 40]),
        )
    };
    let (result, http, sink) = outcome(vec![truncated(), truncated(), truncated()], &request(URL));
    assert_eq!(
        pair(&result),
        (FileStatus::Failed, Some(FileReason::Truncated))
    );
    assert_eq!(http.seen.len(), 3);
    assert!(sink.objects.is_empty());
}

#[test]
fn a_reset_mid_body_is_truncated_and_a_stall_is_a_timeout() {
    for (kind, reason) in [
        (ErrorKind::ConnectionReset, FileReason::Truncated),
        (ErrorKind::TimedOut, FileReason::Timeout),
    ] {
        let broken = || {
            step(
                200,
                &[("content-type", "audio/ogg")],
                Body::Then(vec![1; 40], kind),
            )
        };
        let (result, http, sink) = outcome(vec![broken(), broken(), broken()], &request(URL));
        assert_eq!(pair(&result), (FileStatus::Failed, Some(reason)));
        assert_eq!(http.seen.len(), 3);
        assert!(sink.objects.is_empty());
    }
}

#[test]
fn a_transport_that_gets_no_answer_is_a_timeout_and_a_certificate_failure_is_not_retried() {
    struct Down(ExecutionError, usize);
    impl HttpPort for Down {
        fn streams_bodies(&self) -> bool {
            true
        }
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            unreachable!()
        }
        fn send_streaming(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<crate::execution::HttpStreamResponse, ExecutionError> {
            self.1 += 1;
            Err(self.0.clone())
        }
    }
    for (error, status, reason, calls) in [
        (
            ExecutionError::Http,
            FileStatus::Failed,
            FileReason::Timeout,
            3,
        ),
        (
            ExecutionError::Deadline,
            FileStatus::Failed,
            FileReason::Timeout,
            3,
        ),
        (
            ExecutionError::HttpCertificate,
            FileStatus::Failed,
            FileReason::Certificate,
            1,
        ),
        (
            ExecutionError::UnsafeRequest,
            FileStatus::Skipped,
            FileReason::OriginRefused,
            1,
        ),
        (
            ExecutionError::HttpResponseBudget { status: 200 },
            FileStatus::Skipped,
            FileReason::TooLarge,
            1,
        ),
        (
            ExecutionError::HttpResponseBudget { status: 404 },
            FileStatus::Missing,
            FileReason::NotFound,
            1,
        ),
    ] {
        let mut http = Down(error, 0);
        let result = fetch_file(
            &mut http,
            &mut MemorySink::default(),
            &policy(),
            &request(URL),
            None,
        );
        assert_eq!(pair(&result.unwrap()), (status, Some(reason)));
        assert_eq!(http.1, calls);
    }
    let mut cancelled = Down(ExecutionError::Cancelled, 0);
    let result = fetch_file(
        &mut cancelled,
        &mut MemorySink::default(),
        &policy(),
        &request(URL),
        None,
    );
    assert_eq!(result.unwrap_err(), ExecutionError::Cancelled);
}

#[test]
fn the_file_timeout_bounds_a_slow_download() {
    struct Slow;
    impl Read for Slow {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            std::thread::sleep(Duration::from_millis(60));
            buffer[0] = 1;
            Ok(1)
        }
    }
    struct SlowPort;
    impl HttpPort for SlowPort {
        fn streams_bodies(&self) -> bool {
            true
        }
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            unreachable!()
        }
        fn send_streaming(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<crate::execution::HttpStreamResponse, ExecutionError> {
            Ok(crate::execution::HttpStreamResponse {
                status: 200,
                headers: BTreeMap::from([("content-type".into(), "audio/ogg".into())]),
                body: Box::new(Slow),
            })
        }
    }
    let mut quick = policy();
    quick.timeouts.file = Duration::from_millis(300);
    quick.retries = 0;
    let mut sink = MemorySink::default();
    let result = fetch_file(&mut SlowPort, &mut sink, &quick, &request(URL), None).unwrap();
    assert_eq!(
        pair(&result),
        (FileStatus::Failed, Some(FileReason::Timeout))
    );
    assert!(sink.objects.is_empty());
}

#[test]
fn too_little_run_time_defers_the_file_before_any_call() {
    let mut http = script(vec![]);
    let near = Instant::now() + Duration::from_secs(5);
    let result = fetch_file(
        &mut http,
        &mut MemorySink::default(),
        &policy(),
        &request(URL),
        Some(near),
    );
    assert_eq!(
        pair(&result.unwrap()),
        (FileStatus::Deferred, Some(FileReason::Deadline))
    );
    assert!(http.seen.is_empty());
}

#[test]
fn losing_the_create_race_reuses_the_winner() {
    let mut sink = MemorySink {
        racing: Some(("c1/r1.opus".into(), b"winner".to_vec())),
        ..MemorySink::default()
    };
    let (result, _) = run(vec![ok(b"abc")], &mut sink, &request(URL));
    let result = result.unwrap();
    assert_eq!(pair(&result), (FileStatus::Reused, None));
    assert_eq!(result.object.unwrap().sha256, "other");
}

#[test]
fn a_sink_failure_fails_the_run_with_its_code_and_key_and_names_no_url() {
    let mut sink = MemorySink {
        broken: true,
        ..MemorySink::default()
    };
    let (result, http) = run(vec![ok(b"abc")], &mut sink, &request(URL));
    let error = result.unwrap_err();
    assert_eq!(
        error,
        ExecutionError::FileLanding(FileLandingFault {
            code: CODE_EXISTING_UNREADABLE,
            key: Some("c1/r1.opus".into()),
            reason: "sink_unavailable",
        })
    );
    assert!(http.seen.is_empty());
    let text = error.to_string();
    assert_eq!(
        text,
        "RNL-FILES-EXISTING-UNREADABLE: key=c1/r1.opus reason=sink_unavailable"
    );
    assert!(
        !text.contains("files.example.com") && !text.contains(CANARY),
        "{text}"
    );
}

/// The fault a failed landing carries.
fn fault_of(result: Result<FileOutcome, ExecutionError>) -> FileLandingFault {
    match result {
        Err(ExecutionError::FileLanding(fault)) => fault,
        other => panic!("expected a landing fault, got {other:?}"),
    }
}

/// The sink errors a store can answer with and the closed label each gives a failed run.
const SINK_LABELS: [(FileSinkError, &str); 9] = [
    (FileSinkError::Exists, "sink_exists"),
    (FileSinkError::Source, "sink_source"),
    (FileSinkError::Integrity, "sink_integrity"),
    (FileSinkError::Unavailable, "sink_unavailable"),
    (FileSinkError::Deadline, "sink_deadline"),
    (FileSinkError::Storage, "sink_storage"),
    (FileSinkError::Client, "sink_client"),
    (FileSinkError::NotFound, "sink_not_found"),
    (FileSinkError::InvalidInput, "sink_invalid"),
];

#[test]
fn every_sink_error_has_its_own_closed_label() {
    for (error, label) in SINK_LABELS {
        assert_eq!(sink_reason(error), label);
    }
    let distinct: std::collections::BTreeSet<_> =
        SINK_LABELS.iter().map(|(_, label)| *label).collect();
    assert_eq!(
        distinct.len(),
        SINK_LABELS.len(),
        "two errors share a label"
    );
    for (_, label) in SINK_LABELS {
        assert!(
            label.starts_with("sink_")
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte == b'_'),
            "{label}"
        );
    }
}

#[test]
fn a_failed_create_names_the_sink_error_that_stopped_it() {
    for (error, label) in SINK_LABELS {
        if matches!(
            error,
            FileSinkError::Exists | FileSinkError::Source | FileSinkError::Integrity
        ) {
            // These three have their own paths: a race, a source fault, a refused object.
            continue;
        }
        let mut sink = MemorySink {
            create_error: Some(error),
            ..MemorySink::default()
        };
        let (result, _) = run(vec![ok(b"abc")], &mut sink, &request(URL));
        let fault = fault_of(result);
        assert_eq!(
            fault,
            FileLandingFault {
                code: CODE_WRITE_FAILED,
                key: Some("c1/r1.opus".into()),
                reason: label,
            }
        );
        let text = ExecutionError::FileLanding(fault).to_string();
        assert_eq!(
            text,
            format!("RNL-FILES-WRITE-FAILED: key=c1/r1.opus reason={label}")
        );
    }
}

#[test]
fn a_failed_lookup_of_the_object_names_the_sink_error_that_stopped_it() {
    for (error, label) in SINK_LABELS {
        let mut sink = MemorySink {
            existing_error: Some(error),
            ..MemorySink::default()
        };
        let (result, http) = run(vec![ok(b"abc")], &mut sink, &request(URL));
        assert_eq!(
            fault_of(result),
            FileLandingFault {
                code: CODE_EXISTING_UNREADABLE,
                key: Some("c1/r1.opus".into()),
                reason: label,
            }
        );
        assert!(http.seen.is_empty(), "{label}: no source call");
    }
}

#[test]
fn a_seal_that_hits_its_deadline_is_retried_for_the_file_and_the_object_is_adopted() {
    let body = vec![7_u8; 500];
    let mut sink = MemorySink {
        seal_errors: VecDeque::from([FileSinkError::Deadline]),
        ..MemorySink::default()
    };
    let (result, http) = run(vec![ok(&body), ok(&body)], &mut sink, &request(URL));
    let result = result.expect("the second attempt lands the file");
    // The first attempt left an object that holds every byte and no digest. The second attempt's
    // create is refused as existing, and the object is adopted by a bounded read.
    assert_eq!(pair(&result), (FileStatus::Reused, None));
    let object = result.object.unwrap();
    assert_eq!(
        (object.bytes, object.sha256.as_str()),
        (500, digest(&body).as_str())
    );
    assert_eq!(http.seen.len(), 2);
    assert_eq!(sink.adopted, ["mem://c1/r1.opus"]);
    assert_eq!(
        sink.objects["c1/r1.opus"].1.as_deref(),
        Some(digest(&body).as_str()),
        "the digest is recorded on the object"
    );
}

#[test]
fn a_seal_retry_that_creates_the_object_again_ends_stored() {
    let body = vec![7_u8; 500];
    let mut sink = MemorySink {
        seal_errors: VecDeque::from([FileSinkError::Storage]),
        seal_failure_drops_object: true,
        ..MemorySink::default()
    };
    let (result, http) = run(vec![ok(&body), ok(&body)], &mut sink, &request(URL));
    let result = result.expect("the second attempt lands the file");
    assert_eq!(pair(&result), (FileStatus::Stored, None));
    assert_eq!(result.object.unwrap().sha256, digest(&body));
    assert_eq!(http.seen.len(), 2);
    assert!(sink.adopted.is_empty());
}

#[test]
fn a_seal_that_keeps_failing_stops_the_run_after_the_attempts_with_the_sink_reason() {
    let body = vec![7_u8; 500];
    for (error, label) in [
        (FileSinkError::Deadline, "sink_deadline"),
        (FileSinkError::Storage, "sink_storage"),
    ] {
        let mut sink = MemorySink {
            seal_errors: VecDeque::from([error; 3]),
            seal_failure_drops_object: true,
            ..MemorySink::default()
        };
        let (result, http) = run(
            vec![ok(&body), ok(&body), ok(&body), ok(&body)],
            &mut sink,
            &request(URL),
        );
        assert_eq!(
            fault_of(result),
            FileLandingFault {
                code: CODE_WRITE_FAILED,
                key: Some("c1/r1.opus".into()),
                reason: label,
            }
        );
        // The first attempt and the policy's two retries.
        assert_eq!(http.seen.len(), 3, "{label}");
    }
}

#[test]
fn a_seal_failure_that_names_no_retryable_cause_stops_the_run_at_once() {
    let body = vec![7_u8; 500];
    for (error, label) in [
        (FileSinkError::Unavailable, "sink_unavailable"),
        (FileSinkError::InvalidInput, "sink_invalid"),
        (FileSinkError::NotFound, "sink_not_found"),
        (FileSinkError::Client, "sink_client"),
    ] {
        let mut sink = MemorySink {
            seal_errors: VecDeque::from([error]),
            ..MemorySink::default()
        };
        let (result, http) = run(vec![ok(&body), ok(&body)], &mut sink, &request(URL));
        assert_eq!(fault_of(result).reason, label);
        assert_eq!(http.seen.len(), 1, "{label}: not retried");
    }
}

#[test]
fn a_seal_is_not_retried_when_the_file_has_no_time_for_the_wait() {
    let body = vec![7_u8; 500];
    let mut policy = policy();
    // The wait is longer than the file's 30 s: the retry cannot fit, so the first failure ends it.
    policy.retry_delay = Duration::from_secs(60);
    let mut sink = MemorySink {
        seal_errors: VecDeque::from([FileSinkError::Deadline]),
        ..MemorySink::default()
    };
    let (result, http) = run_with(
        vec![ok(&body), ok(&body)],
        &mut sink,
        &request(URL),
        &policy,
    );
    assert_eq!(fault_of(result).reason, "sink_deadline");
    assert_eq!(http.seen.len(), 1);
}

/// A `file_download` key is the name below the stream directory, whatever the raw path.
#[test]
fn the_key_is_the_name_below_the_stream_directory() {
    assert_eq!(
        key_of("raw/herbarium/_files/survey_memos/c1/r1.webm"),
        "c1/r1.webm"
    );
    assert_eq!(key_of("raw/x/_files/s/c1/r1.webm"), "c1/r1.webm");
    assert_eq!(key_of("short"), "short");
}

fn size_match_policy() -> FileFetchPolicy {
    let mut policy = policy();
    policy.reuse_existing = ReuseExisting::SizeMatch;
    policy
}

fn any_policy() -> FileFetchPolicy {
    let mut policy = policy();
    policy.reuse_existing = ReuseExisting::Any;
    policy
}

fn reuse_of(
    sink: &mut MemorySink,
    policy: &FileFetchPolicy,
    steps: Vec<Step>,
) -> (Result<FileOutcome, ExecutionError>, Script) {
    run_with(steps, sink, &request(URL), policy)
}

#[test]
fn size_match_is_the_default_and_its_spelling_round_trips() {
    assert_eq!(ReuseExisting::default(), ReuseExisting::SizeMatch);
    assert_eq!(
        FileFetchPolicy::new(
            OriginPolicy::new(&["https://files.example.com"]).unwrap(),
            vec!["audio/ogg".into()],
            1000,
            FileFetchTimeouts {
                first_byte: Duration::from_secs(5),
                idle: Duration::from_secs(5),
                file: Duration::from_secs(30),
            },
        )
        .reuse_existing,
        ReuseExisting::SizeMatch
    );
    for value in [ReuseExisting::SizeMatch, ReuseExisting::Any] {
        assert_eq!(ReuseExisting::parse(value.as_str()), Some(value));
    }
    assert_eq!(ReuseExisting::parse("Any"), None);
    assert_eq!(ReuseExisting::parse("head"), None);
}

#[test]
fn size_match_refuses_an_unread_object_over_max_file_bytes_with_its_code() {
    // 2000 bytes stored, no digest recorded, cap 1000: the default cannot read it.
    let mut sink = MemorySink::with_object("c1/r1.opus", &[9_u8; 2000], None);
    let (result, http) = reuse_of(&mut sink, &size_match_policy(), vec![]);
    let error = result.unwrap_err();
    assert_eq!(
        error,
        ExecutionError::FileLanding(FileLandingFault {
            code: CODE_EXISTING_SIZE_MISMATCH,
            key: Some("c1/r1.opus".into()),
            reason: "stored_over_max_file_bytes",
        })
    );
    assert!(
        http.seen.is_empty(),
        "no media request for an existing object"
    );
    assert!(sink.adopted.is_empty(), "the object is not read");
    assert!(sink.touched.is_empty());
}

#[test]
fn any_adopts_an_unread_object_over_max_file_bytes_as_stored() {
    let body = vec![9_u8; 2000];
    let mut sink = MemorySink::with_object("c1/r1.opus", &body, None);
    let (result, http) = reuse_of(&mut sink, &any_policy(), vec![]);
    let result = result.unwrap();
    assert_eq!(pair(&result), (FileStatus::Reused, None));
    let object = result.object.unwrap();
    assert_eq!(object.bytes, 2000, "the column is the stored size");
    assert_eq!(object.sha256, digest(&body));
    assert_eq!(object.content_type.as_deref(), Some("audio/ogg"));
    assert!(
        http.seen.is_empty(),
        "no media request for an existing object"
    );
    assert_eq!(sink.adopted.len(), 1);
    assert_eq!(
        sink.objects["c1/r1.opus"].0, body,
        "the object is untouched"
    );
}

#[test]
fn the_adoption_read_is_bounded_by_max_file_bytes_under_size_match_and_by_the_ceiling_under_any() {
    let mut sink = MemorySink::with_object("c1/r1.opus", &[1_u8; 900], None);
    let (result, _) = reuse_of(&mut sink, &size_match_policy(), vec![]);
    assert_eq!(pair(&result.unwrap()), (FileStatus::Reused, None));
    assert_eq!(sink.adopt_caps, [1000]);

    let mut sink = MemorySink::with_object("c1/r1.opus", &[1_u8; 2000], None);
    let (result, _) = reuse_of(&mut sink, &any_policy(), vec![]);
    assert_eq!(pair(&result.unwrap()), (FileStatus::Reused, None));
    assert_eq!(sink.adopt_caps, [MAX_FILE_BYTES_LIMIT]);
}

#[test]
fn any_with_a_recorded_digest_reuses_the_object_without_a_read_or_a_download() {
    let mut sink = MemorySink::with_object("c1/r1.opus", &[2_u8; 5000], Some("abc"));
    let (result, http) = reuse_of(&mut sink, &any_policy(), vec![]);
    let result = result.unwrap();
    assert_eq!(pair(&result), (FileStatus::Reused, None));
    let object = result.object.unwrap();
    assert_eq!((object.bytes, object.sha256.as_str()), (5000, "abc"));
    assert!(sink.adopted.is_empty());
    assert!(http.seen.is_empty());
    assert_eq!(sink.touched, ["mem://c1/r1.opus"]);
}

#[test]
fn any_still_downloads_a_missing_object() {
    let mut sink = MemorySink::default();
    let (result, http) = reuse_of(&mut sink, &any_policy(), vec![ok(b"fresh")]);
    let result = result.unwrap();
    assert_eq!(pair(&result), (FileStatus::Stored, None));
    assert_eq!(http.seen.len(), 1);
    assert_eq!(sink.objects["c1/r1.opus"].0, b"fresh");
}

/// A destination whose read counts other bytes than the object's stored size, as a decoded read may.
struct Decoded(MemorySink);

impl FileSink for Decoded {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        self.0.existing(name)
    }
    fn touch(&mut self, file: &ExistingFile) -> Result<(), FileSinkError> {
        self.0.touch(file)
    }
    fn adopt(&mut self, file: &ExistingFile, max: u64) -> Result<FileObject, FileSinkError> {
        let mut object = self.0.adopt(file, max)?;
        object.bytes += 1;
        Ok(object)
    }
    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        self.0.create(request, source)
    }
    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        self.0.seal(created, sha256, bytes, content_type)
    }
}

#[test]
fn size_match_keeps_the_bytes_the_read_counted_and_any_keeps_the_stored_size() {
    let body = vec![4_u8; 300];
    let mut sink = Decoded(MemorySink::with_object("c1/r1.opus", &body, None));
    let mut http = script(vec![]);
    let result = fetch_file(
        &mut http,
        &mut sink,
        &size_match_policy(),
        &request(URL),
        None,
    );
    assert_eq!(result.unwrap().object.unwrap().bytes, 301);

    let mut sink = Decoded(MemorySink::with_object("c1/r1.opus", &body, None));
    let result = fetch_file(&mut http, &mut sink, &any_policy(), &request(URL), None);
    assert_eq!(result.unwrap().object.unwrap().bytes, 300);
}

#[test]
fn a_refused_write_carries_its_code_and_key_and_its_reason() {
    let mut sink = MemorySink {
        fail_create: true,
        ..MemorySink::default()
    };
    let (result, _) = run(vec![ok(b"abc")], &mut sink, &request(URL));
    assert_eq!(
        result.unwrap_err(),
        ExecutionError::FileLanding(FileLandingFault {
            code: CODE_WRITE_FAILED,
            key: Some("c1/r1.opus".into()),
            reason: "sink_unavailable",
        })
    );
}

#[test]
fn no_url_header_or_body_reaches_any_output() {
    let canary_url = format!("https://files.example.com/{CANARY}?token={CANARY}");
    let mut seen = String::new();
    let cases: Vec<Vec<Step>> = vec![
        vec![ok(b"abc")],
        vec![status(404)],
        vec![status(403)],
        vec![redirect(&format!("https://evil.example.net/{CANARY}"))],
        (0..3)
            .map(|_| {
                step(
                    200,
                    &[("content-type", "audio/ogg")],
                    Body::Then(vec![1; 3], ErrorKind::ConnectionReset),
                )
            })
            .collect(),
    ];
    for steps in cases {
        let request = credentialed(&canary_url);
        seen.push_str(&format!("{request:?}"));
        let mut sink = MemorySink::default();
        let (result, _) = run(steps, &mut sink, &request);
        seen.push_str(&format!("{result:?}"));
    }
    seen.push_str(&format!("{:?}", SensitiveUrl::new(&canary_url)));
    seen.push_str(&format!("{:?}", FileSinkError::Source));
    assert!(!seen.contains(CANARY), "{seen}");
    assert!(!seen.contains("files.example.com/"), "{seen}");
}

#[test]
fn the_attachment_origin_policy_is_unchanged() {
    let get = |url: &str, headers: &[(&str, &str)]| HttpRequest {
        url: url.into(),
        method: HttpMethod::Get,
        headers: headers
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
        body: None,
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    };
    let allowed = ["https://files.example.com", "https://api.example.com"];
    let credential = "https://api.example.com";
    let check = |request: &HttpRequest| check_download_request(request, &allowed, credential);
    assert!(check(&get("https://files.example.com/a", &[])).is_ok());
    assert!(check(&get("https://api.example.com/a", &[("authorization", "x")])).is_ok());
    for refused in [
        get("https://evil.example.net/a", &[]),
        get("https://files.example.com/a", &[("authorization", "x")]),
        get("http://api.example.com/a", &[]),
        get("https://api.example.com/a", &[("Host", "x")]),
        get("https://api.example.com/a", &[("proxy-authorization", "x")]),
    ] {
        assert_eq!(check(&refused), Err(ExecutionError::UnsafeRequest));
    }
}

#[test]
fn empty_existing_object_without_link_is_not_reused() {
    let mut sink = MemorySink::with_object("c1/r1.opus", b"", None);
    let request = FileRequest {
        url: None,
        ..request("https://files.example.com/file")
    };
    let (result, http) = run(vec![], &mut sink, &request);
    assert_eq!(
        pair(&result.unwrap()),
        (FileStatus::Skipped, Some(FileReason::NoUrl))
    );
    assert!(http.seen.is_empty());
    assert!(sink.adopted.is_empty());
    assert!(sink.touched.is_empty());
    assert!(sink.objects["c1/r1.opus"].0.is_empty());
}

#[test]
fn empty_existing_object_is_replaced_only_at_its_generation() {
    let mut sink = MemorySink::with_object("c1/r1.opus", b"", None);
    let (result, http) = run(
        vec![ok(b"audio")],
        &mut sink,
        &request("https://files.example.com/file"),
    );
    assert_eq!(pair(&result.unwrap()), (FileStatus::Stored, None));
    assert_eq!(http.seen.len(), 1);
    assert_eq!(sink.objects["c1/r1.opus"].0, b"audio");
    assert_eq!(sink.objects["c1/r1.opus"].2, 8);
}

#[test]
fn replacement_race_preserves_the_nonempty_winner() {
    let mut sink = MemorySink::with_object("c1/r1.opus", b"", None);
    sink.racing = Some(("c1/r1.opus".into(), b"winner".to_vec()));
    let (result, _) = run(
        vec![ok(b"audio")],
        &mut sink,
        &request("https://files.example.com/file"),
    );
    assert_eq!(pair(&result.unwrap()), (FileStatus::Reused, None));
    assert_eq!(sink.objects["c1/r1.opus"].0, b"winner");
}

#[test]
fn empty_media_never_starts_a_create_or_replacement() {
    for headers in [
        vec![],
        vec![("content-type", "audio/ogg")],
        vec![("content-type", "audio/ogg"), ("content-length", "0")],
        vec![("content-type", "audio/ogg"), ("content-length", "10")],
    ] {
        for existing in [false, true] {
            let mut sink = if existing {
                MemorySink::with_object("c1/r1.opus", b"", None)
            } else {
                MemorySink::default()
            };
            let (result, _) = run(
                vec![step(200, &headers, Body::Bytes(Vec::new()))],
                &mut sink,
                &request("https://files.example.com/file"),
            );
            assert_eq!(
                pair(&result.unwrap()),
                (FileStatus::Deferred, Some(FileReason::EmptyMedia))
            );
            if existing {
                assert_eq!(sink.objects["c1/r1.opus"].2, 7);
            } else {
                assert!(sink.objects.is_empty());
            }
        }
    }
}

#[test]
fn a_redirect_from_https_to_plain_http_is_refused_even_to_a_listed_host() {
    let mut open = policy();
    open.insecure_http = InsecureHttpHosts::parse(["files.example.com"]).unwrap();
    let (result, http) = run_with(
        vec![redirect("http://files.example.com/plain")],
        &mut MemorySink::default(),
        &request(URL),
        &open,
    );
    assert_eq!(
        pair(&result.unwrap()),
        (FileStatus::Skipped, Some(FileReason::OriginRefused))
    );
    assert_eq!(http.seen.len(), 1);
}

#[test]
fn a_credential_goes_over_plain_http_only_to_loopback() {
    let mut open = policy();
    open.origins =
        OriginPolicy::new(&["https://files.example.com:9000", "https://127.0.0.1:8443"]).unwrap();
    open.insecure_http = InsecureHttpHosts::parse(["files.example.com:9000"]).unwrap();
    let credentialed_at = |url: &str, origin: &str| FileRequest {
        headers: BTreeMap::from([("authorization".into(), format!("Bearer {CANARY}"))]),
        credential_origin: Some(origin.into()),
        ..request(url)
    };
    // A listed host takes plain http only when no credential goes there.
    let (refused, http) = run_with(
        vec![],
        &mut MemorySink::default(),
        &credentialed_at(
            "http://files.example.com:9000/a",
            "http://files.example.com:9000",
        ),
        &open,
    );
    assert_eq!(
        pair(&refused.unwrap()),
        (FileStatus::Skipped, Some(FileReason::OriginRefused))
    );
    assert!(http.seen.is_empty());

    // Loopback takes the credential over plain http.
    let (stored, http) = run_with(
        vec![ok(b"abc")],
        &mut MemorySink::default(),
        &credentialed_at("http://127.0.0.1:8443/a", "http://127.0.0.1:8443"),
        &open,
    );
    assert_eq!(stored.unwrap().status, FileStatus::Stored);
    assert_eq!(http.seen[0].1, vec!["authorization".to_owned()]);
}

#[test]
fn a_seal_retry_is_said_to_the_sink_before_the_stage_tries_again() {
    let body = vec![7_u8; 500];
    let mut sink = MemorySink {
        seal_errors: VecDeque::from([FileSinkError::Storage]),
        seal_failure_drops_object: true,
        ..MemorySink::default()
    };
    let (result, _) = run(vec![ok(&body), ok(&body)], &mut sink, &request(URL));
    assert_eq!(pair(&result.unwrap()), (FileStatus::Stored, None));
    // The first of three attempts failed (the policy's two retries after the first).
    assert_eq!(sink.retrying_calls, [(FileStage::Seal, 1, 3)]);
}

#[test]
fn a_seal_that_keeps_failing_says_each_retry_and_not_the_last_failure() {
    let body = vec![7_u8; 500];
    let mut sink = MemorySink {
        seal_errors: VecDeque::from([FileSinkError::Deadline; 3]),
        seal_failure_drops_object: true,
        ..MemorySink::default()
    };
    let (result, _) = run(
        vec![ok(&body), ok(&body), ok(&body), ok(&body)],
        &mut sink,
        &request(URL),
    );
    assert!(result.is_err());
    // The third failure uses the attempts up: the stage does not retry it.
    assert_eq!(
        sink.retrying_calls,
        [(FileStage::Seal, 1, 3), (FileStage::Seal, 2, 3)]
    );
}

#[test]
fn a_stream_retry_is_not_a_sink_retry() {
    let body = vec![7_u8; 500];
    let mut sink = MemorySink::default();
    let (result, _) = run(vec![status(503), ok(&body)], &mut sink, &request(URL));
    assert_eq!(pair(&result.unwrap()), (FileStatus::Stored, None));
    assert!(sink.retrying_calls.is_empty());
}
