use super::*;
use runnel_core::execution::{HttpResponse, HttpStreamResponse};
use std::{collections::BTreeMap, io::Cursor};

struct Source {
    data: Vec<u8>,
    status: u16,
    called: bool,
    headers: BTreeMap<String, String>,
    read_failure: bool,
}
struct FailingReader;
impl Read for FailingReader {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("url-canary token-canary"))
    }
}
impl HttpPort for Source {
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
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.called = true;
        Ok(HttpStreamResponse {
            status: self.status,
            headers: self.headers.clone(),
            body: if self.read_failure {
                Box::new(FailingReader)
            } else {
                Box::new(Cursor::new(self.data.clone()))
            },
        })
    }
}
#[derive(Default)]
struct Sink {
    created: Vec<u8>,
    failed: bool,
    recovered: Option<u64>,
    checks: usize,
    creates: usize,
    object: String,
    verified: Vec<u64>,
    verification_fails: bool,
}
impl BinaryObjectSink for Sink {
    fn create(
        &mut self,
        _: &str,
        object: &str,
        mut spool: File,
        _: Duration,
    ) -> Result<u64, ExecutionError> {
        self.creates += 1;
        self.object = object.to_owned();
        spool.read_to_end(&mut self.created).unwrap();
        if self.failed {
            Err(ExecutionError::Sink)
        } else {
            Ok(11)
        }
    }
    fn matching_generation(
        &mut self,
        _: &str,
        _: &str,
        bytes: u64,
        sha256: &str,
        _: Duration,
    ) -> Result<Option<u64>, ExecutionError> {
        self.checks += 1;
        assert_eq!(bytes, self.created.len() as u64);
        assert_eq!(sha256, hex::encode(Sha256::digest(&self.created)));
        Ok(self.recovered)
    }
    fn verify_generation(
        &mut self,
        _: &str,
        _: &str,
        generation: u64,
        bytes: u64,
        sha256: &str,
        _: Duration,
    ) -> Result<(), ExecutionError> {
        self.verified.push(generation);
        assert_eq!(bytes, self.created.len() as u64);
        assert_eq!(sha256, hex::encode(Sha256::digest(&self.created)));
        if self.verification_fails {
            Err(ExecutionError::Sink)
        } else {
            Ok(())
        }
    }
}
fn request(url: &str) -> HttpRequest {
    HttpRequest {
        url: url.into(),
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}
fn source(data: &[u8], status: u16) -> Source {
    Source {
        data: data.into(),
        status,
        called: false,
        headers: BTreeMap::new(),
        read_failure: false,
    }
}
fn run(
    src: &mut Source,
    sink: &mut Sink,
    req: &HttpRequest,
    max: usize,
) -> Result<BinaryObjectReceipt, ExecutionError> {
    run_expected(src, sink, req, max, None)
}
fn run_expected(
    src: &mut Source,
    sink: &mut Sink,
    req: &HttpRequest,
    max: usize,
    expected_bytes: Option<u64>,
) -> Result<BinaryObjectReceipt, ExecutionError> {
    transfer_binary(
        src,
        sink,
        req,
        "bucket",
        "object",
        &["https://api.example", "https://cdn.example"],
        "https://api.example",
        max,
        expected_bytes,
        Duration::from_secs(10),
    )
}
#[test]
fn streams_and_reconciles_failed_creates_only_when_bytes_match() {
    let mut sink = Sink {
        failed: true,
        recovered: Some(9),
        ..Default::default()
    };
    let receipt = run(
        &mut source(b"hello", 200),
        &mut sink,
        &request("https://api.example/file"),
        5,
    )
    .unwrap();
    assert_eq!(receipt.generation, 9);
    assert_eq!(receipt.bytes, 5);
    assert_eq!(
        receipt.sha256,
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    );
    assert_eq!(sink.checks, 1);
    assert_eq!(sink.verified, [9]);
    let mut sink = Sink {
        failed: true,
        ..Default::default()
    };
    assert!(
        run(
            &mut source(b"hello", 200),
            &mut sink,
            &request("https://api.example/file"),
            5
        )
        .is_err()
    );
}
#[test]
fn rejects_oversize_and_redirect_without_upload() {
    for (data, status) in [(b"123456".as_slice(), 200), (b"".as_slice(), 302)] {
        let mut sink = Sink::default();
        assert!(
            run(
                &mut source(data, status),
                &mut sink,
                &request("https://api.example/file"),
                5
            )
            .is_err()
        );
        assert!(sink.created.is_empty());
    }
}
#[test]
fn origin_policy_blocks_credentials_and_untrusted_targets_before_http() {
    let mut req = request("https://cdn.example/file");
    req.headers.insert("x-api-key".into(), "secret".into());
    let mut src = source(b"ok", 200);
    assert!(run(&mut src, &mut Sink::default(), &req, 5).is_err());
    assert!(!src.called);
    req.headers.clear();
    req.url = "https://evil.example/file".into();
    assert!(run(&mut src, &mut Sink::default(), &req, 5).is_err());
    assert!(!src.called);
    req.url = "https://cdn.example/file".into();
    assert!(run(&mut src, &mut Sink::default(), &req, 5).is_ok());
}

#[test]
fn declared_length_must_match_the_complete_body_before_upload() {
    for (data, length) in [
        (b"abc".as_slice(), "4"),
        (b"abc".as_slice(), "2"),
        (b"".as_slice(), "1"),
        (b"abc".as_slice(), "invalid"),
        (b"abc".as_slice(), "3, 3"),
    ] {
        let mut src = source(data, 200);
        src.headers.insert("content-length".into(), length.into());
        let mut sink = Sink::default();
        assert!(run(&mut src, &mut sink, &request("https://api.example/file"), 8).is_err());
        assert_eq!(
            sink.creates, 0,
            "mismatched or malformed length reached the sink"
        );
        assert_eq!(sink.checks, 0);
    }
    let mut src = source(b"abc", 200);
    src.headers.insert("Content-Length".into(), "3".into());
    let mut sink = Sink::default();
    assert!(run(&mut src, &mut sink, &request("https://api.example/file"), 8).is_ok());
    assert_eq!(sink.creates, 1);
    assert_eq!(sink.verified, [11]);
}

#[test]
fn successful_create_requires_verified_exact_generation() {
    let mut sink = Sink {
        verification_fails: true,
        ..Default::default()
    };
    assert!(
        run(
            &mut source(b"abc", 200),
            &mut sink,
            &request("https://api.example/file"),
            8
        )
        .is_err()
    );
    assert_eq!(sink.creates, 1);
    assert_eq!(sink.checks, 0);
    assert_eq!(sink.verified, [11]);
}

#[test]
fn expected_metadata_size_must_match_even_when_content_length_matches() {
    let mut src = source(b"abc", 200);
    src.headers.insert("content-length".into(), "3".into());
    let mut sink = Sink::default();
    assert!(
        run_expected(
            &mut src,
            &mut sink,
            &request("https://api.example/file"),
            8,
            Some(4)
        )
        .is_err()
    );
    assert_eq!(sink.creates, 0);
    assert_eq!(sink.checks, 0);
    let mut src = source(b"abc", 200);
    src.headers.insert("content-length".into(), "3".into());
    assert!(
        run_expected(
            &mut src,
            &mut Sink::default(),
            &request("https://api.example/file"),
            8,
            Some(3)
        )
        .is_ok()
    );
    let mut src = source(b"", 200);
    assert!(
        run_expected(
            &mut src,
            &mut Sink::default(),
            &request("https://api.example/file"),
            8,
            Some(0)
        )
        .is_ok()
    );
    let mut src = source(b"abc", 200);
    assert!(
        run_expected(
            &mut src,
            &mut Sink::default(),
            &request("https://api.example/file"),
            8,
            Some(9)
        )
        .is_err()
    );
    assert!(!src.called);
}

#[test]
fn content_addressing_keeps_distinct_versions_and_rejects_unsafe_prefixes() {
    let mut paths = Vec::new();
    for data in [
        b"first".as_slice(),
        b"second".as_slice(),
        b"first".as_slice(),
    ] {
        let mut sink = Sink::default();
        let receipt = transfer_binary_content_addressed(
            &mut source(data, 200),
            &mut sink,
            &request("https://api.example/file"),
            "bucket",
            "attachments/42",
            &["https://api.example"],
            "https://api.example",
            16,
            Some(data.len() as u64),
            Duration::from_secs(10),
        )
        .unwrap();
        assert_eq!(
            receipt.path,
            format!("attachments/42/{}", hex::encode(Sha256::digest(data)))
        );
        assert_eq!(receipt.path, sink.object);
        assert_eq!(sink.verified, [11]);
        paths.push(receipt.path);
    }
    assert_ne!(paths[0], paths[1]);
    assert_eq!(paths[0], paths[2]);
    for prefix in [
        "",
        "/attachments",
        "attachments/../x",
        "attachments//x",
        "attachments/",
        "https://api.example/x",
    ] {
        let mut src = source(b"data", 200);
        assert!(
            transfer_binary_content_addressed(
                &mut src,
                &mut Sink::default(),
                &request("https://api.example/file"),
                "bucket",
                prefix,
                &["https://api.example"],
                "https://api.example",
                16,
                None,
                Duration::from_secs(10),
            )
            .is_err()
        );
        assert!(!src.called);
    }
}

#[test]
fn duplicate_case_insensitive_lengths_are_rejected_before_upload() {
    let mut src = source(b"abc", 200);
    src.headers.insert("content-length".into(), "3".into());
    src.headers.insert("Content-Length".into(), "3".into());
    let mut sink = Sink::default();
    assert!(run(&mut src, &mut sink, &request("https://api.example/file"), 8).is_err());
    assert_eq!(sink.creates, 0);
    assert_eq!(sink.checks, 0);
}

#[test]
fn read_failure_does_not_include_sensitive_source_details() {
    let mut src = source(b"", 200);
    src.read_failure = true;
    let mut req = request("https://api.example/url-canary?secret=token-canary");
    req.headers
        .insert("authorization".into(), "token-canary".into());
    let mut sink = Sink::default();
    let error = run(&mut src, &mut sink, &req, 8).unwrap_err();
    for rendered in [format!("{error}"), format!("{error:?}")] {
        assert!(!rendered.contains("url-canary"));
        assert!(!rendered.contains("token-canary"));
    }
    assert_eq!(sink.creates, 0);
}

#[test]
fn spool_has_no_directory_entry_and_is_private_while_open() {
    use std::os::unix::fs::MetadataExt;
    let mut spool = anonymous_spool().unwrap();
    let metadata = spool.metadata().unwrap();
    assert_eq!(metadata.nlink(), 0);
    assert_eq!(metadata.mode() & 0o077, 0);
    spool.write_all(b"private").unwrap();
    spool.seek(SeekFrom::Start(0)).unwrap();
    let mut read = Vec::new();
    spool.read_to_end(&mut read).unwrap();
    assert_eq!(read, b"private");
}
