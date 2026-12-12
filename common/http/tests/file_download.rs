//! The raw-file download engine against a real HTTPS client and a loopback HTTPS server: every
//! status class, a redirect chain, a truncated body, a stall and an oversize file, with an
//! in-memory sink. Every key and certificate is made here by rcgen.
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use runnel_core::attachments::SensitiveUrl;
use runnel_core::execution::HttpPort;
use runnel_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileFetchPolicy, FileFetchTimeouts, FileObject,
    FileReason, FileRequest, FileSink, FileSinkError, OriginPolicy, fetch_file,
};
use runnel_core::mapping::file_columns::FileStatus;
use runnel_http::{ClientSettings, EgressPolicy, HttpsClient};
use rustls::{ServerConfig, ServerConnection, StreamOwned, pki_types::PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::TcpListener,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

const CANARY: &str = "canary-77c1";
const BODY: &[u8] = &[42; 3000];

#[derive(Default)]
struct MemorySink {
    objects: BTreeMap<String, Vec<u8>>,
}

impl FileSink for MemorySink {
    fn existing(&mut self, _: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        Ok(None)
    }
    fn adopt(&mut self, _: &ExistingFile, _: u64) -> Result<FileObject, FileSinkError> {
        unreachable!()
    }
    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 4096];
        loop {
            match source.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => bytes.extend_from_slice(&chunk[..n]),
                Err(_) => return Err(FileSinkError::Source),
            }
        }
        self.objects.insert(request.name.to_owned(), bytes);
        Ok(CreatedFile {
            path: format!("mem://{}", request.name),
            generation: None,
        })
    }
    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        Ok(FileObject {
            path: created.path.clone(),
            generation: None,
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }
}

type RequestLog = Arc<Mutex<Vec<(String, Option<String>)>>>;

struct Server {
    port: u16,
    /// Path and `authorization` header of every request.
    log: RequestLog,
    ca_pem: String,
}

fn serve() -> Server {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "files test ca");
    let ca_key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::from_params(&params, &ca_key);
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".into(), "localhost".into()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    let config = Arc::new(
        ServerConfig::builder_with_provider(
            Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        )
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let log = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&log);
    thread::spawn(move || {
        for socket in listener.incoming().flatten() {
            let config = Arc::clone(&config);
            let log = Arc::clone(&seen);
            thread::spawn(move || {
                let _ = answer(socket, config, port, &log);
            });
        }
    });
    Server {
        port,
        log,
        ca_pem: ca.pem(),
    }
}

fn answer(
    socket: std::net::TcpStream,
    config: Arc<ServerConfig>,
    port: u16,
    log: &Mutex<Vec<(String, Option<String>)>>,
) -> std::io::Result<()> {
    socket.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut tls = StreamOwned::new(ServerConnection::new(config).unwrap(), socket);
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
        tls.read_exact(&mut byte)?;
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let path = head.split(' ').nth(1).unwrap_or("/").to_owned();
    let auth = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("authorization")
            .then(|| value.trim().to_owned())
    });
    log.lock().unwrap().push((path.clone(), auth));
    let base = path.split('?').next().unwrap();
    let plain = |status: &str, extra: &str| {
        format!("HTTP/1.1 {status}\r\n{extra}Content-Length: 4\r\nConnection: close\r\n\r\nnope")
    };
    let ogg = "Content-Type: audio/ogg\r\n";
    match base {
        "/ok" => {
            let head = format!(
                "HTTP/1.1 200 OK\r\n{ogg}Content-Length: {}\r\nConnection: close\r\n\r\n",
                BODY.len()
            );
            tls.write_all(head.as_bytes())?;
            tls.write_all(BODY)?;
        }
        "/hop1" => tls.write_all(
            plain(
                "302 Found",
                &format!("Location: https://127.0.0.1:{port}/hop2\r\n"),
            )
            .as_bytes(),
        )?,
        "/hop2" => tls.write_all(plain("302 Found", "Location: /ok\r\n").as_bytes())?,
        "/cross" => tls.write_all(
            plain(
                "302 Found",
                &format!("Location: https://localhost:{port}/ok\r\n"),
            )
            .as_bytes(),
        )?,
        "/stranger" => tls.write_all(
            plain(
                "302 Found",
                &format!("Location: https://other.example.net:{port}/ok\r\n"),
            )
            .as_bytes(),
        )?,
        "/401" => tls.write_all(plain("401 Unauthorized", "").as_bytes())?,
        "/403" => tls.write_all(plain("403 Forbidden", "").as_bytes())?,
        "/404" => tls.write_all(plain("404 Not Found", "").as_bytes())?,
        "/410" => tls.write_all(plain("410 Gone", "").as_bytes())?,
        "/429" => tls.write_all(plain("429 Too Many Requests", "Retry-After: 0\r\n").as_bytes())?,
        "/500" => tls.write_all(plain("500 Internal Server Error", "").as_bytes())?,
        "/html" => tls.write_all(plain("200 OK", "Content-Type: text/html\r\n").as_bytes())?,
        "/trunc" => {
            let head = format!(
                "HTTP/1.1 200 OK\r\n{ogg}Content-Length: 3000\r\nConnection: close\r\n\r\n"
            );
            tls.write_all(head.as_bytes())?;
            tls.write_all(&BODY[..1000])?;
        }
        "/stall" => {
            let head = format!(
                "HTTP/1.1 200 OK\r\n{ogg}Content-Length: 3000\r\nConnection: close\r\n\r\n"
            );
            tls.write_all(head.as_bytes())?;
            tls.write_all(&BODY[..100])?;
            tls.flush()?;
            thread::sleep(Duration::from_secs(8));
        }
        "/big" => {
            let head = format!(
                "HTTP/1.1 200 OK\r\n{ogg}Content-Length: 200000\r\nConnection: close\r\n\r\n"
            );
            tls.write_all(head.as_bytes())?;
        }
        "/bigstream" => {
            let head = format!("HTTP/1.1 200 OK\r\n{ogg}Connection: close\r\n\r\n");
            tls.write_all(head.as_bytes())?;
            for _ in 0..40 {
                tls.write_all(&[1; 4096])?;
            }
        }
        _ => tls.write_all(plain("404 Not Found", "").as_bytes())?,
    }
    tls.flush()?;
    tls.conn.send_close_notify();
    let _ = tls.flush();
    Ok(())
}

struct Fixture {
    server: Server,
    client: HttpsClient,
    policy: FileFetchPolicy,
}

fn fixture() -> Fixture {
    let server = serve();
    let settings = ClientSettings::new(EgressPolicy::permissive())
        .extra_ca_pem(server.ca_pem.as_bytes())
        .unwrap();
    let client = HttpsClient::with_settings(settings).unwrap();
    let port = server.port;
    let mut policy = FileFetchPolicy::new(
        OriginPolicy::new(&[
            format!("https://127.0.0.1:{port}"),
            format!("https://localhost:{port}"),
        ])
        .unwrap(),
        vec!["audio/ogg".into()],
        100_000,
        FileFetchTimeouts {
            first_byte: Duration::from_secs(5),
            idle: Duration::from_secs(1),
            file: Duration::from_secs(20),
        },
    );
    policy.retry_delay = Duration::ZERO;
    Fixture {
        server,
        client,
        policy,
    }
}

impl Fixture {
    fn request(&self, path: &str) -> FileRequest {
        FileRequest {
            name: "stream/file.opus".into(),
            url: Some(SensitiveUrl::new(format!(
                "https://127.0.0.1:{}{path}?token={CANARY}",
                self.server.port
            ))),
            headers: BTreeMap::new(),
            credential_origin: None,
        }
    }

    fn fetch(
        &mut self,
        request: &FileRequest,
    ) -> (runnel_core::file_download::FileOutcome, MemorySink) {
        let mut sink = MemorySink::default();
        let outcome = fetch_file(&mut self.client, &mut sink, &self.policy, request, None).unwrap();
        (outcome, sink)
    }

    fn requests(&self, path: &str) -> usize {
        self.server
            .log
            .lock()
            .unwrap()
            .iter()
            .filter(|(seen, _)| seen.split('?').next() == Some(path))
            .count()
    }
}

fn pair(outcome: &runnel_core::file_download::FileOutcome) -> (FileStatus, Option<FileReason>) {
    (outcome.status, outcome.reason)
}

#[test]
fn a_200_lands_the_bytes_with_the_digest() {
    let mut f = fixture();
    assert!(f.client.streams_bodies());
    let request = f.request("/ok");
    let (outcome, sink) = f.fetch(&request);
    assert_eq!(pair(&outcome), (FileStatus::Stored, None));
    let object = outcome.object.unwrap();
    assert_eq!(object.bytes, BODY.len() as u64);
    assert_eq!(object.sha256, hex::encode(Sha256::digest(BODY)));
    assert_eq!(sink.objects["stream/file.opus"], BODY);
}

#[test]
fn a_302_chain_is_followed_hop_by_hop() {
    let mut f = fixture();
    let request = f.request("/hop1");
    let (outcome, _) = f.fetch(&request);
    assert_eq!(outcome.status, FileStatus::Stored);
    for path in ["/hop1", "/hop2", "/ok"] {
        assert_eq!(f.requests(path), 1, "{path}");
    }
}

#[test]
fn credentials_stay_on_their_origin_and_a_stranger_is_never_called() {
    let mut f = fixture();
    let port = f.server.port;
    let mut request = f.request("/cross");
    request
        .headers
        .insert("authorization".into(), format!("Bearer {CANARY}"));
    request.credential_origin = Some(format!("https://127.0.0.1:{port}"));
    let (outcome, _) = f.fetch(&request);
    assert_eq!(outcome.status, FileStatus::Stored);
    {
        let log = f.server.log.lock().unwrap();
        assert!(log[0].1.is_some(), "sent to the credential origin");
        assert!(log[1].0.starts_with("/ok"));
        assert!(log[1].1.is_none(), "dropped after the redirect");
    }
    let request = f.request("/stranger");
    let (outcome, _) = f.fetch(&request);
    assert_eq!(
        pair(&outcome),
        (FileStatus::Skipped, Some(FileReason::OriginRefused))
    );
}

#[test]
fn statuses_classify_and_only_retryable_ones_are_retried() {
    let mut f = fixture();
    for (path, expected, calls) in [
        ("/401", (FileStatus::AuthFailed, FileReason::Credentials), 1),
        ("/403", (FileStatus::Expired, FileReason::Signature), 1),
        ("/404", (FileStatus::Missing, FileReason::NotFound), 1),
        ("/410", (FileStatus::Missing, FileReason::NotFound), 1),
        ("/429", (FileStatus::Failed, FileReason::RateLimited), 3),
        ("/500", (FileStatus::Failed, FileReason::Http5xx), 3),
        ("/html", (FileStatus::Skipped, FileReason::ContentType), 1),
    ] {
        let request = f.request(path);
        let (outcome, sink) = f.fetch(&request);
        assert_eq!(pair(&outcome), (expected.0, Some(expected.1)), "{path}");
        assert_eq!(f.requests(path), calls, "{path}");
        assert!(sink.objects.is_empty(), "{path}");
    }
}

#[test]
fn a_credentialed_403_is_an_auth_failure() {
    let mut f = fixture();
    let mut request = f.request("/403");
    request
        .headers
        .insert("authorization".into(), "Bearer x".into());
    request.credential_origin = Some(format!("https://127.0.0.1:{}", f.server.port));
    let (outcome, _) = f.fetch(&request);
    assert_eq!(
        pair(&outcome),
        (FileStatus::AuthFailed, Some(FileReason::Credentials))
    );
}

#[test]
fn a_truncated_body_makes_no_object() {
    let mut f = fixture();
    let request = f.request("/trunc");
    let (outcome, sink) = f.fetch(&request);
    assert_eq!(
        pair(&outcome),
        (FileStatus::Failed, Some(FileReason::Truncated))
    );
    assert_eq!(f.requests("/trunc"), 3);
    assert!(sink.objects.is_empty());
}

#[test]
fn a_stalled_body_times_out_on_the_idle_timeout() {
    let mut f = fixture();
    f.policy.retries = 0;
    let started = Instant::now();
    let request = f.request("/stall");
    let (outcome, sink) = f.fetch(&request);
    assert_eq!(
        pair(&outcome),
        (FileStatus::Failed, Some(FileReason::Timeout))
    );
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "{:?}",
        started.elapsed()
    );
    assert!(sink.objects.is_empty());
}

#[test]
fn an_oversize_file_is_skipped_by_header_and_by_stream() {
    let mut f = fixture();
    f.policy.max_file_bytes = 100_000;
    for path in ["/big", "/bigstream"] {
        let request = f.request(path);
        let (outcome, sink) = f.fetch(&request);
        assert_eq!(
            pair(&outcome),
            (FileStatus::Skipped, Some(FileReason::TooLarge)),
            "{path}"
        );
        assert_eq!(f.requests(path), 1);
        assert!(sink.objects.is_empty());
    }
    f.policy.max_file_bytes = 1000;
    let request = f.request("/ok");
    let (outcome, _) = f.fetch(&request);
    assert_eq!(
        outcome.reason,
        Some(FileReason::TooLarge),
        "3000 bytes against 1000"
    );
}

#[test]
fn the_url_canary_reaches_no_output() {
    let mut f = fixture();
    let mut seen = String::new();
    for path in ["/ok", "/404", "/trunc", "/hop1", "/stranger"] {
        let mut request = f.request(path);
        request
            .headers
            .insert("authorization".into(), format!("Bearer {CANARY}"));
        request.credential_origin = Some(format!("https://127.0.0.1:{}", f.server.port));
        seen.push_str(&format!("{request:?}"));
        let (outcome, _) = f.fetch(&request);
        seen.push_str(&format!("{outcome:?}"));
    }
    assert!(!seen.contains(CANARY), "{seen}");
    assert!(!seen.contains("127.0.0.1"), "{seen}");
}
