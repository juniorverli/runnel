//! Mutual TLS through `HttpsClient::install_client_identity`. Each fixture is a loopback rustls
//! server that requires a client certificate signed by a test CA. Every key and certificate is
//! made here by rcgen, so no file and no network is involved.
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use runnel_core::execution::{ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse};
use runnel_http::HttpsClient;
use rustls::{
    RootCertStore, ServerConfig, ServerConnection, StreamOwned, pki_types::PrivatePkcs8KeyDer,
    server::WebPkiClientVerifier,
};
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::Arc,
    thread,
    time::Duration,
};

const BODY: &[u8] = b"mutual";
const TIMEOUT: Duration = Duration::from_secs(10);
/// Planted inside a fake key body; no error or output may ever show it.
const CANARY: &str = "CANARY-KEY-BODY-7f3a91";

/// A test certificate authority. It signs the server and client certificates of one test.
struct Pki {
    ca: rcgen::Certificate,
    ca_key: KeyPair,
    ca_params: CertificateParams,
}

/// A certificate with its key, as rcgen made them.
struct Issued {
    cert: rcgen::Certificate,
    key: KeyPair,
}

impl Issued {
    /// The certificate, then its key, as one PEM buffer: the shape `install_client_identity` takes.
    fn pem(&self) -> String {
        format!("{}{}", self.cert.pem(), self.key.serialize_pem())
    }

    fn der(&self) -> Vec<u8> {
        self.cert.der().to_vec()
    }
}

impl Pki {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, "runnel test ca");
        let ca_key = KeyPair::generate().unwrap();
        let ca = params.self_signed(&ca_key).unwrap();
        Self {
            ca,
            ca_key,
            ca_params: params,
        }
    }

    /// The CA certificate, the only root the client trusts.
    fn ca_pem(&self) -> String {
        self.ca.pem()
    }

    fn issue(&self, names: Vec<String>) -> Issued {
        let key = KeyPair::generate().unwrap();
        let issuer = Issuer::from_params(&self.ca_params, &self.ca_key);
        let cert = CertificateParams::new(names)
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        Issued { cert, key }
    }
}

/// Serves `connections` TLS connections on loopback and returns the URL to request.
/// A connection that presents no certificate the CA signed fails its handshake and is recorded
/// as `None`. A completed one records the client certificate the server saw, then answers 200.
fn serve(pki: &Pki, connections: usize) -> (String, thread::JoinHandle<Vec<Option<Vec<u8>>>>) {
    let server = pki.issue(vec!["localhost".into(), "127.0.0.1".into()]);
    let mut roots = RootCertStore::empty();
    roots.add(pki.ca.der().clone()).unwrap();
    // Both builders take the provider: a build with a second rustls provider switched on by
    // another crate has no implicit one.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .unwrap();
    let config = Arc::new(
        ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![server.cert.der().clone()],
                PrivatePkcs8KeyDer::from(server.key.serialize_der()).into(),
            )
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "https://127.0.0.1:{}/records",
        listener.local_addr().unwrap().port()
    );
    let handle = thread::spawn(move || {
        (0..connections)
            .map(|_| {
                let (socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(TIMEOUT)).unwrap();
                let connection = ServerConnection::new(config.clone()).unwrap();
                let mut tls = StreamOwned::new(connection, socket);
                let mut head = Vec::new();
                let mut byte = [0];
                // Reading drives the handshake, so a refused client certificate fails here.
                while !head.ends_with(b"\r\n\r\n") {
                    if tls.read_exact(&mut byte).is_err() || head.len() > 8192 {
                        return None;
                    }
                    head.push(byte[0]);
                }
                let peer = tls
                    .conn
                    .peer_certificates()
                    .and_then(|chain| chain.first())
                    .map(|cert| cert.to_vec());
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    BODY.len()
                );
                let _ = tls.write_all(response.as_bytes());
                let _ = tls.write_all(BODY);
                let _ = tls.flush();
                peer
            })
            .collect()
    });
    (url, handle)
}

fn get(url: &str) -> HttpRequest {
    HttpRequest {
        url: url.into(),
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

fn send(client: &mut HttpsClient, url: &str) -> Result<HttpResponse, ExecutionError> {
    client.send(&get(url), 64, TIMEOUT)
}

#[test]
fn mutual_tls_presents_the_installed_identity() {
    let pki = Pki::new();
    let identity = pki.issue(vec!["runnel-test-client".into()]);
    let (url, server) = serve(&pki, 2);
    let mut client = HttpsClient::with_root_certificate_pem(pki.ca_pem().as_bytes()).unwrap();

    assert_eq!(send(&mut client, &url).err(), Some(ExecutionError::Http));

    client
        .install_client_identity(identity.pem().as_bytes())
        .unwrap();
    let response = send(&mut client, &url).unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(response.body, BODY);
    // The first connection presented nothing; the second presented the test client's certificate.
    assert_eq!(server.join().unwrap(), vec![None, Some(identity.der())]);
}

#[test]
fn bad_identity_pem_fails_without_text() {
    let pki = Pki::new();
    let identity = pki.issue(vec!["runnel-test-client".into()]);
    let cert_pem = identity.cert.pem();
    let key_pem = identity.key.serialize_pem();
    let stranger_pem = KeyPair::generate().unwrap().serialize_pem();
    let canary_key = format!("-----BEGIN PRIVATE KEY-----\n{CANARY}\n-----END PRIVATE KEY-----\n");
    let cases = [
        ("no key", cert_pem.clone()),
        // reqwest keeps only the last key it reads, so the matching key here would be accepted.
        ("two keys", format!("{cert_pem}{stranger_pem}{key_pem}")),
        ("unrelated key", format!("{cert_pem}{stranger_pem}")),
        ("garbage", "not a pem at all".to_owned()),
        ("canary key body", format!("{cert_pem}{canary_key}")),
    ];
    let mut client = HttpsClient::new().unwrap();
    for (label, pem) in cases {
        let error = client
            .install_client_identity(pem.as_bytes())
            .expect_err(label);
        assert_eq!(error, ExecutionError::Http, "{label}");
        let rendered = format!("{error:?} {error}");
        assert!(!rendered.contains(CANARY), "{label}: key text leaked");
        assert!(
            !rendered.contains("PRIVATE KEY"),
            "{label}: key text leaked"
        );
        assert!(!rendered.contains("BEGIN"), "{label}: PEM text leaked");
    }
}

#[test]
fn failed_install_keeps_the_previous_identity() {
    let pki = Pki::new();
    let identity = pki.issue(vec!["runnel-test-client".into()]);
    let stranger_pem = KeyPair::generate().unwrap().serialize_pem();
    let (url, server) = serve(&pki, 1);
    let mut client = HttpsClient::with_root_certificate_pem(pki.ca_pem().as_bytes()).unwrap();
    client
        .install_client_identity(identity.pem().as_bytes())
        .unwrap();

    // The certificate and an unrelated key: the failure comes only when reqwest builds a client.
    let mismatched = format!("{}{stranger_pem}", identity.cert.pem());
    assert_eq!(
        client.install_client_identity(mismatched.as_bytes()),
        Err(ExecutionError::Http)
    );

    let response = send(&mut client, &url).unwrap();
    assert_eq!(response.body, BODY);
    assert_eq!(server.join().unwrap(), vec![Some(identity.der())]);
}

#[test]
fn forked_worker_shares_the_identity() {
    let pki = Pki::new();
    let identity = pki.issue(vec!["runnel-test-client".into()]);
    let (url, server) = serve(&pki, 1);
    let mut client = HttpsClient::with_root_certificate_pem(pki.ca_pem().as_bytes()).unwrap();
    client
        .install_client_identity(identity.pem().as_bytes())
        .unwrap();

    let mut worker = client.fork_for_worker().expect("worker transport");
    let response = worker.send(&get(&url), 64, TIMEOUT).unwrap();
    assert_eq!(response.body, BODY);
    assert_eq!(server.join().unwrap(), vec![Some(identity.der())]);
}

#[test]
fn default_port_refuses_an_identity() {
    struct PlainPort;
    impl HttpPort for PlainPort {
        fn send(
            &mut self,
            _request: &HttpRequest,
            _max_bytes: usize,
            _timeout: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            Err(ExecutionError::Unsupported)
        }
    }
    let mut port = PlainPort;
    assert_eq!(
        port.install_client_identity(b"ignored"),
        Err(ExecutionError::Unsupported)
    );
}
