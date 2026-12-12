//! `extra_ca_file`: a server whose certificate a private CA signed. The client rejects it until
//! the CA's PEM bundle is added as an extra trust root, and adding the root never turns any
//! other check off. Every key and certificate is made here by rcgen.
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use runnel_core::execution::{ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse};
use runnel_http::{ClientSettings, EgressPolicy, HttpsClient};
use rustls::{ServerConfig, ServerConnection, StreamOwned, pki_types::PrivatePkcs8KeyDer};
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::Arc,
    thread,
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(15);

struct Ca {
    cert: rcgen::Certificate,
    key: KeyPair,
    params: CertificateParams,
}

impl Ca {
    fn new(name: &str) -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name.push(DnType::CommonName, name);
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        Self { cert, key, params }
    }

    fn pem(&self) -> String {
        self.cert.pem()
    }
}

/// Serves one TLS connection on loopback with a certificate `ca` issued for `names`.
fn serve(ca: &Ca, names: Vec<String>) -> (String, thread::JoinHandle<()>) {
    let key = KeyPair::generate().unwrap();
    let issuer = Issuer::from_params(&ca.params, &ca.key);
    let cert = CertificateParams::new(names)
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
    let url = format!(
        "https://127.0.0.1:{}/records",
        listener.local_addr().unwrap().port()
    );
    let handle = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut tls = StreamOwned::new(ServerConnection::new(config).unwrap(), socket);
        let mut head = Vec::new();
        let mut byte = [0];
        while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
            if tls.read_exact(&mut byte).is_err() {
                return;
            }
            head.push(byte[0]);
        }
        let _ =
            tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        let _ = tls.flush();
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

/// A client with the platform's roots, and `extra` added when given. Loopback needs the
/// permissive policy; nothing else in the settings differs between the two clients.
fn client(extra: Option<&Ca>) -> HttpsClient {
    let mut settings = ClientSettings::new(EgressPolicy::permissive());
    if let Some(ca) = extra {
        settings = settings.extra_ca_pem(ca.pem().as_bytes()).unwrap();
    }
    HttpsClient::with_settings(settings).unwrap()
}

#[test]
fn a_server_certified_by_a_private_ca_fails_without_extra_ca_file_and_passes_with_it() {
    let ca = Ca::new("runnel private test ca");
    let (url, server) = serve(&ca, vec!["127.0.0.1".into()]);
    let error = send(&mut client(None), &url)
        .err()
        .expect("an unknown issuer");
    server.join().unwrap();
    assert_eq!(error, ExecutionError::HttpCertificate);

    let (url, server) = serve(&ca, vec!["127.0.0.1".into()]);
    let response = send(&mut client(Some(&ca)), &url).expect("the private CA is trusted");
    server.join().unwrap();
    assert_eq!(
        (response.status, response.body.as_slice()),
        (200, &b"{}"[..])
    );
}

#[test]
fn an_extra_root_adds_trust_and_never_disables_verification() {
    let ca = Ca::new("runnel private test ca");
    let other_ca = Ca::new("a different private ca");
    // A certificate for another host name, from the trusted CA: the host name is still checked.
    let (url, server) = serve(&ca, vec!["other.example.invalid".into()]);
    assert_eq!(
        send(&mut client(Some(&ca)), &url).err(),
        Some(ExecutionError::HttpCertificate)
    );
    server.join().unwrap();
    // A certificate from a CA that is not in the bundle: still an unknown issuer.
    let (url, server) = serve(&other_ca, vec!["127.0.0.1".into()]);
    assert_eq!(
        send(&mut client(Some(&ca)), &url).err(),
        Some(ExecutionError::HttpCertificate)
    );
    server.join().unwrap();
}

#[test]
fn a_bundle_with_several_certificates_trusts_each_of_them() {
    let first = Ca::new("first private ca");
    let second = Ca::new("second private ca");
    let bundle = format!("{}\n{}", first.pem(), second.pem());
    for ca in [&first, &second] {
        let (url, server) = serve(ca, vec!["127.0.0.1".into()]);
        let settings = ClientSettings::new(EgressPolicy::permissive())
            .extra_ca_pem(bundle.as_bytes())
            .unwrap();
        let mut client = HttpsClient::with_settings(settings).unwrap();
        assert_eq!(send(&mut client, &url).unwrap().status, 200);
        server.join().unwrap();
    }
}

#[test]
fn a_file_that_is_not_a_certificate_bundle_is_refused_when_the_client_is_built() {
    let key = KeyPair::generate().unwrap().serialize_pem();
    for bad in ["", "not a pem at all", &key] {
        let error = ClientSettings::new(EgressPolicy::permissive())
            .extra_ca_pem(bad.as_bytes())
            .expect_err("no certificate in the buffer");
        assert_eq!(error, ExecutionError::Configuration);
        let text = format!("{error:?} {error}");
        assert!(
            !text.contains("PRIVATE KEY") && !text.contains("BEGIN"),
            "{text}"
        );
    }
}
