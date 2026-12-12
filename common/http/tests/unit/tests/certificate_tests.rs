//! A certificate the client does not accept (matrix row H48): an unknown issuer, an expired
//! certificate and a wrong host name. Each is a handshake failure the core must not retry.
use super::transport_fault_tests::get;
use super::*;
use rcgen::{CertificateParams, KeyPair, date_time_ymd};

/// A server that presents `served` while the client trusts `trusted`, for a request to `localhost`.
fn certificate_fixture(
    served: (&rcgen::Certificate, &KeyPair),
    trusted: &rcgen::Certificate,
) -> (HttpsClient, String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let client = HttpsClient {
        policies: Arc::new(
            client_policy::ClientPolicies::with_resolution(
                reqwest::Certificate::from_der(trusted.der()).unwrap(),
                "localhost".into(),
                address,
            )
            .unwrap(),
        ),
    };
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(served.1.serialize_der());
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![served.0.der().clone()], key.into())
    .unwrap();
    let server = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let mut tls = rustls::StreamOwned::new(
            rustls::ServerConnection::new(Arc::new(config)).unwrap(),
            socket,
        );
        // The client abandons the handshake; this read only drives it until then.
        let _ = tls.read(&mut [0; 1]);
    });
    (
        client,
        format!("https://localhost:{}/records", address.port()),
        server,
    )
}

/// A calendar date: year, month, day.
type Date = (i32, u8, u8);

fn certificate(names: &[&str], valid: Option<(Date, Date)>) -> (rcgen::Certificate, KeyPair) {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
    )
    .unwrap();
    if let Some(((y1, m1, d1), (y2, m2, d2))) = valid {
        params.not_before = date_time_ymd(y1, m1, d1);
        params.not_after = date_time_ymd(y2, m2, d2);
    }
    (params.self_signed(&key).unwrap(), key)
}

/// D-03: a certificate the client does not accept cannot recover by waiting, so it is its own
/// error and the core does not retry it.
#[test]
fn h48_a_certificate_the_client_rejects_is_not_a_retryable_transport_failure() {
    let _serial = serial();
    let (trusted, _) = certificate(&["localhost"], None);
    let (unknown_issuer, unknown_key) = certificate(&["localhost"], None);
    let (expired, expired_key) = certificate(&["localhost"], Some(((2000, 1, 1), (2001, 1, 1))));
    let (wrong_name, wrong_key) = certificate(&["other.example.invalid"], None);
    for (case, served, key, trusted) in [
        ("unknown issuer", &unknown_issuer, &unknown_key, &trusted),
        ("expired", &expired, &expired_key, &expired),
        ("wrong host name", &wrong_name, &wrong_key, &wrong_name),
    ] {
        let (mut client, url, server) = certificate_fixture((served, key), trusted);
        let error = client
            .send(&get(url), 64, Duration::from_secs(15))
            .err()
            .expect("the handshake fails");
        server.join().unwrap();
        assert_eq!(
            error.to_string(),
            "RNL-EXECUTION-HTTP-CERTIFICATE",
            "{case}"
        );
    }
}
