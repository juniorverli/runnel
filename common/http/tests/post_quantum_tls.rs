//! The hardened client lists the hybrid post-quantum key exchange before the classical groups. A
//! local TLS 1.3 server built with rustls reports which key-exchange group the handshake settled
//! on (`ServerConnection::negotiated_key_exchange_group`, rustls 0.23.46).
//!
//! A rustls server picks the first group of the client's `supported_groups` list that it supports
//! (`server/hs.rs`), not the first group of its own list. So one server lists the classical groups
//! first and the hybrid group last: it can only land on the hybrid group when the client lists the
//! hybrid group before X25519 and secp256r1. A second server is limited to classical groups, which
//! the client must still reach.
//!
//! This proves the behaviour of the client `runnel-http` builds in this test build. It does not
//! prove that the explicit `prefer-post-quantum` entry of the root `Cargo.toml` is what turns it
//! on: this crate's rustls also gets the feature through its default features, so the test passes
//! without the entry. `dev/scripts/check-features.sh` and the architecture test guard the entry.
//! It covers no other client (the Google SDK clients and the PostgreSQL client are not exercised).
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use runnel_core::execution::{HttpMethod, HttpPort, HttpRequest};
use runnel_http::{ClientSettings, EgressPolicy, HttpsClient};
use rustls::{
    NamedGroup, ServerConfig, ServerConnection, StreamOwned,
    crypto::{CryptoProvider, aws_lc_rs},
    pki_types::PrivatePkcs8KeyDer,
};
use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::Arc,
    thread,
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(15);

/// Serves one TLS 1.3 connection on loopback with the key-exchange groups `groups`, in that order,
/// and returns the URL and a handle that yields the group the handshake negotiated.
fn serve(
    groups: Vec<&'static dyn rustls::crypto::SupportedKxGroup>,
) -> (String, String, thread::JoinHandle<Option<NamedGroup>>) {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, "runnel post-quantum test ca");
    let ca_key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::from_params(&params, &ca_key);
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    let provider = CryptoProvider {
        kx_groups: groups,
        ..aws_lc_rs::default_provider()
    };
    let config = Arc::new(
        ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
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
                return None;
            }
            head.push(byte[0]);
        }
        let group = tls.conn.negotiated_key_exchange_group().map(|g| g.name());
        let _ =
            tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        let _ = tls.flush();
        group
    });
    (url, ca.pem(), handle)
}

fn handshake(
    groups: Vec<&'static dyn rustls::crypto::SupportedKxGroup>,
) -> (u16, Option<NamedGroup>) {
    let (url, ca_pem, server) = serve(groups);
    let settings = ClientSettings::new(EgressPolicy::permissive())
        .extra_ca_pem(ca_pem.as_bytes())
        .unwrap();
    let mut client = HttpsClient::with_settings(settings).unwrap();
    let request = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    let response = client
        .send(&request, 64, TIMEOUT)
        .expect("the handshake succeeds");
    (response.status, server.join().unwrap())
}

#[test]
fn the_client_negotiates_the_hybrid_group_with_a_server_that_supports_it() {
    // The server lists the hybrid group last, but chooses by the client's order, so the hybrid
    // group is negotiated only when the client lists it first.
    let (status, group) = handshake(vec![
        aws_lc_rs::kx_group::X25519,
        aws_lc_rs::kx_group::SECP256R1,
        aws_lc_rs::kx_group::X25519MLKEM768,
    ]);
    assert_eq!(status, 200);
    assert_eq!(group, Some(NamedGroup::X25519MLKEM768));
}

#[test]
fn the_handshake_still_succeeds_against_a_server_limited_to_classical_groups() {
    let (status, group) = handshake(vec![
        aws_lc_rs::kx_group::X25519,
        aws_lc_rs::kx_group::SECP256R1,
    ]);
    assert_eq!(status, 200);
    assert!(
        matches!(group, Some(NamedGroup::X25519 | NamedGroup::secp256r1)),
        "negotiated {group:?}"
    );
}
