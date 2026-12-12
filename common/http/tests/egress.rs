//! The egress policy refuses private, link-local, metadata and local-name destinations unless the
//! operator names the host. A refusal happens before any socket is opened. Offline only: the
//! fixtures are loopback listeners and the names are never resolved by the network.
use runnel_core::execution::{ExecutionError, HttpMethod, HttpPort, HttpRequest};
use runnel_http::{EgressPolicy, EgressRefused, HttpsClient, RefusalReason, classify_address};
use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr, TcpListener},
    time::{Duration, Instant},
};

fn get(url: String) -> HttpRequest {
    HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

/// A loopback port nothing listens on: bound, then released.
fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

#[test]
fn classify_address_follows_the_documented_table() {
    use RefusalReason::*;
    let cases: &[(&str, Option<RefusalReason>)] = &[
        ("10.0.0.1", Some(Private)),
        ("172.16.0.1", Some(Private)),
        ("172.31.255.255", Some(Private)),
        ("172.32.0.1", None),
        ("192.168.1.1", Some(Private)),
        ("100.64.0.1", Some(SharedAddress)),
        ("127.0.0.1", Some(Loopback)),
        ("127.1.2.3", Some(Loopback)),
        ("169.254.169.254", Some(Metadata)),
        ("169.254.170.2", Some(Metadata)),
        ("169.254.1.1", Some(LinkLocal)),
        ("0.0.0.0", Some(Unspecified)),
        ("224.0.0.1", Some(Multicast)),
        ("198.18.0.1", Some(Reserved)),
        ("255.255.255.255", Some(Reserved)),
        ("8.8.8.8", None),
        ("93.184.216.34", None),
        ("::1", Some(Loopback)),
        ("::", Some(Unspecified)),
        ("fe80::1", Some(LinkLocal)),
        ("fc00::1", Some(Private)),
        ("fd00:ec2::254", Some(Metadata)),
        ("ff02::1", Some(Multicast)),
        ("2001:db8::1", Some(Reserved)),
        ("::ffff:10.0.0.1", Some(Private)),
        ("::ffff:8.8.8.8", None),
        ("64:ff9b::7f00:1", Some(Loopback)),
        ("2606:4700:4700::1111", None),
        ("fec0::1", Some(Private)),
        ("feff::1", Some(Private)),
        ("2002:0a00:0001::1", Some(Private)),
        ("2001:0:808:808::f5ff:fffe", Some(Private)),
    ];
    for (text, expected) in cases {
        let ip: IpAddr = text.parse().unwrap();
        assert_eq!(classify_address(ip), *expected, "{text}");
    }
}

#[test]
fn six_to_four_and_teredo_addresses_follow_the_ipv4_address_they_embed() {
    use RefusalReason::*;
    let cases: &[(&str, Option<RefusalReason>)] = &[
        // 6to4: 2002:AABB:CCDD::/48 is the gateway AA.BB.CC.DD.
        ("2002:0a00:0001::1", Some(Private)),
        ("2002:c0a8:0101::1", Some(Private)),
        ("2002:7f00:0001::1", Some(Loopback)),
        ("2002:a9fe:a9fe::1", Some(Metadata)),
        ("2002:a9fe:0101::1", Some(LinkLocal)),
        ("2002:6440:0001::1", Some(SharedAddress)),
        ("2002:0000:0000::1", Some(Unspecified)),
        ("2002:0808:0808::1", None),
        ("2002:5db8:d822::1", None),
        // Teredo: server in bits 32..64, client in bits 96..128 with every bit inverted.
        // Server 8.8.8.8, client 10.0.0.1.
        ("2001:0:808:808::f5ff:fffe", Some(Private)),
        // Server 127.0.0.1, client 8.8.8.8.
        ("2001:0:7f00:1::f7f7:f7f7", Some(Loopback)),
        // Server 169.254.169.254, client 8.8.8.8.
        ("2001:0:a9fe:a9fe::f7f7:f7f7", Some(Metadata)),
        // Server 8.8.8.8, client 127.0.0.1.
        ("2001:0:808:808::80ff:fffe", Some(Loopback)),
        // Server 8.8.8.8, client 1.1.1.1: both public.
        ("2001:0:808:808::fefe:fefe", None),
        // Other 2001::/16 space is not Teredo.
        ("2001:4860:4860::8888", None),
        ("2001:1::1", None),
        ("2001:db8::1", Some(Reserved)),
        // Local-use NAT64 (RFC 8215) is refused whole, and the global NAT64 prefix is not.
        ("64:ff9b:1::1", Some(Reserved)),
        ("64:ff9b:1:ffff::8.8.8.8", Some(Reserved)),
        ("64:ff9b::808:808", None),
        ("64:ff9c::1", None),
        // Site-local fec0::/10 is private; fe80::/10 stays link-local.
        ("fec0::1", Some(Private)),
        ("fed0:1::1", Some(Private)),
        ("feff:ffff::1", Some(Private)),
        ("febf::1", Some(LinkLocal)),
    ];
    for (text, expected) in cases {
        let ip: IpAddr = text.parse().unwrap();
        assert_eq!(classify_address(ip), *expected, "{text}");
    }
}

#[test]
fn check_host_refuses_local_names_and_allows_public_names() {
    let strict = EgressPolicy::strict(Vec::<String>::new());
    for host in [
        "localhost",
        "LOCALHOST.",
        "a.localhost",
        "metadata.google.internal",
        "intranet",
    ] {
        assert!(strict.check_host(host).is_err(), "{host}");
    }
    assert_eq!(
        strict.check_host("a.localhost"),
        Err(EgressRefused(RefusalReason::LocalName))
    );
    assert_eq!(
        strict.check_host("metadata.google.internal"),
        Err(EgressRefused(RefusalReason::Metadata))
    );
    assert!(strict.check_host("example.com").is_ok());
    assert!(EgressPolicy::permissive().check_host("localhost").is_ok());

    let named = EgressPolicy::strict(["localhost".to_owned()]);
    assert!(named.check_host("localhost").is_ok());
    assert!(named.check_host("a.localhost").is_err());

    let literal = EgressPolicy::strict(["10.0.0.5".to_owned()]);
    assert!(literal.check_host("10.0.0.5").is_ok());
    assert!(literal.check_host("10.0.0.6").is_err());
}

#[test]
fn filter_resolved_refuses_the_whole_answer_when_one_address_is_private() {
    let public: SocketAddr = "8.8.8.8:443".parse().unwrap();
    let private: SocketAddr = "10.0.0.1:443".parse().unwrap();
    let strict = EgressPolicy::strict(Vec::<String>::new());
    assert_eq!(
        strict.filter_resolved("api.example.com", vec![public, private]),
        Err(EgressRefused(RefusalReason::Private))
    );
    assert_eq!(
        strict.filter_resolved("api.example.com", vec![public]),
        Ok(vec![public])
    );
    let allowed = EgressPolicy::strict(["intranet.example".to_owned()]);
    assert_eq!(
        allowed.filter_resolved("intranet.example", vec![public, private]),
        Ok(vec![public, private])
    );
}

#[test]
fn strict_client_refuses_private_targets_before_any_socket_opens() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut client = HttpsClient::with_egress(EgressPolicy::strict(Vec::<String>::new())).unwrap();
    for url in [
        format!("https://127.0.0.1:{port}/"),
        format!("https://[::1]:{port}/"),
        "https://169.254.169.254/latest/meta-data/".to_owned(),
        format!("https://localhost:{port}/"),
    ] {
        let started = Instant::now();
        let result = client.send(&get(url.clone()), 64, Duration::from_secs(5));
        assert_eq!(result.err(), Some(ExecutionError::UnsafeRequest), "{url}");
        assert!(started.elapsed() < Duration::from_secs(1), "{url}");
    }
    match listener.accept() {
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock),
        Ok((_, peer)) => panic!("a refused request reached the listener from {peer}"),
    }
}

#[test]
fn an_allowed_loopback_address_is_attempted_and_fails_on_the_closed_port() {
    let port = closed_port();
    let mut client =
        HttpsClient::with_egress(EgressPolicy::strict(["127.0.0.1".to_owned()])).unwrap();
    let result = client.send(
        &get(format!("https://127.0.0.1:{port}/")),
        64,
        Duration::from_secs(5),
    );
    assert_eq!(result.err(), Some(ExecutionError::Http));
}

#[test]
fn an_allowed_local_name_skips_the_policy_and_fails_on_the_closed_port() {
    let port = closed_port();
    let mut client =
        HttpsClient::with_egress(EgressPolicy::strict(["localhost".to_owned()])).unwrap();
    let result = client.send(
        &get(format!("https://localhost:{port}/")),
        64,
        Duration::from_secs(5),
    );
    assert_eq!(result.err(), Some(ExecutionError::Http));
}

#[test]
fn an_allowed_host_still_may_not_be_a_metadata_name_or_resolve_to_a_metadata_address() {
    let metadata_names = ["metadata.google.internal", "metadata", "instance-data"];
    for name in metadata_names {
        let allowed = EgressPolicy::strict([name.to_owned()]);
        assert_eq!(
            allowed.check_host(name),
            Err(EgressRefused(RefusalReason::Metadata)),
            "{name}"
        );
    }
    let metadata_addresses = [
        "169.254.169.254",
        "169.254.170.2",
        "fd00:ec2::254",
        "::ffff:169.254.169.254",
    ];
    for text in metadata_addresses {
        let allowed = EgressPolicy::strict([text.to_owned()]);
        assert_eq!(
            allowed.check_host(text),
            Err(EgressRefused(RefusalReason::Metadata)),
            "{text}"
        );
    }
    // A listed name that DNS points at the metadata address is refused when it resolves.
    let allowed = EgressPolicy::strict(["intranet.example".to_owned()]);
    for text in metadata_addresses {
        let ip: IpAddr = text.parse().unwrap();
        assert_eq!(
            allowed.filter_resolved("intranet.example", vec![SocketAddr::new(ip, 80)]),
            Err(EgressRefused(RefusalReason::Metadata)),
            "{text}"
        );
    }
    // The other private classes stay allowed for a listed host.
    let private: SocketAddr = "10.0.0.1:80".parse().unwrap();
    assert_eq!(
        allowed.filter_resolved("intranet.example", vec![private]),
        Ok(vec![private])
    );
}
