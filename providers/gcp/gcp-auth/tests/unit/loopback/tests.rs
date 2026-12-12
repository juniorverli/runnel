use super::*;

#[test]
fn loopback_endpoint_accepts_literal_loopback_and_localhost() {
    for (text, expected) in [
        ("http://127.0.0.1:8080", "http://127.0.0.1:8080"),
        ("http://127.0.0.1:8080/", "http://127.0.0.1:8080"),
        ("http://127.0.0.2:8080", "http://127.0.0.2:8080"),
        ("http://[::1]:9000", "http://[::1]:9000"),
        ("http://localhost:4443", "http://localhost:4443"),
    ] {
        assert_eq!(loopback_endpoint(text).as_deref(), Some(expected), "{text}");
    }
}

#[test]
fn loopback_endpoint_refuses_everything_else() {
    for text in [
        "https://127.0.0.1:8080",
        "http://10.0.0.5:8080",
        "http://127.0.0.1",
        "http://user@127.0.0.1:1",
        "http://user:secret@127.0.0.1:1",
        "http://127.0.0.1:8080/x",
        "http://127.0.0.1:8080/?a=b",
        "http://127.0.0.1:8080/#frag",
        "http://0.0.0.0:80",
        "http://localhost.evil.test:80",
        "http://localhost.:4443",
        "http://127.0.0.1.nip.io:80",
        "http://127.0.0.1:0",
        "http://127.0.0.1:80",
        "",
        "http:\\\\127.0.0.1:8080",
        "http://127.0.0.1:8080\\x",
        "http://127.0.0.1:8080\n",
        "http://127.0.0.1:8080\r\n",
        " http://127.0.0.1:8080",
    ] {
        assert_eq!(loopback_endpoint(text), None, "{text:?} must be refused");
    }
}
