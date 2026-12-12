use super::*;
use std::io::ErrorKind;
use std::net::TcpListener;

#[test]
fn loopback_builds_clients_without_network_access() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback listener");
    listener
        .set_nonblocking(true)
        .expect("listener is nonblocking");
    let port = listener.local_addr().expect("listener address").port();
    let endpoint = format!("http://127.0.0.1:{port}");
    let built = GoogleStorageClient::loopback(&endpoint);
    assert!(built.is_ok(), "the loopback client builds");
    match listener.accept() {
        Err(error) if error.kind() == ErrorKind::WouldBlock => {}
        other => panic!("building the client connected to the endpoint: {other:?}"),
    }
}
