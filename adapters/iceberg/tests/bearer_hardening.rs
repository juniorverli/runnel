//! The clients that send `Authorization: Bearer` tokens refuse plain HTTP before any connection.
//! A loopback listener that is never accepted from proves that no bytes left the process.

use std::{io::ErrorKind, net::TcpListener, time::Duration};

/// Asserts that no connection reached the listener, and that none is pending.
fn assert_no_connection(listener: &TcpListener) {
    match listener.accept() {
        Err(error) => assert_eq!(
            error.kind(),
            ErrorKind::WouldBlock,
            "unexpected accept error"
        ),
        Ok((_, peer)) => panic!("a connection reached the listener from {peer}"),
    }
}

fn plain_http_listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!(
        "http://127.0.0.1:{}/",
        listener.local_addr().unwrap().port()
    );
    (listener, url)
}

#[cfg(feature = "biglake")]
#[test]
fn catalog_bearer_client_refuses_plain_http_without_connecting() {
    use runnel_iceberg::CatalogError;
    use runnel_iceberg::biglake::{CatalogHttpPort, CatalogMethod, ReqwestCatalogHttp};
    use runnel_iceberg::rest::BearerToken;

    let (listener, url) = plain_http_listener();
    let token = BearerToken::new("t").unwrap();
    let result = ReqwestCatalogHttp::default().send(
        CatalogMethod::Get,
        &url,
        Some(&token),
        None,
        "application/json",
        Duration::from_secs(2),
    );
    assert!(matches!(result, Err(CatalogError::Transport)));
    assert_no_connection(&listener);
}
