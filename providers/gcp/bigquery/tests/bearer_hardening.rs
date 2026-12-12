//! The BigQuery client that sends `Authorization: Bearer` tokens refuses plain HTTP before any connection.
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

#[test]
fn bigquery_bearer_client_refuses_plain_http_without_connecting() {
    use runnel_bigquery::{
        BigQueryApiError, BigQueryHttpMethod, BigQueryHttpPort, ReqwestBigQueryHttp,
    };
    use runnel_gcp_auth::BigQueryAccessToken;

    let (listener, url) = plain_http_listener();
    let token = BigQueryAccessToken::from_value("t").unwrap();
    let result = ReqwestBigQueryHttp::default().send(
        BigQueryHttpMethod::Get,
        &url,
        &token,
        None,
        Duration::from_secs(2),
    );
    assert!(matches!(result, Err(BigQueryApiError::Transport)));
    assert_no_connection(&listener);
}
