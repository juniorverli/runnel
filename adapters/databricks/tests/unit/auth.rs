//! The bearer-token source: a personal access token is used as given, and an OAuth client
//! credential is exchanged once and then reused until it nears expiry.

use std::time::Duration;

use reqwest::blocking::Client;

use crate::auth::Auth;
use crate::sql_api::SqlError;

use super::loopback::serve;

const TOKEN: &str = r#"{"access_token":"token-1","expires_in":3600,"token_type":"Bearer"}"#;

fn oauth() -> Auth {
    Auth::OAuth {
        id: "client-id".into(),
        secret: "client-secret".into(),
        token: None,
    }
}

#[test]
fn a_personal_access_token_is_used_without_an_exchange() {
    let host = url::Url::parse("https://workspace.example.test/").expect("the host parses");
    let mut auth = Auth::Pat("pat-value".into());
    let bearer = auth
        .bearer(&Client::new(), &host, Duration::from_secs(5))
        .expect("the token is held");
    assert_eq!(bearer, "pat-value");
}

#[test]
fn an_oauth_token_is_exchanged_once_and_then_reused() {
    let (base, server) = serve(vec![(200, TOKEN.to_owned())]);
    let client = Client::new();
    let mut auth = oauth();
    let first = auth
        .bearer(&client, &base, Duration::from_secs(5))
        .expect("the exchange succeeds")
        .to_owned();
    let second = auth
        .bearer(&client, &base, Duration::from_secs(5))
        .expect("the held token is reused")
        .to_owned();
    assert_eq!(first, "token-1");
    assert_eq!(second, "token-1");

    let seen = server.join().expect("the server thread ends");
    assert_eq!(seen.len(), 1, "the second call must not exchange again");
    assert_eq!(seen[0].method, "POST");
    assert_eq!(seen[0].url, "/oidc/v1/token");
    assert!(
        seen[0]
            .authorization
            .as_deref()
            .is_some_and(|value| value.starts_with("Basic "))
    );
    assert!(seen[0].body.contains("grant_type=client_credentials"));
    assert!(seen[0].body.contains("scope=all-apis"));
}

#[test]
fn a_refused_exchange_is_an_authentication_error() {
    let (base, server) = serve(vec![(401, r#"{"error":"invalid_client"}"#.to_owned())]);
    let mut auth = oauth();
    let refused = auth.bearer(&Client::new(), &base, Duration::from_secs(5));
    assert!(matches!(refused, Err(SqlError::Authentication)));
    let seen = server.join().expect("the server thread ends");
    assert_eq!(seen.len(), 1);
}
