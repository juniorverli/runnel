use super::*;

#[test]
fn bigquery_token_debug_is_redacted_and_zero_deadline_is_offline() {
    let token = GoogleAccessToken("token-canary".into());
    assert_eq!(token.expose_to_authorization_header(), "token-canary");
    assert!(!format!("{token:?}").contains("token-canary"));
    assert!(BigQueryAccessToken::from_value("test-token").is_ok());
    assert!(matches!(
        BigQueryAccessToken::from_value("invalid\r\nheader"),
        Err(BigQueryAuthError::Credentials)
    ));
    assert!(matches!(
        GoogleAdcTokenProvider::default().access_token(Duration::ZERO),
        Err(BigQueryAuthError::Deadline)
    ));
}
