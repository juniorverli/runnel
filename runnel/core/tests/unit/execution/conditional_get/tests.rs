use super::*;

const URL: &str = "https://feeds.example/vehicles";

fn headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

fn validators(etag: Option<&str>, last_modified: Option<&str>) -> HttpValidators {
    HttpValidators {
        etag: etag.map(str::to_owned),
        last_modified: last_modified.map(str::to_owned),
        url_sha256: url_digest(URL),
    }
}

#[test]
fn validators_are_sent_as_the_two_request_headers_to_the_url_they_came_from() {
    let both = validators(Some("W/\"a\""), Some("Sun, 13 Dec 2026 04:00:00 GMT"));
    assert_eq!(
        request_headers(&both, URL),
        vec![
            (IF_NONE_MATCH, "W/\"a\"".to_owned()),
            (
                IF_MODIFIED_SINCE,
                "Sun, 13 Dec 2026 04:00:00 GMT".to_owned()
            ),
        ]
    );
    assert_eq!(
        request_headers(&validators(None, Some("x")), URL),
        vec![(IF_MODIFIED_SINCE, "x".to_owned())]
    );
    // Another URL, as a changed configuration value gives, gets none.
    assert!(request_headers(&both, "https://feeds.example/trips").is_empty());
    // A value that is not a header value is not sent.
    assert!(request_headers(&validators(Some("a\r\nb: c"), None), URL).is_empty());
}

#[test]
fn a_response_gives_validators_only_when_the_checkpoint_would_keep_them() {
    let digest = url_digest(URL);
    assert_eq!(
        from_response(
            &headers(&[("etag", " \"v1\" "), ("content-type", "x")]),
            &digest
        ),
        Some(validators(Some("\"v1\""), None))
    );
    assert_eq!(
        from_response(
            &headers(&[("last-modified", "Sun, 13 Dec 2026 04:00:00 GMT")]),
            &digest
        ),
        Some(validators(None, Some("Sun, 13 Dec 2026 04:00:00 GMT")))
    );
    assert_eq!(from_response(&headers(&[]), &digest), None);
    assert_eq!(from_response(&headers(&[("etag", "  ")]), &digest), None);
    assert_eq!(
        from_response(&headers(&[("etag", &"x".repeat(513))]), &digest),
        None
    );
    assert_eq!(
        from_response(&headers(&[("etag", "\u{e9}")]), &digest),
        None
    );
}

#[test]
fn only_a_request_that_carried_a_validator_can_be_answered_with_a_304() {
    let request = |pairs: &[(&str, &str)]| HttpRequest {
        url: URL.into(),
        method: HttpMethod::Get,
        headers: headers(pairs),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    assert!(!carries_validators(&request(&[])));
    assert!(carries_validators(&request(&[(IF_NONE_MATCH, "x")])));
    assert!(carries_validators(&request(&[(IF_MODIFIED_SINCE, "x")])));
    assert_eq!(digest_of_request(&request(&[])), url_digest(URL));
}

#[test]
fn the_streams_a_run_noted_are_taken_once_and_in_order() {
    assert!(take_not_modified().is_empty());
    note_not_modified(&BTreeSet::new());
    assert!(take_not_modified().is_empty());
    note_not_modified(&BTreeSet::from(["trips".to_owned(), "alerts".to_owned()]));
    note_not_modified(&BTreeSet::from(["alerts".to_owned()]));
    assert_eq!(take_not_modified(), ["alerts", "trips"]);
    assert!(take_not_modified().is_empty());
}
