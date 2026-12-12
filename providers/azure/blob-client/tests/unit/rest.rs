use super::*;

#[test]
fn the_url_encodes_query_values_and_appends_a_shared_access_signature() {
    let endpoint = BlobEndpoint::public("exampleacct").unwrap();
    let query = vec![
        ("comp".to_owned(), "block".to_owned()),
        ("blockid".to_owned(), "QUJD+/==".to_owned()),
    ];
    let full = url(
        &endpoint,
        "/data/x.txt",
        &query,
        Some("sv=2023-11-03&sig=abc"),
    );
    assert_eq!(
        full,
        "https://exampleacct.blob.core.windows.net/data/x.txt?comp=block&blockid=QUJD%2B%2F%3D%3D&sv=2023-11-03&sig=abc"
    );
}

#[test]
fn the_date_is_rfc_1123_in_gmt() {
    let time = chrono::DateTime::parse_from_rfc3339("2026-02-01T03:04:05Z")
        .unwrap()
        .to_utc();
    assert_eq!(http_date(time), "Sun, 01 Feb 2026 03:04:05 GMT");
}

#[test]
fn a_reply_names_its_error_code_only_when_it_failed() {
    let failed = Reply {
        status: 412,
        headers: BTreeMap::new(),
        body: b"<Error><Code>ConditionNotMet</Code></Error>".to_vec(),
    };
    assert_eq!(failed.code().as_deref(), Some("ConditionNotMet"));
    assert_eq!(failed.kind(), Kind::Condition);
    let fine = Reply {
        status: 201,
        headers: BTreeMap::new(),
        body: Vec::new(),
    };
    assert_eq!(fine.code(), None);
}
