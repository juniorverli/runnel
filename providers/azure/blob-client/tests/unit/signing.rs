use super::*;

#[test]
fn the_string_to_sign_lists_standard_headers_then_x_ms_headers_then_the_resource() {
    let mut headers = BTreeMap::new();
    headers.insert("x-ms-version".to_owned(), "2023-11-03".to_owned());
    headers.insert(
        "x-ms-date".to_owned(),
        "Sun, 01 Feb 2026 00:00:00 GMT".to_owned(),
    );
    headers.insert("if-none-match".to_owned(), "*".to_owned());
    let query = vec![
        ("restype".to_owned(), "container".to_owned()),
        ("comp".to_owned(), "list".to_owned()),
    ];
    let request = Request {
        method: "GET",
        headers: &headers,
        body_len: 0,
        account: "exampleacct",
        path: "/data",
        query: &query,
    };
    let expected = concat!(
        "GET\n",
        "\n\n\n\n\n\n\n\n",
        "*\n",
        "\n",
        "\n",
        "x-ms-date:Sun, 01 Feb 2026 00:00:00 GMT\n",
        "x-ms-version:2023-11-03\n",
        "/exampleacct/data",
        "\ncomp:list",
        "\nrestype:container"
    );
    assert_eq!(string_to_sign(&request), expected);
}

#[test]
fn content_length_is_written_only_for_a_non_empty_body() {
    let headers = BTreeMap::new();
    let request = Request {
        method: "PUT",
        headers: &headers,
        body_len: 5,
        account: "exampleacct",
        path: "/data/b",
        query: &[],
    };
    assert!(string_to_sign(&request).starts_with("PUT\n\n\n5\n"));
    let empty = Request {
        body_len: 0,
        ..request
    };
    assert!(string_to_sign(&empty).starts_with("PUT\n\n\n\n"));
}

#[test]
fn x_ms_header_values_are_trimmed_and_other_headers_are_left_out() {
    let mut headers = BTreeMap::new();
    headers.insert("x-ms-meta-owner".to_owned(), "  team  ".to_owned());
    headers.insert("user-agent".to_owned(), "ignored".to_owned());
    let request = Request {
        method: "HEAD",
        headers: &headers,
        body_len: 0,
        account: "exampleacct",
        path: "/data",
        query: &[],
    };
    let signed = string_to_sign(&request);
    assert!(signed.contains("x-ms-meta-owner:team\n/exampleacct/data"));
    assert!(!signed.contains("ignored"));
}

#[test]
fn the_authorization_names_the_account_and_carries_a_32_byte_signature() {
    let headers = BTreeMap::new();
    let request = Request {
        method: "GET",
        headers: &headers,
        body_len: 0,
        account: "exampleacct",
        path: "/data",
        query: &[],
    };
    let value = authorization("exampleacct", b"key-bytes", &request).unwrap();
    let signature = value.strip_prefix("SharedKey exampleacct:").unwrap();
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(signature)
            .unwrap()
            .len(),
        32
    );
}
