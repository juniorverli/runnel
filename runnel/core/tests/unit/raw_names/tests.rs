use super::*;
use serde_json::json;

#[test]
fn names_are_one_safe_segment_that_never_reads_as_runnels_own() {
    for name in ["herbarium", "surveys", "a.b-c_d", "0x", &"a".repeat(128)] {
        assert!(valid_raw_segment(name), "{name}");
    }
    for name in [
        "",
        "_runnel",
        "_files",
        ".",
        "..",
        "a/b",
        "a b",
        "é",
        "-x",
        ".x",
        &"a".repeat(129),
    ] {
        assert!(!valid_raw_segment(name), "{name}");
    }
}

#[test]
fn a_raw_folder_belongs_to_the_first_connection_and_stream_that_claim_it() {
    let mut store = crate::commit::store_contract::MemoryObjectStore::default();
    let t = std::time::Duration::from_secs(1);
    let names = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(key, name)| ((*key).to_owned(), (*name).to_owned()))
            .collect::<BTreeMap<_, _>>()
    };
    let first = names(&[("[null,\"survey_details_query\"]", "surveys")]);
    claim_raw_folders(&mut store, "herbarium-surveys", "herbarium", &first, t).unwrap();
    // The same connection and stream claim it again on every run.
    claim_raw_folders(&mut store, "herbarium-surveys", "herbarium", &first, t).unwrap();
    // Another connection, or another stream of the same connection, is refused.
    let refused = claim_raw_folders(&mut store, "herbarium-dimensions", "herbarium", &first, t);
    assert_eq!(
        refused,
        Err(RawFolderClaim::Owned {
            folder: "herbarium/surveys".into(),
            owner_connection: "herbarium-surveys".into(),
            owner_stream: "[null,\"survey_details_query\"]".into(),
        })
    );
    assert!(
        refused
            .unwrap_err()
            .to_string()
            .starts_with("raw_folder_owned")
    );
    let other_stream = names(&[("[null,\"users\"]", "surveys")]);
    assert!(
        claim_raw_folders(
            &mut store,
            "herbarium-surveys",
            "herbarium",
            &other_stream,
            t
        )
        .is_err()
    );
    // Another folder under the same raw path is free.
    let users = names(&[("[null,\"users\"]", "users")]);
    claim_raw_folders(&mut store, "herbarium-dimensions", "herbarium", &users, t).unwrap();
}

#[test]
fn defaults_keep_the_connection_and_the_stream_names() {
    assert_eq!(raw_path_of(&json!({}), "conn"), "conn");
    assert_eq!(
        raw_path_of(&json!({"raw_path": "herbarium"}), "conn"),
        "herbarium"
    );
    let connection = json!({"streams": [
        {"name": "survey_details_query", "raw_name": "surveys"},
        {"name": "users"}
    ]});
    assert_eq!(
        raw_name_of(
            stream_entry(&connection, None, "survey_details_query"),
            None,
            "survey_details_query"
        ),
        "surveys"
    );
    assert_eq!(
        raw_name_of(stream_entry(&connection, None, "users"), None, "users"),
        "users"
    );
    assert_eq!(
        default_raw_name(Some("sales"), "orders v2"),
        "sales.orders%20v2"
    );
}
