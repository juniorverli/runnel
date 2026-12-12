use super::*;

fn golden_identity(maintenance: Option<&str>) -> ContinuationIdentity {
    ContinuationIdentity {
        connection_id: "conn".into(),
        stream: "items".into(),
        source_semantic_sha256: "b".repeat(64),
        connection_semantic_sha256: "d".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        write_mode: WriteMode::Append,
        output: OutputIdentity {
            schema: "schema-digest".into(),
            format: "avro".into(),
        },
        maintenance_sha256: maintenance.map(str::to_owned),
    }
}

#[test]
fn continuation_key_matches_the_recorded_literal() {
    assert_eq!(
        golden_identity(None).key().unwrap(),
        "73480835b538a0b9df132f4b5b3e82fb5a1384d7e4a0b1749ae5889f622bf0df"
    );
}

#[test]
fn continuation_key_with_maintenance_matches_the_recorded_literal() {
    assert_eq!(
        golden_identity(Some(&"a".repeat(64))).key().unwrap(),
        "23a5e18d4b9b2de77430cdfb513ce3d5165b46b07b081d2ec68e246267e70246"
    );
}
