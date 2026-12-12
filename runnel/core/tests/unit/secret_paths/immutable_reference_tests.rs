use super::immutable_secret_reference;

#[test]
fn only_numbered_secret_versions_are_immutable() {
    assert!(immutable_secret_reference(
        "projects/p/secrets/s/versions/1"
    ));
    for reference in [
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/0",
        "projects/p/secrets/s/versions/alias",
        "not-a-resource/1",
    ] {
        assert!(!immutable_secret_reference(reference), "{reference}");
    }
}
