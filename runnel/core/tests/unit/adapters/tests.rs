use super::*;

#[test]
fn unavailable_messages_name_no_feature_to_rebuild_with() {
    assert_eq!(
        unavailable_message("Destination type redshift"),
        "Destination type redshift is not available in this release."
    );
}

#[test]
fn not_compiled_messages_name_the_adapter_and_its_feature() {
    assert_eq!(
        not_compiled_message("Destination type absent", "absent-feature"),
        "Destination type absent is not compiled into this build; rebuild with the Cargo feature `absent-feature`."
    );
    let diagnostic = not_compiled_diagnostic("source", "", "message");
    assert_eq!(diagnostic.code, ADAPTER_NOT_COMPILED);
    assert_eq!(diagnostic.document, "source");
    assert_eq!(diagnostic.path, "");
    // The core test binary never declares the source adapter missing, since
    // every other configuration test needs it.
    assert_eq!(source_not_compiled(), None);
}
