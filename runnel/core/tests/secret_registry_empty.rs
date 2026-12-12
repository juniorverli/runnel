//! A process in which no secret syntax is registered. The registry must fail closed on pins
//! and accept any well-formed text, so this test owns its process: it never registers.

use runnel_core::secrets::{
    check_pin, is_pinned, is_resolved_version, latest, reference_is_valid, secret_of,
};

#[test]
fn check_pin_fails_closed_without_a_syntax() {
    let reference = "projects/p/secrets/s/versions/latest";
    assert!(!check_pin(reference, "projects/p/secrets/s/versions/7"));
    assert!(!check_pin("anything", "anything"));
    assert!(!is_pinned("projects/p/secrets/s/versions/1"));
    assert_eq!(secret_of(reference), reference);
    assert_eq!(latest(reference), reference);
}

#[test]
fn with_no_syntax_any_well_formed_text_is_accepted() {
    assert!(reference_is_valid("anything at all"));
    assert!(is_resolved_version("7"));
    assert!(!reference_is_valid(""));
    assert!(!is_resolved_version("bad\ntext"));
    assert!(!reference_is_valid(&"a".repeat(513)));
}

#[test]
fn unregistered_process_validates_neutrally_and_fails_closed_on_pins() {
    use runnel_core::commit::secret_versions_are_safe;
    use runnel_core::execution::{valid_secret_reference, validate_pin};
    use std::collections::BTreeMap;

    // Pins fail closed: no syntax can confirm that a resolved version acceptably resolves them.
    assert!(
        validate_pin(
            "projects/p/secrets/s/versions/latest",
            "projects/p/secrets/s/versions/7"
        )
        .is_err()
    );
    assert!(
        validate_pin(
            "projects/p/secrets/s/versions/7",
            "projects/p/secrets/s/versions/7"
        )
        .is_err()
    );
    // Reference validation is neutral: any well-formed text passes, a 600-byte text does not.
    assert!(valid_secret_reference("projects/p/secrets/s/versions/1"));
    assert!(!valid_secret_reference(&"a".repeat(600)));
    let well_formed: BTreeMap<String, String> = [(
        "api_key".to_owned(),
        "projects/p/secrets/s/versions/1".to_owned(),
    )]
    .into();
    assert!(secret_versions_are_safe(&well_formed));
    let oversized: BTreeMap<String, String> = [("api_key".to_owned(), "a".repeat(600))].into();
    assert!(!secret_versions_are_safe(&oversized));
}
