use super::*;
use runnel_core::secrets::SecretSyntax;

#[test]
fn secret_manager_syntax_accepts_a_project_number_alias_only_as_a_pin() {
    let syntax = SECRET_MANAGER_SYNTAX;
    assert_eq!(syntax.name(), "secret-manager");
    assert!(syntax.parses("projects/app/secrets/key/versions/latest"));
    assert!(syntax.is_pinned("projects/app/secrets/key/versions/7"));
    assert!(!syntax.is_pinned("projects/app/secrets/key/versions/latest"));
    assert!(syntax.check_pin(
        "projects/app/secrets/key/versions/latest",
        "projects/12345/secrets/key/versions/7"
    ));
    assert!(!syntax.check_pin(
        "projects/12345/secrets/key/versions/latest",
        "projects/app/secrets/key/versions/7"
    ));
    assert_eq!(
        syntax.latest("projects/app/secrets/key/versions/7"),
        "projects/app/secrets/key/versions/latest"
    );
}

#[test]
fn a_pin_keeps_the_secret_and_the_version_whatever_the_project_form() {
    let syntax = SECRET_MANAGER_SYNTAX;
    for reference in [
        "projects/example-project/secrets/key/versions/7",
        "projects/12345/secrets/key/versions/7",
    ] {
        assert!(syntax.check_pin(reference, "projects/12345/secrets/key/versions/7"));
        assert!(!syntax.check_pin(reference, "projects/12345/secrets/other/versions/7"));
        assert!(!syntax.check_pin(reference, "projects/12345/secrets/key/versions/8"));
        assert!(!syntax.check_pin(reference, "projects/12345/secrets/key/versions/latest"));
    }
    // A different project number is a different project when the reference holds a number.
    assert!(!syntax.check_pin(
        "projects/12345/secrets/key/versions/7",
        "projects/67890/secrets/key/versions/7"
    ));
    // An alias is never a pin.
    assert!(!syntax.is_pinned("projects/example-project/secrets/key/versions/latest"));
    assert!(!syntax.is_pinned("projects/12345/secrets/key/versions/latest"));
}
