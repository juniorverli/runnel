use super::*;

const VERSION: &str = "0123456789abcdef0123456789abcdef";
const DASHED: &str = "01234567-89ab-cdef-0123-456789abcdef";

#[test]
fn a_reference_names_a_region_a_secret_and_optionally_one_version() {
    let syntax = AWS_SECRETS_SYNTAX;
    assert_eq!(syntax.name(), "aws-secrets-manager");
    assert!(syntax.parses("awssm:eu-west-1/prod/db/password"));
    assert!(syntax.parses(&format!("awssm:us-gov-west-1/key#{DASHED}")));
    assert!(syntax.parses(&format!("awssm:eu-west-1/x#{VERSION}")));
    assert!(!syntax.is_pinned("awssm:eu-west-1/key"));
    assert!(syntax.is_pinned(&format!("awssm:eu-west-1/key#{VERSION}")));
}

#[test]
fn a_malformed_reference_is_refused() {
    let syntax = AWS_SECRETS_SYNTAX;
    for refused in [
        "",
        "env:NAME",
        "awssm:",
        "awssm:eu-west-1",
        "awssm:eu-west-1/",
        "awssm:/key",
        "awssm:EU-WEST-1/key",
        "awssm:euwest1/key",
        "awssm:eu-west-1/key name",
        "awssm:eu-west-1/key?x=1",
        "awssm:eu-west-1/key#",
        "awssm:eu-west-1/key#short",
        "awssm:eu-west-1/key#0123456789abcdef0123456789abcdeg",
        "arn:aws:secretsmanager:eu-west-1:123456789012:secret:key",
    ] {
        assert!(!syntax.parses(refused), "{refused}");
    }
}

#[test]
fn a_resolved_version_keeps_the_region_the_secret_and_a_pinned_version() {
    let syntax = AWS_SECRETS_SYNTAX;
    let reported = resolved("eu-west-1", "key", VERSION);
    // An unpinned reference accepts any version of the same secret.
    assert!(syntax.check_pin("awssm:eu-west-1/key", &reported));
    assert!(!syntax.check_pin("awssm:eu-west-1/other", &reported));
    assert!(!syntax.check_pin("awssm:us-east-1/key", &reported));
    // A resolution without a version is not one.
    assert!(!syntax.check_pin("awssm:eu-west-1/key", "awssm:eu-west-1/key"));
    // A pin accepts that version only, whatever the case of its digits.
    let pinned = format!("awssm:eu-west-1/key#{VERSION}");
    assert!(syntax.check_pin(&pinned, &reported));
    assert!(syntax.check_pin(
        &format!("awssm:eu-west-1/key#{}", VERSION.to_ascii_uppercase()),
        &reported
    ));
    assert!(!syntax.check_pin(&pinned, &resolved("eu-west-1", "key", DASHED)));
}

#[test]
fn the_secret_and_its_latest_leave_the_version_out() {
    let syntax = AWS_SECRETS_SYNTAX;
    let pinned = format!("awssm:eu-west-1/prod/key#{VERSION}");
    assert_eq!(syntax.secret_of(&pinned), "awssm:eu-west-1/prod/key");
    assert_eq!(syntax.latest(&pinned), "awssm:eu-west-1/prod/key");
    assert_eq!(syntax.latest("not a reference"), "not a reference");
}
