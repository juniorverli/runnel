//! Golden tables for the Secret Manager reference rules. Every expected value was produced by
//! the rule functions as they stood before the rule registry. The registry-based rules must reproduce
//! each row, so a change to a row is a change of behavior, not a test edit.

use runnel_core::commit::{secret_versions_are_safe, valid_segment};
use runnel_core::execution::{valid_secret_reference, validate_pin};
use runnel_core::secrets::{
    SecretSyntax, Segment, SlashPathSyntax, is_resolved_version, reference_is_valid,
    register_syntax,
};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The table the provider registers for the same reference shape as the old functions.
const SECRET_MANAGER: SlashPathSyntax = SlashPathSyntax::new(
    "secret-manager",
    &[
        Segment::Literal("projects"),
        Segment::Any,
        Segment::Literal("secrets"),
        Segment::Any,
        Segment::Literal("versions"),
        Segment::Any,
    ],
    Some(1),
);

fn register_secret_manager() {
    register_syntax(Arc::new(SECRET_MANAGER));
}

/// (reference, expected from `valid_secret_reference`).
const REFERENCE_TABLE: &[(&str, bool)] = &[
    ("projects/p/secrets/s/versions/1", true),
    ("projects/p/secrets/s/versions/latest", true),
    ("projects//secrets/s/versions/1", false),
    ("projects/p/secrets//versions/1", false),
    ("projects/p/secrets/s/versions/", false),
    ("projects/p/secrets/s/versions", false),
    ("projects/p/secrets/s", false),
    ("projects/p/secrets/s/versions/1/extra", false),
    ("projects/p/secrets/s/versions/1/", false),
    ("projects/p/secrets/s/versions/alias", true),
    ("projects/p/secrets/s/versions/0", true),
    ("projects/p/secrets/s/versions/01", true),
    ("projects/p/versions/1", false),
    ("projects/p/secrets/s/version/1", false),
    ("project/p/secrets/s/versions/1", false),
    ("Projects/p/secrets/s/versions/1", false),
    ("", false),
    ("/projects/p/secrets/s/versions/1", false),
    ("projects/12345/secrets/s/versions/1", true),
    ("projects/p/secrets/s/versions/1 ", true),
    ("projects/p/secrets/my-secret_1/versions/2", true),
    ("projects/p/secrets/s/versions/x", true),
];

/// (reference, pin, expected: accepted by `validate_pin`).
const PIN_TABLE: &[(&str, &str, bool)] = &[
    (
        "projects/p/secrets/s/versions/1",
        "projects/p/secrets/s/versions/1",
        true,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/7",
        true,
    ),
    (
        "projects/p/secrets/s/versions/7",
        "projects/p/secrets/s/versions/8",
        false,
    ),
    (
        "projects/p/secrets/s/versions/7",
        "projects/p/secrets/s/versions/07",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/t/versions/7",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/0",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/01",
        true,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/1a",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/x",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/18446744073709551615",
        true,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/18446744073709551616",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/9999999999999999999999",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/+7",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/7 ",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/latest",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/00",
        false,
    ),
    (
        "projects/p/secrets/s/versions/0",
        "projects/p/secrets/s/versions/0",
        false,
    ),
    (
        "projects/123/secrets/s/versions/latest",
        "projects/123/secrets/s/versions/7",
        true,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/123/secrets/s/versions/7",
        true,
    ),
    (
        "projects/123/secrets/s/versions/latest",
        "projects/p/secrets/s/versions/7",
        false,
    ),
    (
        "projects/123/secrets/s/versions/latest",
        "projects/456/secrets/s/versions/7",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/123/secrets/t/versions/7",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects/123/secrets/s/versions/0",
        false,
    ),
    (
        "projects/p/secrets/s/latest",
        "projects/p/secrets/s/7",
        false,
    ),
    (
        "projects/p/secrets/s/versions/x/latest",
        "projects/p/secrets/s/versions/x/7",
        false,
    ),
    ("projects/p/secrets/latest", "projects/p/secrets/7", false),
    (
        "projects//secrets/s/versions/latest",
        "projects//secrets/s/versions/7",
        false,
    ),
    (
        "projects/p/secrets/s/versions/latest",
        "projects//secrets/s/versions/7",
        false,
    ),
    ("projects/p/secrets/s/versions/latest", "7", false),
    ("latest", "projects/p/secrets/s/versions/7", false),
];

/// (entries, expected from `secret_versions_are_safe`). Long values are built in the test.
fn version_map_table() -> Vec<(Vec<(String, String)>, bool)> {
    let entry = |key: &str, value: &str| (key.to_owned(), value.to_owned());
    let at_limit = format!("projects/p/secrets/s/versions/{}", "x".repeat(482));
    let over_limit = format!("projects/p/secrets/s/versions/{}", "x".repeat(483));
    vec![
        (vec![], true),
        (
            vec![entry("api_key", "projects/p/secrets/s/versions/1")],
            true,
        ),
        (
            vec![entry("api_key", "projects/p/secrets/s/versions/latest")],
            true,
        ),
        (vec![entry("api_key", "env:TOKEN")], false),
        (vec![entry("api_key", "projects/p/secrets/s")], false),
        (vec![entry("api_key", "projects/p/versions/1")], false),
        (
            vec![entry("bad key!", "projects/p/secrets/s/versions/1")],
            false,
        ),
        (vec![entry("", "projects/p/secrets/s/versions/1")], false),
        (vec![entry("api_key", &at_limit)], true),
        (vec![entry("api_key", &over_limit)], false),
        (
            vec![
                entry("a", "projects/p/secrets/s/versions/1"),
                entry("b", "nope"),
            ],
            false,
        ),
        (
            vec![
                entry("a-1_b", "projects/p/secrets/s/versions/1"),
                entry("c", "projects/p/secrets/t/versions/2"),
            ],
            true,
        ),
        (vec![entry("a.b", "projects/p/secrets/s/versions/1")], false),
        (vec![entry("k", "x/secrets/y/versions/1")], false),
        (
            vec![entry("\u{e9}", "projects/p/secrets/s/versions/1")],
            false,
        ),
    ]
}

#[test]
fn secret_reference_golden_table() {
    register_secret_manager();
    for (reference, expected) in REFERENCE_TABLE {
        assert_eq!(
            valid_secret_reference(reference),
            *expected,
            "valid_secret_reference({reference:?})"
        );
    }
}

#[test]
fn pin_golden_table() {
    register_secret_manager();
    for (reference, pin, expected) in PIN_TABLE {
        assert_eq!(
            validate_pin(reference, pin).is_ok(),
            *expected,
            "validate_pin({reference:?}, {pin:?})"
        );
    }
}

#[test]
fn version_map_golden_table() {
    register_secret_manager();
    for (entries, expected) in version_map_table() {
        let map: BTreeMap<String, String> = entries.iter().cloned().collect();
        assert_eq!(
            secret_versions_are_safe(&map),
            expected,
            "secret_versions_are_safe({entries:?})"
        );
    }
}

#[test]
fn registered_secret_manager_table_matches_the_old_rules() {
    register_secret_manager();
    for (reference, expected) in REFERENCE_TABLE {
        assert_eq!(
            valid_secret_reference(reference),
            *expected,
            "valid_secret_reference({reference:?})"
        );
    }
    for (reference, pin, expected) in PIN_TABLE {
        assert_eq!(
            validate_pin(reference, pin).is_ok(),
            *expected,
            "validate_pin({reference:?}, {pin:?})"
        );
    }
    for (entries, expected) in version_map_table() {
        let map: BTreeMap<String, String> = entries.iter().cloned().collect();
        assert_eq!(
            secret_versions_are_safe(&map),
            expected,
            "secret_versions_are_safe({entries:?})"
        );
    }
}

#[test]
fn slash_path_syntax_parses_exactly_the_old_reference_table() {
    for (reference, expected) in REFERENCE_TABLE {
        assert_eq!(
            SECRET_MANAGER.parses(reference),
            *expected,
            "parses({reference:?})"
        );
    }
}

#[test]
fn slash_path_syntax_checks_exactly_the_old_pin_table() {
    for (reference, pin, expected) in PIN_TABLE {
        assert_eq!(
            SECRET_MANAGER.check_pin(reference, pin),
            *expected,
            "check_pin({reference:?}, {pin:?})"
        );
    }
}

#[test]
fn slash_path_syntax_pinned_rows_match_the_old_immutable_rule() {
    for (reference, expected) in [
        ("projects/p/secrets/s/versions/1", true),
        ("projects/p/secrets/s/versions/latest", false),
        ("projects/p/secrets/s/versions/0", false),
        ("projects/p/secrets/s/versions/alias", false),
        ("projects/p/secrets/s/versions/01", true),
        ("not-a-resource/1", false),
    ] {
        assert_eq!(
            SECRET_MANAGER.is_pinned(reference),
            expected,
            "{reference:?}"
        );
    }
}

#[test]
fn slash_path_syntax_secret_of_and_latest_match_the_old_helpers() {
    for (reference, expected) in REFERENCE_TABLE {
        if !expected {
            continue;
        }
        let (secret, _) = reference.rsplit_once("/versions/").unwrap();
        assert_eq!(SECRET_MANAGER.secret_of(reference), secret, "{reference:?}");
        assert_eq!(
            SECRET_MANAGER.latest(reference),
            format!("{secret}/versions/latest"),
            "{reference:?}"
        );
    }
}

#[test]
fn registry_reproduces_the_old_reference_and_map_tables() {
    register_secret_manager();
    for (reference, expected) in REFERENCE_TABLE {
        assert_eq!(
            reference_is_valid(reference),
            *expected,
            "reference_is_valid({reference:?})"
        );
        assert_eq!(valid_secret_reference(reference), *expected);
    }
    for (entries, expected) in version_map_table() {
        let map: BTreeMap<String, String> = entries.iter().cloned().collect();
        let per_entry = map
            .iter()
            .all(|(key, value)| valid_segment(key) && is_resolved_version(value));
        assert_eq!(per_entry, expected, "{entries:?}");
        assert_eq!(secret_versions_are_safe(&map), expected, "{entries:?}");
    }
}
