//! Each registered `RNL-` code is upper-case kebab: `RNL-`, then groups of upper-case letters and
//! digits joined by `-`, as `RNL-EVENTS-OBJECT-TOO-LARGE` is. No family is an exception: a
//! mixed-case code is refused here, because `runnel explain` and the reference scanner in
//! `diagnostic_registry.rs` read one spelling.

use runnel_core::diagnostic_registry::registry;

/// Whether a code is upper-case kebab.
fn follows_convention(code: &str) -> bool {
    code.strip_prefix("RNL-").is_some_and(|rest| {
        rest.split('-').count() >= 2
            && rest.split('-').all(|group| {
                !group.is_empty()
                    && group
                        .bytes()
                        .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            })
    })
}

#[test]
fn every_registered_code_follows_the_convention() {
    for entry in registry()
        .iter()
        .filter(|entry| entry.code.starts_with("RNL-"))
    {
        assert!(
            follows_convention(&entry.code),
            "{} is not upper-case kebab",
            entry.code
        );
    }
}

#[test]
fn a_mixed_case_code_is_refused_in_every_family() {
    assert!(follows_convention("RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED"));
    assert!(follows_convention("RNL-EVENTS-OBJECT-TOO-LARGE"));
    assert!(!follows_convention("RNL-EVENTS-Object-Too-Large"));
    assert!(!follows_convention("RNL-EXECUTION-DedupBufferExceeded"));
    assert!(!follows_convention("RNL-MANIFEST-UNSUPPORTED_COMPONENT"));
    assert!(!follows_convention("RNL-EXECUTION-"));
}
