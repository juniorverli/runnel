use super::*;

/// A syntax that only accepts texts with its own prefix, so it cannot change how the
/// other tests in this process read their texts.
#[derive(Debug)]
struct PrefixSyntax {
    name: &'static str,
    prefix: &'static str,
    pinned: bool,
    secret: &'static str,
}

impl SecretSyntax for PrefixSyntax {
    fn name(&self) -> &'static str {
        self.name
    }
    fn parses(&self, text: &str) -> bool {
        text.starts_with(self.prefix)
    }
    fn is_pinned(&self, _reference: &str) -> bool {
        self.pinned
    }
    fn check_pin(&self, _reference: &str, resolved: &str) -> bool {
        resolved == self.secret
    }
    fn secret_of(&self, _reference: &str) -> String {
        self.secret.to_owned()
    }
    fn latest(&self, _reference: &str) -> String {
        format!("{}/latest", self.secret)
    }
}

#[test]
fn registry_is_idempotent_and_first_match_wins() {
    register_syntax(Arc::new(PrefixSyntax {
        name: "registry-first",
        prefix: "zz-registry-first:",
        pinned: true,
        secret: "zz-registry-first:secret",
    }));
    // Same name again with another prefix: ignored, so its prefix is not accepted.
    register_syntax(Arc::new(PrefixSyntax {
        name: "registry-first",
        prefix: "zz-registry-second:",
        pinned: false,
        secret: "zz-registry-second:secret",
    }));
    assert!(!reference_is_valid("zz-registry-second:x"));
    // A different name that parses the same text is consulted after the first.
    register_syntax(Arc::new(PrefixSyntax {
        name: "registry-shadow",
        prefix: "zz-registry-first:",
        pinned: false,
        secret: "zz-registry-shadow:secret",
    }));
    assert!(is_pinned("zz-registry-first:x"));
    assert_eq!(secret_of("zz-registry-first:x"), "zz-registry-first:secret");
    assert_eq!(
        latest("zz-registry-first:x"),
        "zz-registry-first:secret/latest"
    );
    assert!(check_pin("zz-registry-first:x", "zz-registry-first:secret"));
    assert!(!check_pin(
        "zz-registry-first:x",
        "zz-registry-shadow:secret"
    ));
}

#[test]
fn registry_functions_return_the_reference_when_no_syntax_parses_it() {
    let unparsed = "zz-unregistered-text";
    assert!(!is_pinned(unparsed));
    assert!(!check_pin(unparsed, unparsed));
    assert_eq!(secret_of(unparsed), unparsed);
    assert_eq!(latest(unparsed), unparsed);
}

#[test]
fn well_formed_text_bounds_and_control_characters() {
    assert!(!well_formed_text(""));
    assert!(well_formed_text(&"a".repeat(512)));
    assert!(!well_formed_text(&"a".repeat(513)));
    assert!(!well_formed_text("a\nb"));
    assert!(!well_formed_text("a\u{7f}b"));
}

#[test]
fn secret_ref_is_transparent_and_displays_its_text() {
    let reference = SecretRef::from_backend("env:NAME".to_owned());
    assert_eq!(&*reference, "env:NAME");
    assert_eq!(reference.as_ref(), "env:NAME");
    assert_eq!(reference.to_string(), "env:NAME");
    assert_eq!(serde_json::to_string(&reference).unwrap(), "\"env:NAME\"");
}
