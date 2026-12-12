//! Secret reference syntax and the backends that read local secrets.
//!
//! The core knows no provider's reference shape. A provider describes its references as a
//! `SecretSyntax` (for slash-separated paths, see `SlashPathSyntax`) and registers it once
//! before a run. The registry is process-wide, idempotent by `SecretSyntax::name`, and the
//! first registration of a name wins. Each lookup asks the registered syntaxes in order.
//!
//! Backends: `EnvSecrets` reads `env:NAME` references from the process environment,
//! `LocalSecrets` reads a bounded local JSON file.

use std::{
    ops::Deref,
    sync::{Arc, LazyLock, PoisonError, RwLock},
};

mod env;
mod local;
mod slash_path;

pub use env::{EnvSecrets, EnvSyntax, RESERVED_VARIABLES, names_reserved_variable};
pub use local::LocalSecrets;
pub use slash_path::{Segment, SlashPathSyntax};

/// Longest accepted reference or resolved version, in bytes.
const MAX_TEXT_BYTES: usize = 512;

/// A secret reference that a backend or adapter has validated.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(transparent)]
pub struct SecretRef(String);

impl SecretRef {
    /// Wrap a reference that the caller has already validated.
    pub fn from_backend(validated: String) -> Self {
        Self(validated)
    }
}

impl Deref for SecretRef {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for SecretRef {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for SecretRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The rules of one provider's reference syntax. Pure: no I/O, no registration calls.
pub trait SecretSyntax: Send + Sync + 'static {
    /// The registry key. Two syntaxes with one name are one syntax.
    fn name(&self) -> &'static str;

    /// Whether `text` is a well-formed reference or resolved version of this syntax.
    fn parses(&self, text: &str) -> bool;

    /// Whether `reference` names one explicit, stable version.
    fn is_pinned(&self, reference: &str) -> bool;

    /// Whether `resolved` is an acceptable resolution of the pin `reference`.
    fn check_pin(&self, reference: &str, resolved: &str) -> bool;

    /// The secret that `reference` names, without its version.
    fn secret_of(&self, reference: &str) -> String;

    /// The reference to the newest version of the same secret.
    fn latest(&self, reference: &str) -> String;
}

static REGISTRY: LazyLock<RwLock<Vec<Arc<dyn SecretSyntax>>>> =
    LazyLock::new(|| RwLock::new(initial_syntaxes()));

#[cfg(test)]
const TEST_SLASH_TABLE: &[Segment] = &[
    Segment::Literal("projects"),
    Segment::Any,
    Segment::Literal("secrets"),
    Segment::Any,
    Segment::Literal("versions"),
    Segment::Any,
];

#[cfg(test)]
fn initial_syntaxes() -> Vec<Arc<dyn SecretSyntax>> {
    vec![Arc::new(SlashPathSyntax::new(
        "secret-manager",
        TEST_SLASH_TABLE,
        Some(1),
    ))]
}

#[cfg(not(test))]
fn initial_syntaxes() -> Vec<Arc<dyn SecretSyntax>> {
    Vec::new()
}

/// Register a syntax. A second registration under a name already present is ignored.
pub fn register_syntax(syntax: Arc<dyn SecretSyntax>) {
    let mut registry = REGISTRY.write().unwrap_or_else(PoisonError::into_inner);
    if registry.iter().all(|known| known.name() != syntax.name()) {
        registry.push(syntax);
    }
}

fn registered() -> Vec<Arc<dyn SecretSyntax>> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// The first registered syntax that parses `reference`, if any.
fn first_parsing(reference: &str) -> Option<Arc<dyn SecretSyntax>> {
    registered()
        .into_iter()
        .find(|syntax| syntax.parses(reference))
}

/// Whether `text` matches any explicitly registered secret syntax. Unlike `accepted_text`,
/// this returns `false` when no syntax is registered.
pub(crate) fn matches_registered_syntax(text: &str) -> bool {
    first_parsing(text).is_some()
}

/// Bounded and free of control characters. Says nothing about the syntax.
fn well_formed_text(text: &str) -> bool {
    (1..=MAX_TEXT_BYTES).contains(&text.len()) && !text.chars().any(char::is_control)
}

/// Well-formed text that some registered syntax parses. With no syntax registered, any
/// well-formed text is accepted.
fn accepted_text(text: &str) -> bool {
    if !well_formed_text(text) {
        return false;
    }
    let syntaxes = registered();
    syntaxes.is_empty() || syntaxes.iter().any(|syntax| syntax.parses(text))
}

/// Whether `text` is a reference some registered syntax accepts.
pub fn reference_is_valid(text: &str) -> bool {
    accepted_text(text)
}

/// Whether `text` is a resolved version some registered syntax accepts.
pub fn is_resolved_version(text: &str) -> bool {
    accepted_text(text)
}

/// Whether `reference` names one explicit, stable version. False when no syntax parses it.
pub fn is_pinned(reference: &str) -> bool {
    first_parsing(reference).is_some_and(|syntax| syntax.is_pinned(reference))
}

/// Whether `resolved` acceptably resolves the pin `reference`. Fails closed: false when no
/// registered syntax parses `reference`.
pub fn check_pin(reference: &str, resolved: &str) -> bool {
    first_parsing(reference).is_some_and(|syntax| syntax.check_pin(reference, resolved))
}

/// `Ok` when `pin` is a version the syntax of `reference` accepts; the secret error otherwise.
pub fn validate_pin(reference: &str, pin: &str) -> Result<(), crate::execution::ExecutionError> {
    if check_pin(reference, pin) {
        Ok(())
    } else {
        Err(crate::execution::ExecutionError::Secret)
    }
}

/// The secret that `reference` names, without its version. The reference is returned
/// unchanged when no syntax parses it.
pub fn secret_of(reference: &str) -> String {
    first_parsing(reference).map_or_else(
        || reference.to_owned(),
        |syntax| syntax.secret_of(reference),
    )
}

/// The newest version of the same secret. The reference is returned unchanged when no syntax
/// parses it.
pub fn latest(reference: &str) -> String {
    first_parsing(reference).map_or_else(|| reference.to_owned(), |syntax| syntax.latest(reference))
}

#[cfg(test)]
#[path = "../tests/unit/secrets/tests.rs"]
mod tests;
