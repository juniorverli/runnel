//! The class of a database refusal, free of any value a database held.
//!
//! The three SQL destinations that share the "database failed" diagnostic name the class of the
//! answer beside the step ([`DATABASE_CLASSES`]): the first two characters of the server's SQLSTATE,
//! folded into a closed word. The server's own message, the statement, the table and the values
//! never leave the adapter. These are the classes of a SQL server's answer; the classes of a
//! service's answer to a call, a retry or a swallowed error are
//! [`crate::destinations::signals::Reason`].

use std::cell::Cell;

/// The class of a database refusal, in the order the table of [`database_class`] reads. Every
/// value a destination puts in the `reason` of a "database failed" note comes from this list.
pub const DATABASE_CLASSES: [&str; 12] = [
    "connection",
    "authorization",
    "integrity",
    "data",
    "transaction",
    "resource",
    "operator",
    "statement",
    "server_internal",
    "timeout",
    "other",
    "unknown",
];

/// The class of the SQLSTATE `state` a server answered with, or `unknown` when the text is not a
/// five-character SQLSTATE. Only the class (the first two characters) is read.
///
/// | SQLSTATE class | Class |
/// |---|---|
/// | `08` | `connection` |
/// | `28` | `authorization` |
/// | `23` | `integrity` |
/// | `22` | `data` |
/// | `25`, `2D`, `40` | `transaction` |
/// | `53`, `54` | `resource` |
/// | `57` | `operator` |
/// | `42`, `0A`, `26`, `34`, `3D`, `3F` | `statement` |
/// | `XX`, `58`, `F0`, `HV` | `server_internal` |
/// | any other | `other` |
#[must_use]
pub fn database_class(state: &str) -> &'static str {
    if state.len() != 5 || !state.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return "unknown";
    }
    match state[..2].to_ascii_uppercase().as_str() {
        "08" => "connection",
        "28" => "authorization",
        "23" => "integrity",
        "22" => "data",
        "25" | "2D" | "40" => "transaction",
        "53" | "54" => "resource",
        "57" => "operator",
        "42" | "0A" | "26" | "34" | "3D" | "3F" => "statement",
        "XX" | "58" | "F0" | "HV" => "server_internal",
        _ => "other",
    }
}

thread_local! {
    static SEEN: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// Keeps the class of the database refusal this thread just saw, until the failure is noted. A
/// value outside [`DATABASE_CLASSES`] is stored as `other`.
pub fn remember_database_class(class: &str) {
    let class = DATABASE_CLASSES
        .iter()
        .copied()
        .find(|known| *known == class)
        .unwrap_or("other");
    SEEN.with(|seen| seen.set(Some(class)));
}

/// The class [`remember_database_class`] kept, taken, so a class never outlives the failure it
/// belongs to. `None` when this thread saw none.
#[must_use]
pub fn take_database_class() -> Option<&'static str> {
    SEEN.with(Cell::take)
}

#[cfg(test)]
#[path = "../../tests/unit/sources/failure_class/tests.rs"]
mod tests;
