//! The entry points the fuzz harness in `dev/fuzz/` calls. Compiled only with the Cargo feature
//! `fuzzing`, which no product build enables.
//!
//! Each function returns `()` and panics only on a real defect. A parser that rejects its input
//! returns, and so does an input over [`MAX_INPUT_BYTES`], which keeps one run's time bounded.

use crate::document::parse_document;
use crate::expression::{Context, Template};
use crate::strict_json::{RetainedGuard, parse_strict_json, stream_strict_json_selection_probed};
use chrono::DateTime;
use serde_json::Map;
use std::{io::Cursor, path::Path};

/// Inputs above this size return without parsing.
const MAX_INPUT_BYTES: usize = 64 * 1024;

/// `Template::parse`, `parse_page` and `parse_record_value`. A template that parses renders
/// against an empty context. A template the native grammar does not read goes through the engine's
/// reader, so the engine's parser sees the text too.
pub fn template(text: &str) {
    if text.len() > MAX_INPUT_BYTES {
        return;
    }
    let empty = Map::new();
    let context = Context {
        config: &empty,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: DateTime::UNIX_EPOCH,
    };
    if let Ok(template) = Template::parse(text) {
        let _ = template.render(&context);
    }
    if let Ok(template) = Template::parse_page(text) {
        let _ = template.render(&context);
    }
    if let Ok(template) = Template::parse_record_value(text) {
        let _ = template.render(&context);
    }
}

/// `parse_strict_json`, then the selection walk over the `items` path with no retention bound.
pub fn strict_json(bytes: &[u8]) {
    if bytes.len() > MAX_INPUT_BYTES {
        return;
    }
    let _ = parse_strict_json(bytes);
    let guard = RetainedGuard::unlimited();
    let path = ["items".to_owned()];
    let _ = stream_strict_json_selection_probed(
        Cursor::new(bytes),
        &path,
        None,
        usize::MAX,
        &guard,
        None,
        |_| Ok(()),
    );
}

/// Exercise standalone YAML and JSON document decoding.
pub fn document(bytes: &[u8]) {
    for_document(bytes, |_| ());
}

/// Decode and resolve a declarative manifest, including references and component parameters.
pub fn manifest(bytes: &[u8]) {
    for_document(bytes, |value| {
        let _ = crate::manifest::resolve(&value);
    });
}

fn for_document(bytes: &[u8], mut visit: impl FnMut(serde_json::Value)) {
    if bytes.len() > MAX_INPUT_BYTES {
        return;
    }
    for name in ["fuzz.yaml", "fuzz.json"] {
        if let Ok(value) = parse_document(bytes, "source", Path::new(name)) {
            visit(value);
        }
    }
}

#[cfg(all(test, feature = "fuzzing"))]
#[path = "../tests/unit/fuzz_api/tests.rs"]
mod tests;
