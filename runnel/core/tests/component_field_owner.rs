//! Guard: the compiler carries no literal component field list except the six
//! Keep sites. A new `fields(value, &[...])` literal in `src/execution/*.rs` fails this test;
//! pass the registry list instead with `fields_of(value, "<Component>")`.
use std::fs;
use std::path::Path;

/// The six literal lists that stay, as (file name, first string of the list). Two sites in
/// `compile.rs` both open with `"type"`, so the comparison keeps duplicates.
const KEEP: &[(&str, &str)] = &[
    ("compile.rs", "type"),                      // StateDelegatingStream
    ("compile.rs", "type"),                      // CheckStream
    ("compile_async.rs", "field_path"),          // DpathExtractor, the async helper
    ("compile_async.rs", "record_selector"),     // AsyncRetriever
    ("compile_properties.rs", "retriever"),      // DynamicSchemaLoader
    ("compile_properties.rs", "schema_pointer"), // SchemaTypeIdentifier
];

fn is_ident(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn on_comment_line(source: &str, at: usize) -> bool {
    let line_start = source[..at].rfind('\n').map_or(0, |newline| newline + 1);
    source[line_start..at].trim_start().starts_with("//")
}

/// The first string of every `fields(` call whose second argument is a list literal `&[..]`.
/// Calls such as `fields_of(..)`, `check_fields(..)` and comment lines are skipped.
fn list_heads(source: &str) -> Vec<String> {
    let bytes = source.as_bytes();
    let mut heads = Vec::new();
    let mut from = 0;
    while let Some(found) = source[from..].find("fields(") {
        let start = from + found;
        from = start + "fields(".len();
        if (start > 0 && is_ident(bytes[start - 1])) || on_comment_line(source, start) {
            continue;
        }
        // Skip the first argument up to the top-level comma.
        let mut i = from;
        let mut depth = 0usize;
        while i < bytes.len() {
            match bytes[i] {
                b'(' | b'[' | b'{' => depth += 1,
                b')' | b']' | b'}' if depth == 0 => break,
                b')' | b']' | b'}' => depth -= 1,
                b',' if depth == 0 => break,
                _ => {}
            }
            i += 1;
        }
        if bytes.get(i) != Some(&b',') {
            continue;
        }
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if !source[i..].starts_with("&[") {
            continue;
        }
        i += 2;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let head = if bytes.get(i) == Some(&b'"') {
            let rest = &source[i + 1..];
            rest[..rest.find('"').unwrap_or(rest.len())].to_owned()
        } else {
            String::new()
        };
        heads.push(head);
    }
    heads
}

/// The entries of `left` that `right` does not supply, counting duplicates.
fn unmatched(left: &[(String, String)], right: &[(String, String)]) -> Vec<(String, String)> {
    let mut rest = right.to_vec();
    let mut out = Vec::new();
    for item in left {
        match rest.iter().position(|other| other == item) {
            Some(index) => {
                rest.swap_remove(index);
            }
            None => out.push(item.clone()),
        }
    }
    out
}

#[test]
fn the_scanner_sees_multi_line_literals_and_skips_registry_calls() {
    let sample = "fields_of(v, \"X\")?;\n\
        fn fields(v: &Value, allowed: &[&str]) {}\n\
        fields(\n    v,\n    &[\n        \"alpha\",\n    ],\n)?;\n\
        // fields(x, &[\"commented\"])\n\
        check_fields(q)?;\n\
        fields(v, allowed)?;\n";
    assert_eq!(list_heads(sample), vec!["alpha".to_owned()]);
}

#[test]
fn only_the_keep_sites_keep_a_literal_component_field_list() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/execution");
    let mut found: Vec<(String, String)> = Vec::new();
    for entry in fs::read_dir(&dir).expect("read src/execution") {
        let path = entry.expect("directory entry").path();
        let name = path
            .file_name()
            .expect("file name")
            .to_string_lossy()
            .into_owned();
        if path.extension().and_then(|ext| ext.to_str()) != Some("rs") || name == "tests.rs" {
            continue;
        }
        let source = fs::read_to_string(&path).expect("read execution source");
        for head in list_heads(&source) {
            found.push((name.clone(), head));
        }
    }
    let mut expected: Vec<(String, String)> = KEEP
        .iter()
        .map(|(file, head)| ((*file).to_owned(), (*head).to_owned()))
        .collect();
    found.sort();
    expected.sort();

    let mut problems = Vec::new();
    for (file, head) in unmatched(&found, &expected) {
        problems.push(format!(
            "{file}: literal component field list starting {head:?} is not a Keep site; \
             pass the registry with fields_of(value, \"<Component>\") instead"
        ));
    }
    for (file, head) in unmatched(&expected, &found) {
        problems.push(format!(
            "{file}: Keep site starting {head:?} is no longer a literal; update KEEP"
        ));
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
