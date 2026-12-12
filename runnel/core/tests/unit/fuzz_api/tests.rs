use super::{document, strict_json, template};

#[test]
fn fuzz_api_accepts_seed_and_empty_inputs() {
    for text in [
        "{{ config['page_size'] }}",
        "{{ config.get('k', 'default') }}",
        "{{ 'a'.zfill(5) }}",
        "",
    ] {
        template(text);
    }
    for bytes in [
        br#"{"items":[{"id":1},{"id":2}]}"#.as_slice(),
        br#"[1, 2.50, "x"]"#.as_slice(),
        br#"{"items":[],"items":[1]}"#.as_slice(),
        b"".as_slice(),
    ] {
        strict_json(bytes);
    }
    for bytes in [
        b"type: DeclarativeSource\nversion: 0.1.0\n".as_slice(),
        br#"{"type":"DeclarativeSource"}"#.as_slice(),
        b"a: [".as_slice(),
        b"".as_slice(),
    ] {
        document(bytes);
    }
}
