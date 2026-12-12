use super::Decoder;
use crate::execution::{ExecutionError, extractor::RecordExtractor};
use serde_json::json;
use std::io::Write;

fn decode(decoder: &Decoder, body: &[u8]) -> super::Result<serde_json::Value> {
    decoder.decode(body, 10, 1024, &mut 0)
}

#[test]
fn zero_byte_json_is_an_empty_object_and_selects_no_records() {
    // CDK v7.32.0 JsonDecoder yields {}; DpathExtractor drops empty objects.
    let value = decode(&Decoder::Json, b"").unwrap();
    assert_eq!(value, json!({}));
    for path in [vec![], vec!["items".into()]] {
        let extractor = RecordExtractor::Dpath {
            path,
            expander: None,
        };
        assert!(extractor.extract(&value, 0).unwrap().is_empty());
    }
}

#[test]
fn empty_objects_are_empty_pages_at_root_or_nested_path() {
    for (response, path) in [
        (json!({}), vec![]),
        (json!({"items":{}}), vec!["items".into()]),
    ] {
        let extractor = RecordExtractor::Dpath {
            path,
            expander: None,
        };
        assert!(extractor.extract(&response, 0).unwrap().is_empty());
    }
    // An empty object within an array is still an explicitly supplied record.
    let extractor = RecordExtractor::Dpath {
        path: vec![],
        expander: None,
    };
    assert_eq!(extractor.extract(&json!([{}]), 1).unwrap(), vec![json!({})]);
}

#[test]
fn nonempty_invalid_json_still_fails() {
    // Runnel deliberately retains strict JSON validation, unlike the CDK's
    // historical catch-all fallback. Empty means zero bytes, not whitespace.
    for body in [
        b" ".as_slice(),
        b"\r\n\t",
        b"<html>unavailable</html>",
        b"{",
        b"{\"id\":",
        &[0xff],
    ] {
        assert_eq!(decode(&Decoder::Json, body), Err(ExecutionError::Response));
    }
    assert_eq!(
        decode(&Decoder::Json, br#"{"id":1}"#).unwrap(),
        json!({"id":1})
    );
}

#[test]
fn empty_json_after_gzip_expansion_uses_the_same_contract() {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(b"").unwrap();
    let compressed = encoder.finish().unwrap();
    assert_eq!(
        decode(&Decoder::Gzip(Box::new(Decoder::Json)), &compressed).unwrap(),
        json!({})
    );
}
