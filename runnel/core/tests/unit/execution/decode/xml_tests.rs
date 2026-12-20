//! The `xml` decoder and its `namespaces` mode: `refuse` (the default) reads what the decoder
//! always read, `strip` and `keep` read documents with prefixes and declarations.
use super::Decoder;
use crate::execution::ExecutionError;
use serde_json::{Value, json};

const REFUSE: &str = "refuse";
const STRIP: &str = "strip";
const KEEP: &str = "keep";

/// A response with a prefix for the envelope and another for the payload, as a SOAP answer has.
const ENVELOPE: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<s:Envelope xmlns:s="http://schemas.example.com/envelope" xmlns:t="urn:example:items">
  <s:Body>
    <t:ListItemsResponse>
      <t:Item t:id="1"><t:Name>first</t:Name></t:Item>
      <t:Item t:id="2"><t:Name>second</t:Name></t:Item>
    </t:ListItemsResponse>
  </s:Body>
</s:Envelope>"#;

/// The body of the decoder-conformance fixture `xml-root-attributes-repeated-children-and-mixed-text`.
const PLAIN: &str = r#"<root id="7">before<item>A</item><item>B</item>after</root>"#;

fn decoder_of(spec: &Value) -> Decoder {
    super::json_decoder(&json!({ "decoder": spec })).expect("the decoder compiles")
}

fn with(mode: &str) -> Decoder {
    decoder_of(&json!({"type": "XmlDecode", "namespaces": mode}))
}

fn read(decoder: &Decoder, body: &str) -> super::Result<Value> {
    decoder.decode(body.as_bytes(), 10, 1 << 20, &mut 0)
}

/// The decoder a manifest's `decoder` value becomes once the manifest is lowered.
fn lowered(decoder: &Value) -> Value {
    let manifest = json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "xml-namespaces",
        "version": "0.1.0",
        "base_url": "https://api.example.com/",
        "streams": [{
            "name": "items",
            "path": "items",
            "decoder": decoder,
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]
    });
    crate::native_manifest::lower(&manifest).expect("the manifest lowers")["streams"][0]["reader"]
        ["decoder"]
        .clone()
}

#[test]
fn refuse_is_the_default_and_reads_a_document_without_namespaces_as_before() {
    let expected = json!({"root": {"@id": "7", "item": ["A", "B"], "#text": "beforeafter"}});
    assert_eq!(
        read(&decoder_of(&json!({"type": "XmlDecode"})), PLAIN).unwrap(),
        expected
    );
    // Every mode reads a document that has no namespace the same way.
    for mode in [REFUSE, STRIP, KEEP] {
        assert_eq!(read(&with(mode), PLAIN).unwrap(), expected, "{mode}");
    }
}

#[test]
fn refuse_refuses_what_the_decoder_always_refused() {
    for decoder in [decoder_of(&json!({"type": "XmlDecode"})), with(REFUSE)] {
        // A prefixed element or attribute name is not a name the decoder reads.
        assert_eq!(read(&decoder, ENVELOPE), Err(ExecutionError::Response));
        assert_eq!(
            read(&decoder, r#"<r a:id="1"/>"#),
            Err(ExecutionError::Response)
        );
        assert_eq!(
            read(&decoder, r#"<r xmlns:a="urn:a"/>"#),
            Err(ExecutionError::Response)
        );
        // A default namespace declaration is refused as unsupported.
        assert_eq!(
            read(&decoder, r#"<r xmlns="urn:a"><i>1</i></r>"#),
            Err(ExecutionError::Unsupported)
        );
    }
}

#[test]
fn strip_drops_prefixes_and_declarations() {
    assert_eq!(
        read(&with(STRIP), ENVELOPE).unwrap(),
        json!({"Envelope": {"Body": {"ListItemsResponse": {"Item": [
            {"@id": "1", "Name": "first"},
            {"@id": "2", "Name": "second"}
        ]}}}})
    );
}

#[test]
fn strip_leaves_an_element_with_only_declarations_as_its_text() {
    assert_eq!(
        read(&with(STRIP), r#"<a xmlns:p="urn:p" xmlns="urn:d">x</a>"#).unwrap(),
        json!({"a": "x"})
    );
    assert_eq!(
        read(&with(STRIP), r#"<a xmlns:p="urn:p"/>"#).unwrap(),
        json!({"a": null})
    );
}

#[test]
fn strip_reads_a_default_namespace() {
    let body = r#"<feed xmlns="urn:example:feed"><entry><title>a</title></entry></feed>"#;
    assert_eq!(
        read(&with(STRIP), body).unwrap(),
        json!({"feed": {"entry": {"title": "a"}}})
    );
}

#[test]
fn strip_does_not_look_for_the_declaration_of_a_prefix() {
    assert_eq!(
        read(&with(STRIP), "<a:x>1</a:x>").unwrap(),
        json!({"x": "1"})
    );
}

#[test]
fn keep_keeps_prefixed_names_and_the_declarations_as_attributes() {
    assert_eq!(
        read(&with(KEEP), ENVELOPE).unwrap(),
        json!({"s:Envelope": {
            "@xmlns:s": "http://schemas.example.com/envelope",
            "@xmlns:t": "urn:example:items",
            "s:Body": {"t:ListItemsResponse": {"t:Item": [
                {"@t:id": "1", "t:Name": "first"},
                {"@t:id": "2", "t:Name": "second"}
            ]}}
        }})
    );
    assert_eq!(
        read(
            &with(KEEP),
            r#"<feed xmlns="urn:example:feed"><entry>a</entry></feed>"#
        )
        .unwrap(),
        json!({"feed": {"@xmlns": "urn:example:feed", "entry": "a"}})
    );
}

#[test]
fn strip_refuses_two_attributes_that_become_one_name() {
    for body in [
        r#"<item a:id="1" b:id="2"/>"#,
        r#"<item a:id="1" id="2"/>"#,
        r#"<item id="1" a:id="2"></item>"#,
    ] {
        assert_eq!(
            read(&with(STRIP), body),
            Err(ExecutionError::XmlNameCollision),
            "{body}"
        );
    }
    // The same names are two fields when they are kept.
    assert_eq!(
        read(&with(KEEP), r#"<item a:id="1" b:id="2"/>"#).unwrap(),
        json!({"item": {"@a:id": "1", "@b:id": "2"}})
    );
}

#[test]
fn strip_refuses_sibling_elements_that_become_one_name() {
    for body in [
        "<r><a:item>1</a:item><b:item>2</b:item></r>",
        "<r><a:item>1</a:item><item>2</item></r>",
        "<r><item>1</item><a:item>2</a:item></r>",
        "<r><a:item/><b:item/></r>",
        "<r><a:item>1</a:item><x>0</x><b:item>2</b:item></r>",
    ] {
        assert_eq!(
            read(&with(STRIP), body),
            Err(ExecutionError::XmlNameCollision),
            "{body}"
        );
    }
    assert_eq!(
        read(&with(KEEP), "<r><a:item>1</a:item><b:item>2</b:item></r>").unwrap(),
        json!({"r": {"a:item": "1", "b:item": "2"}})
    );
}

#[test]
fn strip_keeps_one_repeated_element_as_an_array() {
    assert_eq!(
        read(&with(STRIP), "<r><a:item>1</a:item><a:item>2</a:item></r>").unwrap(),
        json!({"r": {"item": ["1", "2"]}})
    );
    // The same element under different parents is not a collision either.
    assert_eq!(
        read(
            &with(STRIP),
            "<r><p><a:item>1</a:item></p><q><b:item>2</b:item></q></r>"
        )
        .unwrap(),
        json!({"r": {"p": {"item": "1"}, "q": {"item": "2"}}})
    );
}

#[test]
fn the_collision_has_a_registered_code_and_hint() {
    let code = ExecutionError::XmlNameCollision.code();
    assert_eq!(code, "RNL-EXECUTION-XML-NAME-COLLISION");
    assert!(
        crate::diagnostic_registry::hint(code).is_some(),
        "{code} has no hint"
    );
}

#[test]
fn a_doctype_is_refused_in_every_mode() {
    for mode in [REFUSE, STRIP, KEEP] {
        for body in [
            "<!DOCTYPE r><r/>",
            r#"<!DOCTYPE r [<!ENTITY e "x">]><r>&e;</r>"#,
            "<!DOCTYPE s:r><s:r/>",
        ] {
            assert_eq!(
                read(&with(mode), body),
                Err(ExecutionError::Unsupported),
                "{mode}: {body}"
            );
        }
    }
}

#[test]
fn a_named_entity_beyond_the_five_is_refused_in_every_mode() {
    for mode in [REFUSE, STRIP, KEEP] {
        assert_eq!(
            read(&with(mode), "<r>&nbsp;</r>"),
            Err(ExecutionError::Unsupported),
            "{mode}"
        );
        assert_eq!(
            read(&with(mode), "<r>&lt;&amp;&#65;</r>").unwrap(),
            json!({"r": "<&A"}),
            "{mode}"
        );
    }
}

#[test]
fn strip_and_keep_refuse_names_that_are_not_names() {
    for mode in [STRIP, KEEP] {
        for body in [
            "<:a/>",
            "<a:/>",
            "<a:b:c/>",
            "<1a/>",
            r#"<r :id="1"/>"#,
            r#"<r a:="1"/>"#,
            "<a:x></b:x>",
            "<a:x></x>",
            "<a:x>",
        ] {
            assert_eq!(
                read(&with(mode), body),
                Err(ExecutionError::Response),
                "{mode}: {body}"
            );
        }
    }
}

#[test]
fn an_unknown_mode_does_not_compile() {
    for mode in [json!("Strip"), json!("remove"), json!(true), json!(null)] {
        assert!(
            super::json_decoder(&json!({"decoder": {"type": "XmlDecode", "namespaces": mode}}))
                .is_err(),
            "{mode}"
        );
    }
}

#[test]
fn a_manifest_without_the_field_is_accepted_and_decodes_as_before() {
    for spec in [
        json!("xml"),
        json!({"type": "xml"}),
        json!({"type": "xml", "namespaces": "refuse"}),
    ] {
        let decoder = decoder_of(&lowered(&spec));
        assert_eq!(
            read(&decoder, PLAIN).unwrap(),
            json!({"root": {"@id": "7", "item": ["A", "B"], "#text": "beforeafter"}}),
            "{spec}"
        );
        assert_eq!(read(&decoder, ENVELOPE), Err(ExecutionError::Response));
    }
}

#[test]
fn a_manifest_names_the_mode_it_lowers_to_the_decoder() {
    let strip = lowered(&json!({"type": "xml", "namespaces": "strip"}));
    assert_eq!(strip, json!({"type": "XmlDecode", "namespaces": "strip"}));
    assert_eq!(
        read(&decoder_of(&strip), ENVELOPE).unwrap()["Envelope"]["Body"]["ListItemsResponse"]["Item"]
            [0]["Name"],
        json!("first")
    );
}

#[test]
fn a_zip_wrapper_still_refuses_an_xml_decoder_whatever_its_mode() {
    for mode in [REFUSE, STRIP, KEEP] {
        let zipped = json!({
            "type": "ZipfileDecode",
            "decoder": {"type": "XmlDecode", "namespaces": mode}
        });
        assert!(
            super::json_decoder(&json!({ "decoder": zipped })).is_err(),
            "{mode}"
        );
    }
}
