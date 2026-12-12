use super::*;

#[test]
fn text_of_decodes_entities_and_a_missing_element_is_none() {
    assert_eq!(
        text_of("<Name>a&amp;b&lt;c&gt;</Name>", "Name").as_deref(),
        Some("a&b<c>")
    );
    assert_eq!(text_of("<Name>x</Name>", "Code"), None);
}

#[test]
fn decode_keeps_unknown_references_and_decodes_numeric_ones() {
    assert_eq!(decode("&#65;&#x42;&bogus;"), "AB&bogus;");
    assert_eq!(decode("fish & chips"), "fish & chips");
}

#[test]
fn elements_returns_each_inner_body_in_order() {
    let xml = "<Blobs><Blob><Name>one</Name></Blob><Blob><Name>two</Name></Blob></Blobs>";
    let names: Vec<String> = elements(xml, "Blob")
        .into_iter()
        .map(|blob| text_of(blob, "Name").unwrap())
        .collect();
    assert_eq!(names, ["one", "two"]);
}

#[test]
fn a_block_list_names_each_block_as_latest_in_order() {
    let xml = block_list(&["AAAA".to_owned(), "BBBB".to_owned()]);
    assert!(xml.ends_with("<BlockList><Latest>AAAA</Latest><Latest>BBBB</Latest></BlockList>"));
}
