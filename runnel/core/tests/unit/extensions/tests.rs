use super::*;
use serde_json::json;

#[test]
fn only_a_registered_class_on_a_custom_record_extractor_is_an_extension() {
    let node = |value: Value| value.as_object().cloned().unwrap();
    assert_eq!(
        Extension::of(&node(
            json!({"type":"CustomRecordExtractor","class_name":"runnel.ext.object_values"})
        )),
        Some(Extension::ObjectValues)
    );
    for other in [
        json!({"type":"CustomRecordExtractor","class_name":"runnel.ext.unknown"}),
        json!({"type":"CustomAuthenticator","class_name":"runnel.ext.object_values"}),
        json!({"type":"CustomRecordExtractor","class_name":"object_values"}),
    ] {
        assert_eq!(Extension::of(&node(other.clone())), None, "{other}");
    }
}

#[test]
fn sigv4_is_a_registered_authenticator_and_no_extractor() {
    let node = |value: Value| value.as_object().cloned().unwrap();
    let authenticator = json!({"type":"CustomAuthenticator","class_name":"runnel.ext.sigv4"});
    assert_eq!(Extension::of(&node(authenticator)), Some(Extension::Sigv4));
    for other in [
        json!({"type":"CustomRecordExtractor","class_name":"runnel.ext.sigv4"}),
        json!({"type":"CustomAuthenticator","class_name":"runnel.ext.unknown"}),
    ] {
        assert_eq!(Extension::of(&node(other.clone())), None, "{other}");
    }
}

#[test]
fn hmac_is_a_registered_authenticator_and_no_extractor() {
    let node = |value: Value| value.as_object().cloned().unwrap();
    let authenticator = json!({"type":"CustomAuthenticator","class_name":"runnel.ext.hmac"});
    assert_eq!(Extension::of(&node(authenticator)), Some(Extension::Hmac));
    assert_eq!(
        Extension::of(&node(
            json!({"type":"CustomRecordExtractor","class_name":"runnel.ext.hmac"})
        )),
        None
    );
    assert!(Extension::Hmac.fields().contains(&"string_to_sign"));
}

#[test]
fn each_registered_class_declares_its_fields() {
    let node = |value: Value| value.as_object().cloned().unwrap();
    let jsonapi = json!({"type":"CustomRecordExtractor","class_name":"runnel.ext.jsonapi_flatten"});
    let dotnet = json!({"type":"CustomRecordExtractor","class_name":"runnel.ext.dotnet_dates"});
    assert_eq!(
        Extension::of(&node(jsonapi)),
        Some(Extension::JsonApiFlatten)
    );
    assert_eq!(Extension::of(&node(dotnet)), Some(Extension::DotnetDates));
    assert!(Extension::JsonApiFlatten.fields().is_empty());
    assert_eq!(Extension::DotnetDates.fields(), &["field_path"]);
}
