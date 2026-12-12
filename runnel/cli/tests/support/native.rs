//! A fixture written in the Airbyte declarative format is input to the importer, and Runnel runs
//! the manifest the importer produces. A test that writes such a fixture passes its text through
//! [`native_text`], which converts it in a build with the importer and leaves every other text as
//! it is. A fixture the importer cannot convert stops the test with the importer's diagnostic.
#![allow(dead_code)]

#[cfg(feature = "airbyte-import")]
pub(crate) fn native_text(text: &str) -> String {
    let Ok(document) = runnel_core::parse_config_yaml(text.as_bytes()) else {
        return text.to_owned();
    };
    if !is_declarative(&document) {
        return text.to_owned();
    }
    serde_json::to_string(&native_of(document)).unwrap()
}

/// The same for a document already parsed.
#[cfg(feature = "airbyte-import")]
pub(crate) fn native_value(document: serde_json::Value) -> serde_json::Value {
    if is_declarative(&document) {
        native_of(document)
    } else {
        document
    }
}

#[cfg(not(feature = "airbyte-import"))]
pub(crate) fn native_value(document: serde_json::Value) -> serde_json::Value {
    document
}

#[cfg(feature = "airbyte-import")]
fn is_declarative(document: &serde_json::Value) -> bool {
    document["type"] == "DeclarativeSource"
        || (document.get("kind").is_none()
            && document.get("version").is_some()
            && (document.get("spec").is_some() || document.get("definitions").is_some()))
}

#[cfg(feature = "airbyte-import")]
fn native_of(document: serde_json::Value) -> serde_json::Value {
    let mut converted =
        runnel_core::native_manifest::import_airbyte(document, "fixture-source", None)
            .unwrap_or_else(|failure| panic!("the fixture does not convert: {failure:?}"));
    if let Some(schema) = converted.get_mut("config_schema") {
        close_objects(schema);
    }
    declare_config_reads(&mut converted);
    converted
}

#[cfg(not(feature = "airbyte-import"))]
pub(crate) fn native_text(text: &str) -> String {
    text.to_owned()
}

/// A Runnel `config_schema` closes every object (`additionalProperties: false`); a specification
/// in the declarative format leaves them open. A fixture closes them after the conversion.
#[cfg(feature = "airbyte-import")]
fn close_objects(schema: &mut serde_json::Value) {
    match schema {
        serde_json::Value::Object(object) => {
            let is_object_schema = object.get("type") == Some(&serde_json::json!("object"))
                || object.contains_key("properties");
            // A specification may leave an object open (`additionalProperties: true`).
            if is_object_schema
                && object.get("additionalProperties") != Some(&serde_json::json!(false))
                && !object
                    .get("additionalProperties")
                    .is_some_and(|v| v.is_object())
            {
                object.insert("additionalProperties".into(), serde_json::json!(false));
            }
            for value in object.values_mut() {
                close_objects(value);
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(close_objects),
        _ => {}
    }
}

/// A template of a Runnel manifest reads only fields `config_schema` declares; a specification in
/// the declarative format may leave them out. A fixture declares each field a template reads and
/// the specification lacks, as a string; a name that says credential marks it secret.
#[cfg(feature = "airbyte-import")]
fn declare_config_reads(document: &mut serde_json::Value) {
    let text = document.to_string();
    let mut names = std::collections::BTreeSet::new();
    for marker in ["config.", "config['", "config[\\\"", "config.get('"] {
        let mut rest = text.as_str();
        while let Some(at) = rest.find(marker) {
            rest = &rest[at + marker.len()..];
            let name: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
                .collect();
            if !name.is_empty() {
                names.insert(name);
            }
        }
    }
    let Some(root) = document.as_object_mut() else {
        return;
    };
    let schema = root
        .entry("config_schema")
        .or_insert_with(|| serde_json::json!({"type": "object", "additionalProperties": false}));
    let Some(schema) = schema.as_object_mut() else {
        return;
    };
    let properties = schema
        .entry("properties")
        .or_insert_with(|| serde_json::json!({}));
    let Some(properties) = properties.as_object_mut() else {
        return;
    };
    for name in names {
        if properties.contains_key(&name) {
            continue;
        }
        let lower = name.to_lowercase();
        let secret = ["token", "secret", "password", "key"]
            .iter()
            .any(|word| lower.contains(word));
        let mut field = serde_json::json!({"type": "string"});
        if secret {
            field["secret"] = serde_json::json!(true);
        }
        properties.insert(name, field);
    }
}
