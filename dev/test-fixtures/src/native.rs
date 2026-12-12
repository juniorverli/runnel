//! A fixture written in the Airbyte declarative format is input to the importer, and Runnel runs
//! the manifest the importer produces. A test that keeps such a fixture converts the file once,
//! after it writes it, with [`nativize`]; the test then loads a Runnel manifest like any other.
#![allow(dead_code)]

use std::path::Path;

/// Rewrites the manifest file at `path` as a Runnel manifest when it is in the declarative format,
/// in a build that has the importer. A Runnel manifest, and any file in a build without the
/// importer, stays as it is. A fixture the importer cannot convert stops the test.
#[cfg(feature = "airbyte-import")]
pub(crate) fn nativize(path: &Path) {
    let id = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("fixture")
        .replace('_', "-")
        .to_lowercase();
    nativize_as(path, &id);
}

/// As [`nativize`], with the id the manifest takes.
#[cfg(feature = "airbyte-import")]
pub(crate) fn nativize_as(path: &Path, id: &str) {
    let Ok(document) = runnel_core::documents::read_document_value(path, "source") else {
        return;
    };
    // Only a manifest of the declarative format: a Runnel document, a destination or a
    // connection stays as it is.
    let declarative = document["type"] == "DeclarativeSource"
        || (document.get("kind").is_none()
            && document.get("version").is_some()
            && (document.get("spec").is_some() || document.get("definitions").is_some()));
    if !declarative {
        return;
    }
    let mut converted = runnel_core::native_manifest::import_airbyte_file(path, id)
        .unwrap_or_else(|failure| panic!("{} does not convert: {failure:?}", path.display()));
    if let Some(schema) = converted.get_mut("config_schema") {
        close_objects(schema);
    }
    declare_config_reads(&mut converted);
    std::fs::write(path, serde_json::to_vec(&converted).unwrap()).unwrap();
}

#[cfg(not(feature = "airbyte-import"))]
pub(crate) fn nativize(_path: &Path) {}

#[cfg(not(feature = "airbyte-import"))]
pub(crate) fn nativize_as(_path: &Path, _id: &str) {}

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
