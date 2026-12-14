//! Bundled JSON schema files referenced by `JsonFileSchemaLoader` components.
use crate::diagnostics::{ValidationFailure, diagnostic};
use serde_json::Value;
use std::io::Read;
use std::path::{Component, Path};

pub(super) const MAX_BUNDLED_SCHEMA_BYTES: usize = 1024 * 1024;

pub(crate) fn hydrate_json_file_schemas(
    source: &mut Value,
    source_path: &Path,
) -> Result<(), ValidationFailure> {
    fn hydrate(value: &mut Value, root: &Path, path: &str) -> Result<(), ValidationFailure> {
        if let Some(object) = value.as_object_mut() {
            if object.get("type").and_then(Value::as_str) == Some("JsonFileSchemaLoader") {
                if object
                    .keys()
                    .any(|key| !["type", "file_path"].contains(&key.as_str()))
                {
                    return Err(ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-UNSUPPORTED",
                        "source",
                        path,
                        "Bundled JSON schema loader uses unsupported options.",
                    )]));
                }
                let relative = object
                    .get("file_path")
                    .and_then(Value::as_str)
                    .filter(|path| !path.is_empty())
                    .map(Path::new)
                    .ok_or_else(|| {
                        ValidationFailure(vec![diagnostic(
                            "RNL-SCHEMA-FILE-INVALID",
                            "source",
                            format!("{path}/file_path"),
                            "Bundled JSON schema loader requires a relative file path.",
                        )])
                    })?;
                if relative.is_absolute()
                    || relative.components().any(|component| {
                        matches!(
                            component,
                            Component::ParentDir | Component::RootDir | Component::Prefix(_)
                        )
                    })
                {
                    return Err(ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-OUTSIDE-BUNDLE",
                        "source",
                        format!("{path}/file_path"),
                        "Schema file path must stay inside the source manifest bundle.",
                    )]));
                }
                let file_path = root.join(relative);
                let canonical = std::fs::canonicalize(&file_path).map_err(|_| {
                    ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-READ",
                        "source",
                        format!("{path}/file_path"),
                        "Bundled JSON schema file could not be read.",
                    )])
                })?;
                if !canonical.starts_with(root) {
                    return Err(ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-OUTSIDE-BUNDLE",
                        "source",
                        format!("{path}/file_path"),
                        "Schema file path must stay inside the source manifest bundle.",
                    )]));
                }
                let mut file = std::fs::File::open(canonical).map_err(|_| {
                    ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-READ",
                        "source",
                        format!("{path}/file_path"),
                        "Bundled JSON schema file could not be read.",
                    )])
                })?;
                if file
                    .metadata()
                    .is_ok_and(|metadata| metadata.len() > MAX_BUNDLED_SCHEMA_BYTES as u64)
                {
                    return Err(ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-TOO-LARGE",
                        "source",
                        format!("{path}/file_path"),
                        "Bundled JSON schema exceeds the 1 MiB limit.",
                    )]));
                }
                let mut bytes = Vec::new();
                file.by_ref()
                    .take((MAX_BUNDLED_SCHEMA_BYTES + 1) as u64)
                    .read_to_end(&mut bytes)
                    .map_err(|_| {
                        ValidationFailure(vec![diagnostic(
                            "RNL-SCHEMA-FILE-READ",
                            "source",
                            format!("{path}/file_path"),
                            "Bundled JSON schema file could not be read.",
                        )])
                    })?;
                if bytes.len() > MAX_BUNDLED_SCHEMA_BYTES {
                    return Err(ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-TOO-LARGE",
                        "source",
                        format!("{path}/file_path"),
                        "Bundled JSON schema exceeds the 1 MiB limit.",
                    )]));
                }
                let schema = crate::parse_strict_json(&bytes).map_err(|_| {
                    ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-MALFORMED",
                        "source",
                        format!("{path}/file_path"),
                        "Bundled schema file must contain valid JSON.",
                    )])
                })?;
                if !schema.is_object() {
                    return Err(ValidationFailure(vec![diagnostic(
                        "RNL-SCHEMA-FILE-MALFORMED",
                        "source",
                        format!("{path}/file_path"),
                        "Bundled JSON schema root must be an object.",
                    )]));
                }
                *value = serde_json::json!({
                    "type": "InlineSchemaLoader",
                    "schema": schema,
                });
                return Ok(());
            }
            for (key, child) in object.iter_mut() {
                hydrate(
                    child,
                    root,
                    &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                )?;
            }
        } else if let Some(items) = value.as_array_mut() {
            for (index, child) in items.iter_mut().enumerate() {
                hydrate(child, root, &format!("{path}/{index}"))?;
            }
        }
        Ok(())
    }

    let bundle = source_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let bundle = std::fs::canonicalize(bundle).map_err(|_| {
        ValidationFailure(vec![diagnostic(
            "RNL-SCHEMA-BUNDLE-READ",
            "source",
            "",
            "Source manifest bundle directory could not be read.",
        )])
    })?;
    hydrate(source, &bundle, "")?;
    super::grpc_descriptors::hydrate(source, &bundle)?;
    super::grpc_descriptors::hydrate_decoders(source, &bundle, "")
}
