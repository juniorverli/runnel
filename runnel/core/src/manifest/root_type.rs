//! The root type of a manifest.
use serde_json::Value;

/// The CDK's `_fix_source_type`: a manifest without a root `type` is a `DeclarativeSource`.
pub(crate) fn infer_root_type(source: &mut Value) {
    if let Some(root) = source.as_object_mut()
        && !root.contains_key("type")
    {
        root.insert("type".into(), Value::String("DeclarativeSource".into()));
    }
}
