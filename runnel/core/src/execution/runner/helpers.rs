use super::*;

pub(super) fn value_at_path<'a>(mut value: &'a Value, path: &[String]) -> Option<&'a Value> {
    for segment in path {
        value = match value {
            Value::Object(object) => object.get(segment)?,
            Value::Array(array) => array.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(value)
}

pub(super) fn replace_json_path(
    root: &mut Value,
    path: &[String],
    replacement: Value,
) -> Result<()> {
    let Some((head, tail)) = path.split_first() else {
        *root = replacement;
        return Ok(());
    };
    let child = match root {
        Value::Object(object) => object.get_mut(head),
        Value::Array(array) => head
            .parse::<usize>()
            .ok()
            .and_then(|index| array.get_mut(index)),
        _ => None,
    }
    .ok_or(ExecutionError::Response)?;
    replace_json_path(child, tail, replacement)
}

pub(super) fn deep_merge_json(target: &mut Value, source: &Value) {
    if let Value::Object(source_object) = source
        && let Value::Object(target_object) = target
    {
        for (key, value) in source_object {
            if let Some(existing) = target_object.get_mut(key) {
                deep_merge_json(existing, value);
            } else {
                target_object.insert(key.clone(), value.clone());
            }
        }
        return;
    }
    *target = source.clone();
}
