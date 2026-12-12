//! Placeholder partitions for preflight: what a template reading a parent slice or an object
//! partition value finds there.
use super::{Partition, StreamSlots};
use serde_json::{Map, Value};

/// The `parent_slice` a child's slice carries when its parent is itself partitioned: the
/// parent's own partition fields, each read as a placeholder (the CDK nests it further).
pub(super) fn parent_slice_placeholder(
    streams: &StreamSlots,
    routers: &[&Partition],
    depth: usize,
) -> Option<Value> {
    if depth > 8 {
        return None;
    }
    let mut slice = Map::new();
    for router in routers {
        let Partition::Parent { index, others, .. } = router else {
            continue;
        };
        for parent in std::iter::once(index).chain(others.iter().map(|(i, _)| i)) {
            let Some(partition) = streams.get(*parent).and_then(|s| s.partition.as_ref()) else {
                continue;
            };
            let parent_routers: Vec<&Partition> = partition.routers();
            for field in parent_routers.iter().filter_map(|r| r.field()) {
                slice.insert(field.to_owned(), "0".into());
            }
            if let Some(Value::Object(nested)) =
                parent_slice_placeholder(streams, &parent_routers, depth + 1)
            {
                slice.insert(
                    crate::expression::PARENT_SLICE.to_owned(),
                    Value::Object(nested),
                );
            }
        }
    }
    (!slice.is_empty()).then_some(Value::Object(slice))
}

/// Make `a.b.c` readable in a placeholder partition: objects down the path, `"0"` at the end.
pub(super) fn nest_placeholder(partition: &mut Map<String, Value>, path: &str) {
    let mut names = path.split('.').peekable();
    let mut slot = partition;
    while let Some(name) = names.next() {
        if names.peek().is_none() {
            slot.entry(name).or_insert_with(|| "0".into());
            return;
        }
        let entry = slot
            .entry(name)
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        let Value::Object(next) = entry else { return };
        slot = next;
    }
}

/// What a parent's extra field reads as offline: a value, or under a grouping router the list of
/// its values over the group.
pub(super) fn extra_placeholder(grouped: bool) -> Value {
    if grouped {
        Value::Array(vec!["0".into()])
    } else {
        Value::from("0")
    }
}
