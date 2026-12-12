//! A parent stream written inline in a `SubstreamPartitionRouter` that no entry of `streams`
//! declares (or declares differently): the CDK builds it from the inline definition and never
//! lists it. Compilation reads parents by stream index, so each such parent becomes one more
//! entry of the compiled list, reachable only from the router that names it. The catalog,
//! discovery and validation read the source as written and never see these entries.
use super::{ExecutionError, Result};
use serde_json::Value;
use std::borrow::Cow;

/// More inline parents than this is not a manifest anyone wrote by hand.
const MAX_HIDDEN: usize = 64;

/// Incremental dependency state keys include a parent's compiled name. Preserve the historical
/// alias sequence for any graph that may use such keys, including unrecognized flag values that
/// the compiler will subsequently reject.
fn uses_incremental_dependency(value: &Value) -> bool {
    fn router_uses_dependency(router: &Value) -> bool {
        if let Some(routers) = router.as_array() {
            return routers.iter().any(router_uses_dependency);
        }
        let Some(router) = router.as_object() else {
            return false;
        };
        if router
            .get("parent_stream_configs")
            .and_then(Value::as_array)
            .is_some_and(|parents| {
                parents.iter().any(|parent| {
                    parent
                        .get("incremental_dependency")
                        .is_some_and(|flag| flag != &Value::Bool(false))
                        || parent
                            .get("stream")
                            .is_some_and(uses_incremental_dependency)
                })
            })
        {
            return true;
        }
        router
            .get("underlying_partition_router")
            .is_some_and(router_uses_dependency)
    }
    value
        .get("retriever")
        .and_then(|retriever| retriever.get("partition_router"))
        .is_some_and(router_uses_dependency)
        || ["full_refresh_stream", "incremental_stream"]
            .iter()
            .any(|branch| value.get(branch).is_some_and(uses_incremental_dependency))
}

pub(super) fn with_hidden_parents(source: &Value) -> Result<Cow<'_, Value>> {
    let Some(declared) = source.get("streams").and_then(Value::as_array) else {
        return Ok(Cow::Borrowed(source));
    };
    if declared.iter().any(uses_incremental_dependency) {
        // Existing dependency checkpoints name their parent by its legacy alias. Keep that
        // expansion unchanged whenever it fits, including its numbering of repeated parents.
        // If it exceeded the bound, this graph could not previously compile or commit state.
        // Retry with equivalent-parent reuse, still bounding the number of distinct parents.
        return match normalize(source, false) {
            Err(ExecutionError::Budget) => normalize(source, true),
            result => result,
        };
    }
    normalize(source, true)
}

fn normalize(source: &Value, deduplicate: bool) -> Result<Cow<'_, Value>> {
    let Some(declared) = source.get("streams").and_then(Value::as_array) else {
        return Ok(Cow::Borrowed(source));
    };
    let mut streams = declared.clone();
    // A hidden declaration may be renamed to avoid a visible stream's name. Keep its original
    // complete declaration as its identity: comparing a later inline parent with the renamed
    // copy alone would create another hidden stream for every child that uses it.
    let mut originals: Vec<(Value, usize)> = if deduplicate {
        declared
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, stream)| (stream, index))
            .collect()
    } else {
        Vec::new()
    };
    let mut hidden = 0usize;
    let mut position = 0;
    while position < streams.len() {
        let mut stream = streams[position].clone();
        let mut added: Vec<Value> = Vec::new();
        for_each_parent(&mut stream, &mut |parent| {
            let inline = parent["stream"].clone();
            if deduplicate
                && let Some((_, index)) = originals.iter().find(|(original, _)| *original == inline)
            {
                // A declaration inserted during this stream's visit is still in `added`.
                // References to a processed declaration may contain normalized nested parents;
                // its name and own fields remain the same, and the compiler checks each nested
                // parent separately.
                parent["stream"] = if *index < streams.len() {
                    streams[*index].clone()
                } else {
                    added[*index - streams.len()].clone()
                };
                return Ok(());
            }
            if !deduplicate && (streams.contains(&inline) || added.contains(&inline)) {
                return Ok(());
            }
            hidden += 1;
            if hidden > MAX_HIDDEN {
                return Err(ExecutionError::Budget);
            }
            let mut copy = inline.clone();
            // Another stream may already own the name; the copy is its own stream.
            let taken = |name: &str| {
                streams
                    .iter()
                    .chain(&added)
                    .any(|s| s.get("name").and_then(Value::as_str) == Some(name))
            };
            if let Some(name) = copy.get("name").and_then(Value::as_str)
                && taken(name)
            {
                let namespace = copy.get("namespace").and_then(Value::as_str);
                let occupied = streams
                    .iter()
                    .chain(&added)
                    .filter(|stream| stream.get("namespace").and_then(Value::as_str) == namespace)
                    .filter_map(|stream| stream.get("name").and_then(Value::as_str))
                    .collect::<std::collections::BTreeSet<_>>();
                let base = format!("{name}__parent_{hidden}");
                let mut renamed = base.clone();
                let mut suffix = 0usize;
                while occupied.contains(renamed.as_str()) {
                    suffix += 1;
                    renamed = format!("{base}_{suffix}");
                }
                copy["name"] = Value::String(renamed);
            }
            parent["stream"] = copy.clone();
            if deduplicate {
                originals.push((inline, streams.len() + added.len()));
            }
            added.push(copy);
            Ok(())
        })?;
        streams[position] = stream;
        streams.extend(added);
        position += 1;
    }
    if hidden == 0 {
        return Ok(Cow::Borrowed(source));
    }
    let mut owned = source.clone();
    owned["streams"] = Value::Array(streams);
    Ok(Cow::Owned(owned))
}

/// Every `ParentStreamConfig` of the stream's own routers (a nested parent is visited when its
/// own entry is).
fn for_each_parent(
    stream: &mut Value,
    visit: &mut dyn FnMut(&mut Value) -> Result<()>,
) -> Result<()> {
    let Some(router) = stream
        .get_mut("retriever")
        .and_then(|retriever| retriever.get_mut("partition_router"))
    else {
        return Ok(());
    };
    let routers = match router {
        Value::Array(routers) => routers.iter_mut().collect::<Vec<_>>(),
        other => vec![other],
    };
    for router in routers {
        if let Some(Value::Array(parents)) = router.get_mut("parent_stream_configs") {
            for parent in parents {
                if parent.get("stream").is_some_and(Value::is_object) {
                    visit(parent)?;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/execution/hidden_parents/tests.rs"]
mod tests;
