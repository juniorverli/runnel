//! Partition routers of a stream: list, substream (one or several parents) and the cross
//! product of a list of routers.
use super::compile_common::{fields_of, optional_option, static_name, string};
use super::cursor::Partition;
use super::{ExecutionError, Result};
use crate::expression::{Context, Template, scalar};
use serde_json::Value;

/// The most routers whose cross product one stream may read.
pub(super) const MAX_PRODUCT_ROUTERS: usize = 4;

/// One partition router of a stream.
pub(super) fn compile_router(
    p: &Value,
    context: &Context<'_>,
    descriptors: &[crate::validation::StreamDescriptor],
    declarations: &[Value],
) -> Result<Option<Partition>> {
    Ok(match p["type"].as_str() {
        Some("ListPartitionRouter") => {
            fields_of(p, "ListPartitionRouter")?;
            let values = partition_values(p, context)?;
            for v in &values {
                scalar(v)?;
            }
            Some(Partition::List {
                values,
                field: static_name(p, "cursor_field")?,
                option: optional_option(p, "request_option")?,
            })
        }
        Some("GroupingPartitionRouter") => {
            fields_of(p, "GroupingPartitionRouter")?;
            let group_size = p["group_size"]
                .as_u64()
                .and_then(|size| usize::try_from(size).ok())
                .filter(|size| *size > 0 && *size <= 10_000)
                .ok_or(ExecutionError::Configuration)?;
            let deduplicate = match p.get("deduplicate") {
                None | Some(Value::Bool(true)) => true,
                Some(Value::Bool(false)) => false,
                Some(_) => return Err(ExecutionError::Configuration),
            };
            let underlying = &p["underlying_partition_router"];
            match underlying["type"].as_str() {
                Some("ListPartitionRouter") => {
                    fields_of(underlying, "ListPartitionRouter")?;
                    let values = partition_values(underlying, context)?;
                    if values.len() > 10_000 {
                        return Err(ExecutionError::Budget);
                    }
                    for value in &values {
                        super::compile_properties::partition_scalar(value)?;
                    }
                    Some(Partition::List {
                        values: super::compile_properties::group_partitions(
                            values,
                            group_size,
                            deduplicate,
                        )?,
                        field: static_name(underlying, "cursor_field")?,
                        option: optional_option(underlying, "request_option")?,
                    })
                }
                Some("SubstreamPartitionRouter") => {
                    fields_of(underlying, "SubstreamPartitionRouter")?;
                    let parents = underlying["parent_stream_configs"]
                        .as_array()
                        .filter(|parents| (1..=MAX_PARENTS).contains(&parents.len()))
                        .ok_or(ExecutionError::Unsupported)?;
                    let (field, option, links, extras) =
                        parent_links(parents, descriptors, declarations)?;
                    Some(Partition::ParentGrouped {
                        index: links[0].0,
                        key: links[0].1.clone(),
                        field,
                        option,
                        group_size,
                        deduplicate,
                        others: links[1..].to_vec(),
                        extras,
                    })
                }
                _ => Err(ExecutionError::Unsupported)?,
            }
        }
        Some("SubstreamPartitionRouter") => {
            fields_of(p, "SubstreamPartitionRouter")?;
            let parents = p["parent_stream_configs"]
                .as_array()
                .filter(|parents| (1..=MAX_PARENTS).contains(&parents.len()))
                .ok_or(ExecutionError::Unsupported)?;
            let (field, option, links, extras) = parent_links(parents, descriptors, declarations)?;
            // Honoured for one parent; with several, every parent is read in full.
            let incremental_dependency = parents.len() == 1
                && parents[0].get("incremental_dependency") == Some(&Value::Bool(true));
            Some(Partition::Parent {
                index: links[0].0,
                key: links[0].1.clone(),
                field,
                option,
                others: links[1..].to_vec(),
                extras,
                incremental_dependency,
            })
        }
        _ => return Err(ExecutionError::Unsupported),
    })
}

/// `partition_concurrency` of a retriever: how many partitions the stream reads at once, from 1
/// (one after the other, the default) to the run's worker limit. It needs a partition router.
pub(super) fn partition_concurrency(retriever: &Value, partitioned: bool) -> Result<usize> {
    match retriever.get("partition_concurrency") {
        None => Ok(1),
        Some(value) if partitioned => value
            .as_u64()
            .and_then(|level| usize::try_from(level).ok())
            .filter(|level| (1..=super::concurrency::MAX_RUN_CONCURRENCY).contains(level))
            .ok_or(ExecutionError::Configuration),
        Some(_) => Err(ExecutionError::Configuration),
    }
}

/// `ListPartitionRouter.values`: a list written in the manifest, or a template that
/// evaluates to one.
///
/// The list is never empty (a stream with no partition would read nothing and say nothing), has at
/// most 10,000 values, and every value is a string or a number.
pub(super) fn partition_values(router: &Value, context: &Context<'_>) -> Result<Vec<Value>> {
    let values = match router.get("values") {
        Some(Value::Array(items)) => items.clone(),
        _ => Template::parse(&string(router, "values")?)?
            .value(context)?
            .as_array()
            .cloned()
            .ok_or(ExecutionError::Configuration)?,
    };
    if values.len() > 10_000 {
        return Err(ExecutionError::Budget);
    }
    if values.is_empty()
        || !values
            .iter()
            .all(|value| matches!(value, Value::String(_) | Value::Number(_)))
    {
        return Err(ExecutionError::Configuration);
    }
    Ok(values)
}

/// The parents of a `SubstreamPartitionRouter`, in order: the field and request option they
/// all fill, and each parent's stream index and key. Every parent's partitions are one
/// stream of slices, so they must land in the same field and request option.
/// The field and request option every parent fills, each parent's `(stream index, key)`, and
/// each parent's `extra_fields` paths.
pub(super) type ParentLinks = (
    String,
    Option<super::request::OptionField>,
    Vec<(usize, String)>,
    Vec<Vec<Vec<String>>>,
);

/// A parent's `extra_fields`: up to 16 paths into the parent record, each of up to 8 names.
fn extra_field_paths(parent: &Value) -> Result<Vec<Vec<String>>> {
    let paths = match parent.get("extra_fields") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(paths)) if paths.len() <= 16 => paths,
        Some(_) => return Err(ExecutionError::Configuration),
    };
    paths
        .iter()
        .map(|path| {
            path.as_array()
                .filter(|parts| (1..=8).contains(&parts.len()))
                .ok_or(ExecutionError::Configuration)?
                .iter()
                .map(|part| {
                    part.as_str()
                        .filter(|part| {
                            !part.is_empty()
                                && part.len() <= 64
                                && !part.contains(['{', '}', '*'])
                                && !part.chars().any(char::is_control)
                        })
                        .map(str::to_owned)
                        .ok_or(ExecutionError::Configuration)
                })
                .collect()
        })
        .collect()
}

pub(super) fn parent_links(
    parents: &[Value],
    descriptors: &[crate::validation::StreamDescriptor],
    declarations: &[Value],
) -> Result<ParentLinks> {
    let mut links = Vec::with_capacity(parents.len());
    let mut fields_seen = Vec::with_capacity(parents.len());
    let mut extras = Vec::with_capacity(parents.len());
    for parent in parents {
        fields_of(parent, "ParentStreamConfig")?;
        extras.push(extra_field_paths(parent)?);
        match parent.get("incremental_dependency") {
            None | Some(Value::Bool(_)) => {}
            Some(_) => return Err(ExecutionError::Configuration),
        }
        let descriptor =
            crate::stream_descriptor(&parent["stream"]).ok_or(ExecutionError::Configuration)?;
        let index = descriptors
            .iter()
            .position(|d| d == &descriptor)
            .ok_or(ExecutionError::Configuration)?;
        if without_nested_parents(&parent["stream"]) != without_nested_parents(&declarations[index])
        {
            return Err(ExecutionError::Configuration);
        }
        links.push((index, static_name(parent, "parent_key")?));
        fields_seen.push((
            static_name(parent, "partition_field")?,
            parent.get("request_option"),
        ));
    }
    if fields_seen.iter().any(|seen| seen != &fields_seen[0]) {
        return Err(ExecutionError::Unsupported);
    }
    Ok((
        fields_seen[0].0.clone(),
        optional_option(&parents[0], "request_option")?,
        links,
        extras,
    ))
}

/// The most parent streams one substream router may read.
pub(super) const MAX_PARENTS: usize = 8;

/// A stream with the parents of its own routers cut out. An inline parent that
/// has inline parents of its own is copied before those are lifted into their own entries, so
/// the two copies differ only there; each of those parents is compiled and checked as a stream
/// of its own.
fn without_nested_parents(stream: &Value) -> Value {
    let mut stream = stream.clone();
    let routers = stream
        .get_mut("retriever")
        .and_then(|retriever| retriever.get_mut("partition_router"));
    let routers = match routers {
        Some(Value::Array(routers)) => routers.iter_mut().collect::<Vec<_>>(),
        Some(other) => vec![other],
        None => Vec::new(),
    };
    for router in routers {
        if let Some(Value::Array(parents)) = router.get_mut("parent_stream_configs") {
            for parent in parents {
                if let Some(nested) = parent.get_mut("stream") {
                    *nested = Value::Null;
                }
            }
        }
    }
    stream
}
