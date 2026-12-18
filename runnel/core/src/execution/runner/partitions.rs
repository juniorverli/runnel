//! The partition values a stream's routers yield: the keys of a list or of parent-stream
//! records, with the extra fields a parent copies into each slice.
use super::super as execution;
use super::Runner;
use super::parent_rows::ParentRows;
use execution::cursor::Partition;
use execution::limits::{OBJECT_MAP, allocated_bytes};
use execution::{Clock, ExecutionError, HttpPort, RecordSink, Result};
use serde_json::{Map, Value};
use std::sync::Arc;

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Construct ordinary parent slices on demand, sharing the already budgeted parent rows.
    /// Validate the entire input first so a missing key still fails before child requests.
    pub(super) fn lazy_parent_router(&mut self, router: &Partition) -> Result<RouterValues> {
        let Partition::Parent {
            index,
            key,
            field,
            others,
            extras,
            ..
        } = router
        else {
            return Err(ExecutionError::Unsupported);
        };
        let mut sources = Vec::new();
        let mut len = 0usize;
        let mut largest = 0usize;
        for (position, (index, key)) in std::iter::once((index, key))
            .chain(others.iter().map(|(index, key)| (index, key)))
            .enumerate()
        {
            let rows = self.parent_rows(*index)?;
            let paths = extras.get(position).cloned().unwrap_or_default();
            for row in rows.rows() {
                largest = largest.max(parent_slice_bytes(row, key, &paths)?);
            }
            len = len.saturating_add(rows.len());
            if len > self.limits.partitions {
                return Err(self.usage.note_fan_out_refusal());
            }
            sources.push(ParentSource {
                rows,
                key: key.clone(),
                paths,
            });
        }
        Ok(RouterValues {
            field: field.clone(),
            values: RouterStorage::Parents {
                sources,
                len,
                largest,
            },
        })
    }

    /// The values one single router yields, each with the extra fields of the parent record it
    /// came from (empty for a list or a grouped parent), and the config field they fill.
    #[allow(clippy::type_complexity)]
    pub(super) fn router_values(
        &mut self,
        router: &Partition,
    ) -> Result<(Vec<(Value, Map<String, Value>)>, String)> {
        let (values, field): (Vec<(Value, Map<String, Value>)>, _) = match router {
            Partition::Product(_) => return Err(ExecutionError::Unsupported),
            Partition::List { values, field, .. } => (
                values
                    .iter()
                    .map(|value| (value.clone(), Map::new()))
                    .collect(),
                field,
            ),
            Partition::Parent {
                index,
                key,
                field,
                others,
                extras,
                ..
            } => {
                let mut values = Vec::new();
                for (position, (parent_index, parent_key)) in std::iter::once((index, key))
                    .chain(others.iter().map(|(i, k)| (i, k)))
                    .enumerate()
                {
                    let paths = extras.get(position).map_or(&[][..], Vec::as_slice);
                    let records = self.parent_rows(*parent_index)?;
                    for record in records.rows() {
                        values.push(parent_slice(record, parent_key, paths)?);
                    }
                    if values.len() > self.limits.partitions {
                        return Err(self.usage.note_fan_out_refusal());
                    }
                }
                (values, field)
            }
            Partition::ParentGrouped {
                index,
                key,
                field,
                group_size,
                deduplicate,
                others,
                extras,
                ..
            } => {
                let mut values = Vec::new();
                // What each key's first parent record carries for the `extra_fields` paths.
                let mut carried: std::collections::BTreeMap<String, Map<String, Value>> =
                    std::collections::BTreeMap::new();
                for (position, (parent_index, parent_key)) in std::iter::once((index, key))
                    .chain(others.iter().map(|(i, k)| (i, k)))
                    .enumerate()
                {
                    let paths = extras.get(position).map_or(&[][..], Vec::as_slice);
                    let records = self.parent_rows(*parent_index)?;
                    for record in records.rows() {
                        let value = record
                            .get(parent_key)
                            .cloned()
                            .ok_or(ExecutionError::Response)?;
                        let mut extra = Map::new();
                        for path in paths {
                            let found = path.iter().try_fold(record, |value, name| {
                                value.as_object().and_then(|object| object.get(name))
                            });
                            extra.insert(path.join("."), found.cloned().unwrap_or(Value::Null));
                        }
                        carried.entry(value.to_string()).or_insert(extra);
                        values.push(value);
                    }
                    if values.len() > self.limits.partitions {
                        return Err(self.usage.note_fan_out_refusal());
                    }
                }
                (
                    execution::compile_properties::group_partitions(
                        values,
                        *group_size,
                        *deduplicate,
                    )?
                    .into_iter()
                    .map(|group| {
                        // Each extra path reads as the list of its values over the group.
                        let mut extra = Map::new();
                        for value in group.as_array().into_iter().flatten() {
                            if let Some(found) = carried.get(&value.to_string()) {
                                for (path, item) in found {
                                    if let Some(items) = extra
                                        .entry(path.clone())
                                        .or_insert_with(|| Value::Array(Vec::new()))
                                        .as_array_mut()
                                    {
                                        items.push(item.clone());
                                    }
                                }
                            }
                        }
                        (group, extra)
                    })
                    .collect(),
                    field,
                )
            }
        };
        if values.len() > self.limits.partitions {
            return Err(self.usage.note_fan_out_refusal());
        }
        Ok((values, field.clone()))
    }
}

/// The cross product of a stream's partition routers, generated one partition at a time. The
/// first router is the outermost, as before; nothing but each router's own values is held, so
/// the product costs the sum of its factors, not their product.
pub(super) struct PartitionProduct {
    routers: Vec<RouterValues>,
}

/// The values one router yields for its config field, each with the extra fields of the parent
/// record it came from.
pub(super) struct RouterValues {
    pub(super) field: String,
    pub(super) values: RouterStorage,
}

pub(super) enum RouterStorage {
    Materialized(Vec<(Value, Map<String, Value>)>),
    Parents {
        sources: Vec<ParentSource>,
        len: usize,
        largest: usize,
    },
}

pub(super) struct ParentSource {
    rows: Arc<ParentRows>,
    key: String,
    paths: Vec<Vec<String>>,
}

pub(super) fn parent_slice(
    row: &Value,
    key: &str,
    paths: &[Vec<String>],
) -> Result<(Value, Map<String, Value>)> {
    let value = row.get(key).cloned().ok_or(ExecutionError::Response)?;
    let mut extra = Map::new();
    if let Some(slice) = row.get(crate::expression::PARENT_SLICE_TAG) {
        extra.insert(crate::expression::PARENT_SLICE.into(), slice.clone());
    }
    for path in paths {
        let found = path.iter().try_fold(row, |value, name| {
            value.as_object().and_then(|object| object.get(name))
        });
        if let Some(found) = found {
            extra.insert(path.join("."), found.clone());
        }
    }
    Ok((value, extra))
}

fn slice_bytes(value: &Value, extra: &Map<String, Value>) -> usize {
    OBJECT_MAP
        .bytes(extra.len())
        .saturating_add(execution::retained_value_bytes(value))
        .saturating_add(
            extra
                .iter()
                .map(|(name, field)| {
                    allocated_bytes(name.capacity())
                        .saturating_add(execution::retained_value_bytes(field))
                })
                .fold(0usize, usize::saturating_add),
        )
}

fn parent_slice_bytes(row: &Value, key: &str, paths: &[Vec<String>]) -> Result<usize> {
    let value = row.get(key).ok_or(ExecutionError::Response)?;
    let mut bytes = execution::retained_value_bytes(value);
    let mut entries = 0usize;
    if let Some(slice) = row.get(crate::expression::PARENT_SLICE_TAG) {
        entries += 1;
        bytes = bytes.saturating_add(
            allocated_bytes(crate::expression::PARENT_SLICE.len())
                .saturating_add(execution::retained_value_bytes(slice)),
        );
    }
    for path in paths {
        if let Some(found) = path.iter().try_fold(row, |value, name| {
            value.as_object().and_then(|object| object.get(name))
        }) {
            let name_len = path
                .iter()
                .map(String::len)
                .fold(0usize, usize::saturating_add)
                .saturating_add(path.len().saturating_sub(1));
            entries = entries.saturating_add(1);
            bytes = bytes.saturating_add(
                allocated_bytes(name_len).saturating_add(execution::retained_value_bytes(found)),
            );
        }
    }
    Ok(bytes.saturating_add(OBJECT_MAP.bytes(entries)))
}

impl RouterStorage {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Materialized(values) => values.len(),
            Self::Parents { len, .. } => *len,
        }
    }

    fn pick(&self, mut index: usize) -> (Value, Map<String, Value>) {
        match self {
            Self::Materialized(values) => values[index].clone(),
            Self::Parents { sources, .. } => {
                for source in sources {
                    if index < source.rows.len() {
                        return parent_slice(
                            &source.rows.rows()[index],
                            &source.key,
                            &source.paths,
                        )
                        .expect("parent keys were validated before executing partitions");
                    }
                    index -= source.rows.len();
                }
                unreachable!("partition index is in range")
            }
        }
    }
}

impl PartitionProduct {
    pub(super) fn new(routers: Vec<RouterValues>) -> Self {
        Self { routers }
    }

    /// How many partitions the product has: none when any router yielded nothing.
    pub(super) fn len(&self) -> usize {
        self.routers.iter().fold(1usize, |len, router| {
            len.saturating_mul(router.values.len())
        })
    }

    /// The `ordinal`-th partition: the last router varies fastest.
    pub(super) fn partition(&self, mut ordinal: usize) -> Map<String, Value> {
        let mut picks = vec![0usize; self.routers.len()];
        for (pick, router) in picks.iter_mut().zip(&self.routers).rev() {
            let width = router.values.len().max(1);
            *pick = ordinal % width;
            ordinal /= width;
        }
        let mut partition = Map::new();
        for (router, pick) in self.routers.iter().zip(picks) {
            let (value, mut extra) = router.values.pick(pick);
            partition.insert(router.field.clone(), value);
            if let Some(slice) = extra.remove(crate::expression::PARENT_SLICE) {
                partition.insert(crate::expression::PARENT_SLICE.into(), slice);
            }
            if !extra.is_empty() {
                // The extras of every router of a product share one object, outside the
                // partition's identity.
                let slot = partition
                    .entry(crate::expression::EXTRA_FIELDS)
                    .or_insert_with(|| Value::Object(Map::new()));
                if let Value::Object(merged) = slot {
                    merged.extend(extra);
                }
            }
        }
        partition
    }

    /// Estimate factor metadata and peak temporary space to construct and identify one partition.
    /// Parent rows are shared and charged separately to the parent-row budget.
    /// Two slices allow for overlapping partition and identity clones. This does not account
    /// for the canonicalizer's intermediate buffers or the resolved partition-key set.
    pub(super) fn retained_bytes(&self) -> usize {
        let structural = allocated_bytes(
            self.routers
                .capacity()
                .saturating_mul(std::mem::size_of::<RouterValues>()),
        )
        .saturating_add(allocated_bytes(
            self.routers
                .len()
                .saturating_mul(std::mem::size_of::<usize>()),
        ))
        .saturating_add(
            OBJECT_MAP
                .bytes(self.routers.len().saturating_add(2))
                .saturating_mul(2),
        )
        .saturating_add(allocated_bytes(crate::expression::EXTRA_FIELDS.len()).saturating_mul(2))
        .saturating_add(allocated_bytes(crate::expression::PARENT_SLICE.len()).saturating_mul(2));
        self.routers
            .iter()
            .map(|router| {
                let field = allocated_bytes(router.field.capacity()).saturating_mul(2);
                match &router.values {
                    RouterStorage::Materialized(values) => {
                        let held = values
                            .iter()
                            .map(|(value, extra)| slice_bytes(value, extra))
                            .fold(0usize, usize::saturating_add);
                        let max = values
                            .iter()
                            .map(|(value, extra)| slice_bytes(value, extra))
                            .max()
                            .unwrap_or(0);
                        field
                            .saturating_add(allocated_bytes(
                                values.capacity().saturating_mul(std::mem::size_of::<(
                                    Value,
                                    Map<String, Value>,
                                )>(
                                )),
                            ))
                            .saturating_add(held)
                            .saturating_add(max.saturating_mul(2))
                    }
                    RouterStorage::Parents {
                        sources, largest, ..
                    } => {
                        let metadata = sources.iter().fold(
                            allocated_bytes(
                                sources
                                    .capacity()
                                    .saturating_mul(std::mem::size_of::<ParentSource>()),
                            ),
                            |total, source| {
                                let paths = source.paths.iter().fold(
                                    allocated_bytes(
                                        source
                                            .paths
                                            .capacity()
                                            .saturating_mul(std::mem::size_of::<Vec<String>>()),
                                    ),
                                    |total, path| {
                                        path.iter().fold(
                                            total.saturating_add(allocated_bytes(
                                                path.capacity()
                                                    .saturating_mul(std::mem::size_of::<String>()),
                                            )),
                                            |total, part| {
                                                total.saturating_add(allocated_bytes(
                                                    part.capacity(),
                                                ))
                                            },
                                        )
                                    },
                                );
                                total
                                    .saturating_add(allocated_bytes(source.key.capacity()))
                                    .saturating_add(paths)
                            },
                        );
                        field
                            .saturating_add(metadata)
                            .saturating_add(largest.saturating_mul(2))
                    }
                }
            })
            .fold(structural, usize::saturating_add)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/partitions/tests.rs"]
mod tests;
