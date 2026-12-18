//! A destination's output per stream: the mapper, writer schema and output identity each
//! selected stream is written with. A GCS destination's `stream_schemas` gives a stream its
//! own; every other stream uses the destination's `schema`.
use super::{DestinationConfig, ExecutionPlan};
use crate::digest::sha256_hex;
use crate::mapping::{Mapper, OutputIdentity};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The longest staging directory named after a stream; a longer one keeps the index form.
const MAX_STREAM_DIR_BYTES: usize = 200;

/// The directory a stream's staged parts go under in a run's attempt: the one `dirs` names it
/// (`stream=<name>`), or `stream-NNNNN` after its index.
pub fn stream_dir(dirs: &BTreeMap<usize, String>, stream_index: usize) -> String {
    dirs.get(&stream_index)
        .cloned()
        .unwrap_or_else(|| format!("stream-{stream_index:05}"))
}

/// `stream=<name>`, or `stream=<namespace>.<name>`, each percent-encoded outside
/// `[A-Za-z0-9_-]`: one path segment, unique per stream key.
pub fn named_stream_dir(namespace: Option<&str>, name: &str) -> String {
    let encode = |text: &str| {
        text.bytes()
            .map(|byte| match byte {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' => (byte as char).to_string(),
                _ => format!("%{byte:02X}"),
            })
            .collect::<String>()
    };
    match namespace {
        Some(namespace) => format!("stream={}.{}", encode(namespace), encode(name)),
        None => format!("stream={}", encode(name)),
    }
}

/// A deliberately narrow schema subset: no value-bearing defaults or annotations.
fn minimal_normalization_schema(schema: &Value) -> bool {
    let Some(object) = schema.as_object() else {
        return false;
    };
    object.iter().all(|(key, value)| match key.as_str() {
        "type" => {
            let valid = |kind: &str| {
                matches!(
                    kind,
                    "object" | "array" | "string" | "number" | "integer" | "boolean" | "null"
                )
            };
            value.as_str().is_some_and(valid)
                || value.as_array().is_some_and(|kinds| {
                    !kinds.is_empty() && kinds.iter().all(|v| v.as_str().is_some_and(valid))
                })
        }
        "properties" => value
            .as_object()
            .is_some_and(|properties| properties.values().all(minimal_normalization_schema)),
        "required" => value
            .as_array()
            .is_some_and(|items| items.iter().all(Value::is_string)),
        "items" => minimal_normalization_schema(value),
        _ => false,
    })
}

/// Canonicalize only transform fields consumed by the supported compiler subset.
fn composition_transformations(value: &Value) -> super::Result<Value> {
    let transforms = value
        .as_array()
        .ok_or(super::ExecutionError::Configuration)?;
    let mut clean = Vec::with_capacity(transforms.len());
    for transform in transforms {
        match transform.get("type").and_then(Value::as_str) {
            Some("FieldRemove") => clean.push(json!({
                "type": "FieldRemove", "field_pointers": transform.get("field_pointers")
            })),
            Some("FieldAdd") => {
                let fields = transform
                    .get("fields")
                    .and_then(Value::as_array)
                    .ok_or(super::ExecutionError::Configuration)?;
                let fields = fields
                    .iter()
                    .map(|field| {
                        json!({
                            "path": field.get("path"), "value": field.get("value"),
                            "value_type": field.get("value_type")
                        })
                    })
                    .collect::<Vec<_>>();
                clean.push(json!({"type":"FieldAdd", "fields": fields, "condition":transform.get("condition")}));
            }
            _ => return Err(super::ExecutionError::Configuration),
        }
    }
    Ok(Value::Array(clean))
}

/// The scope of a child is derived from static substream routers and the
/// records of their parents. Refuse unbound parent-side transformations and
/// stateful or computed routers, including in nested parent chains.
fn scope_graph_safe(
    plan: &ExecutionPlan,
    index: usize,
    seen: &mut Vec<usize>,
    selected: bool,
) -> bool {
    if seen.contains(&index) {
        return false;
    }
    let Some(stream) = plan.streams.get(index) else {
        return false;
    };
    if stream.dynamic_schema.is_some()
        || plan.delegated_incremental.contains_key(&index)
        || stream.transformations.iter().any(|t| {
            !t.partition_parent_composition_safe()
                && !(selected && t.partition_scope_composition_safe())
        })
        || stream
            .record_filter
            .as_ref()
            .is_some_and(|f| !f.partition_record_filter())
        || (!matches!(
            stream.schema_normalization,
            super::plan::SchemaNormalization::None
        ) && stream
            .schema_document
            .as_deref()
            .is_none_or(|s| !minimal_normalization_schema(s)))
    {
        return false;
    }
    seen.push(index);
    let safe = match &stream.partition {
        None => true,
        Some(
            router @ super::cursor::Partition::Parent {
                incremental_dependency,
                ..
            },
        ) => {
            (!incremental_dependency || plan.checkpoint_parent(stream).is_some())
                && router
                    .parent_indices()
                    .into_iter()
                    .all(|parent| scope_graph_safe(plan, parent, seen, false))
        }
        _ => false,
    };
    seen.pop();
    safe
}

impl DestinationConfig {
    /// The explicit stream mode, or the historical destination-wide mode.
    pub fn write_mode_of(&self, stream_index: usize) -> super::WriteMode {
        self.stream_overrides
            .get(&stream_index)
            .and_then(|value| value.write_mode)
            .unwrap_or(self.write_mode)
    }

    /// The stream's date rule; an explicit null disables the destination-wide rule.
    pub fn date_partitioning_of(
        &self,
        stream_index: usize,
    ) -> Option<&crate::date_partitioning::DatePartitionPolicy> {
        self.stream_overrides
            .get(&stream_index)
            .and_then(|value| value.date_partitioning.as_ref())
            .map_or(self.date_partitioning.as_ref(), Option::as_ref)
    }

    /// The writer schema a stream's objects are encoded with.
    pub fn schema_of(&self, stream_index: usize) -> &Value {
        self.stream_schemas
            .get(&stream_index)
            .unwrap_or(&self.schema)
    }
}

impl ExecutionPlan {
    /// Conservative admission for a source-independent rewrite of a selected
    /// stream. The caller also checks that the source has no dynamic origin.
    pub fn repartition_source_is_static_and_untransformed(&self, index: usize) -> bool {
        if self.source_document_plan.is_some()
            || self.requires_dynamic_resolution
            || !self.selected.contains(&index)
        {
            return false;
        }
        let Some(stream) = self.streams.get(index) else {
            return false;
        };
        stream.dynamic_schema.is_none()
            && stream.schema_document.is_some()
            && stream.transformations.is_empty()
            && matches!(
                stream.schema_normalization,
                super::plan::SchemaNormalization::None
            )
            && stream.record_filter.is_none()
            && !self.delegated_incremental.contains_key(&index)
    }
    /// Stage each stream's parts under a directory named after it (see [`stream_dir`]).
    pub(crate) fn name_stream_dirs(&mut self) {
        let streams = self.discover_streams_by_index();
        let Some(destination) = self.destination.as_mut() else {
            return;
        };
        for (index, stream) in streams {
            let dir = named_stream_dir(stream.namespace.as_deref(), &stream.name);
            if dir.len() <= MAX_STREAM_DIR_BYTES {
                destination.stream_dirs.insert(index, dir);
            }
        }
    }

    pub fn destination(&self) -> Option<&DestinationConfig> {
        self.destination.as_ref()
    }

    pub(crate) fn date_partitioning_of(
        &self,
        index: usize,
    ) -> Option<&crate::date_partitioning::DatePartitionPolicy> {
        self.destination.as_ref()?.date_partitioning_of(index)
    }

    /// Check only schemas that can supply a selected stream's output, including
    /// either branch of a state-delegating stream.
    pub(crate) fn selected_partitioned_source_schema_has_property(&self, name: &str) -> bool {
        let declares = |schema: &Value| {
            schema
                .get("properties")
                .and_then(Value::as_object)
                .is_some_and(|properties| properties.contains_key(name))
        };
        let discovered = self.discover_streams_by_index();
        self.selected.iter().any(|index| {
            self.date_partitioning_of(*index).is_some()
                && (discovered[index]
                    .json_schema
                    .as_ref()
                    .is_some_and(&declares)
                    || self.delegated_incremental.get(index).is_some_and(|branch| {
                        branch
                            .incremental
                            .schema_document
                            .as_deref()
                            .is_some_and(&declares)
                    }))
        })
    }

    /// The output identity of the destination's `schema` (the streams without one of their own).
    pub fn output_identity(&self) -> Option<OutputIdentity> {
        self.destination_identity.clone()
    }

    /// Every mapper of the plan derives a row's raw ID from the row's content (see
    /// [`Mapper::set_content_identity`]).
    pub fn set_content_record_identity(&mut self) {
        if let Some(mapper) = self.mapper.as_mut() {
            mapper.set_content_identity();
        }
        for (mapper, _) in self.stream_outputs.values_mut() {
            mapper.set_content_identity();
        }
    }

    /// With one selected stream, make that stream's output identity the destination's, as a
    /// partition composition does.
    pub(crate) fn adopt_sole_stream_identity(&mut self) {
        if let [index] = self.selected.as_slice()
            && let Some((_, identity)) = self.stream_outputs.get(index)
        {
            self.destination_identity = Some(identity.clone());
        }
    }

    /// The mapper a stream's records are written with.
    pub fn mapper_of(&self, stream_index: usize) -> Option<&Mapper> {
        self.stream_outputs
            .get(&stream_index)
            .map(|(mapper, _)| mapper)
            .or(self.mapper.as_ref())
    }

    /// The output identity a stream's view is written under.
    pub fn output_identity_of(&self, stream_index: usize) -> Option<&OutputIdentity> {
        self.stream_outputs
            .get(&stream_index)
            .map(|(_, identity)| identity)
            .or(self.destination_identity.as_ref())
    }

    /// Bind the exact supported, resolved record composition to each partitioned stream.
    /// Noncomposed streams retain their original mapper document and byte identity.
    pub(crate) fn bind_partition_composition(
        &mut self,
        source: &Value,
        pipeline: &Value,
        dynamic_origin: bool,
    ) -> super::Result<()> {
        if !self
            .selected
            .iter()
            .any(|index| self.date_partitioning_of(*index).is_some())
        {
            return Ok(());
        }
        // The effective full-refresh stream alone cannot reveal a composition in
        // a delegated incremental branch. Such a branch has no bound identity.
        if self.selected.iter().any(|index| {
            self.date_partitioning_of(*index).is_some()
                && self
                    .delegated_incremental
                    .get(index)
                    .is_some_and(|delegation| {
                        !delegation.incremental.transformations.is_empty()
                            || delegation.incremental.record_filter.is_some()
                            || !matches!(
                                delegation.incremental.schema_normalization,
                                super::plan::SchemaNormalization::None
                            )
                    })
        }) {
            return Err(super::ExecutionError::Configuration);
        }
        if self
            .selected
            .iter()
            .filter(|index| self.date_partitioning_of(**index).is_some())
            .all(|index| {
                let stream = &self.streams[*index];
                stream.transformations.is_empty()
                    && stream.record_filter.is_none()
                    && matches!(
                        stream.schema_normalization,
                        super::plan::SchemaNormalization::None
                    )
            })
        {
            return Ok(());
        }
        // Compilation appends inline-only parents as hidden streams. Rebuild
        // the same registry before indexing a selected stream's declaration.
        let normalized_source = super::hidden_parents::with_hidden_parents(source)?;
        let declarations = normalized_source
            .get("streams")
            .and_then(Value::as_array)
            .ok_or(super::ExecutionError::Configuration)?;
        if declarations.len() != self.streams.len() {
            return Err(super::ExecutionError::Configuration);
        }
        let original_declarations = source
            .get("streams")
            .and_then(Value::as_array)
            .ok_or(super::ExecutionError::Configuration)?;
        let mut bindings = Vec::new();
        for &index in &self.selected {
            if self.date_partitioning_of(index).is_none() {
                continue;
            }
            let stream = &self.streams[index];
            let declaration = original_declarations
                .get(index)
                .ok_or(super::ExecutionError::Configuration)?;
            crate::stream_descriptor(declaration).ok_or(super::ExecutionError::Configuration)?;
            let normalized = !matches!(
                stream.schema_normalization,
                super::plan::SchemaNormalization::None
            );
            let composed =
                !stream.transformations.is_empty() || stream.record_filter.is_some() || normalized;
            if !composed {
                continue;
            }
            let scope_bound = stream
                .transformations
                .iter()
                .any(|transform| !transform.partition_composition_safe());
            if dynamic_origin
                || self.delegated_incremental.contains_key(&index)
                || stream.dynamic_schema.is_some()
                || (normalized
                    && stream
                        .schema_document
                        .as_deref()
                        .is_none_or(|schema| !minimal_normalization_schema(schema)))
                || source
                    .get("dynamic_streams")
                    .is_some_and(|value| !value.as_array().is_some_and(Vec::is_empty))
                || stream
                    .transformations
                    .iter()
                    .any(|transform| !transform.partition_scope_composition_safe())
                || stream
                    .record_filter
                    .as_ref()
                    .is_some_and(|filter| !filter.partition_record_filter())
            {
                return Err(super::ExecutionError::Configuration);
            }
            if scope_bound && !scope_graph_safe(self, index, &mut Vec::new(), true) {
                return Err(super::ExecutionError::Configuration);
            }
            let selector = declaration
                .get("reader")
                .and_then(|r| r.get("record_select"));
            let record_filter = selector.and_then(|value| value.get("record_filter"));
            if record_filter
                .and_then(|value| value.get("$params"))
                .is_some_and(|value| !value.as_object().is_some_and(|map| map.is_empty()))
            {
                return Err(super::ExecutionError::Configuration);
            }
            let transformations = declaration
                .get("transformations")
                .map(composition_transformations)
                .transpose()?;
            let fragment = json!({
                "transformations": transformations,
                "record_filter": record_filter.and_then(|value| value.get("condition")),
                "source_schema_for_normalization": if normalized { stream.schema_document.as_deref() } else { None },
                "normalize": normalized,
                "transform_before_filtering": stream.transform_before_filtering,
                "pipeline_operations": Value::Null,
            });
            let canonical = crate::mapping::lossless_json(&fragment)
                .map_err(|_| super::ExecutionError::Configuration)?;
            let (composition, predecessors) = if scope_bound {
                // What the scoped output depends on is the partitions (their routers, the values
                // of a list, the fields a parent copies into the slice, the cursor scope), the
                // config and secret references its transformations read, and the composition
                // itself. Authentication, requests, pagination and retries are not in it, so an
                // edit of them keeps the committed partition outputs.
                let used_keys =
                    crate::source_identity::stream_referenced_config_keys(&fragment, true);
                let secrets = pipeline.get("secrets");
                if !secrets.is_none_or(|refs| {
                    refs.as_object().is_some_and(|refs| {
                        refs.iter()
                            .filter(|(key, _)| used_keys.contains(key.as_str()))
                            .all(|(_, value)| {
                                value
                                    .as_str()
                                    .is_some_and(crate::secret_paths::immutable_secret_reference)
                            })
                    })
                }) {
                    return Err(super::ExecutionError::Configuration);
                }
                let context = json!({
                    "partitions": self.partition_scope_of(index),
                    "parents": self.parent_composition(declarations, index),
                    "config": crate::source_identity::filter_object_keys(pipeline.get("config"), &used_keys),
                    "secrets": crate::source_identity::filter_object_keys(secrets, &used_keys),
                    "descriptor": declaration.get("name"),
                    "namespace": declaration.get("namespace"),
                    "composition": fragment,
                });
                let context = crate::mapping::lossless_json(&context)
                    .map_err(|_| super::ExecutionError::Configuration)?;
                let composition = json!({
                    "policy": "partition-scope-composition-v4",
                    "declarations_sha256": sha256_hex(context.as_bytes()),
                });
                // The forms 0.1.5 and earlier wrote: a view committed under one continues once.
                let stream_definition =
                    crate::source_identity::stream_resolved_definition(source, declaration);
                let predecessors = crate::state_identity_legacy::scope_compositions(
                    &crate::state_identity_legacy::ScopeInputs {
                        stream_definition: &stream_definition,
                        config: pipeline.get("config"),
                        secrets,
                        name: declaration.get("name"),
                        namespace: declaration.get("namespace"),
                        fragment: &fragment,
                    },
                );
                (composition, predecessors)
            } else {
                let composition = json!({
                    "policy": "partition-record-composition-v1",
                    "declarations_sha256": sha256_hex(canonical.as_bytes()),
                });
                let predecessors =
                    crate::state_identity_legacy::record_composition(&fragment, &composition)
                        .into_iter()
                        .collect();
                (composition, predecessors)
            };
            let mapper = self
                .mapper_of(index)
                .ok_or(super::ExecutionError::Configuration)?
                .clone();
            let mut identities = Vec::new();
            for predecessor in &predecessors {
                identities.push(
                    mapper
                        .clone()
                        .with_partition_composition(predecessor)
                        .map_err(|_| super::ExecutionError::Configuration)?
                        .identity(),
                );
            }
            if !identities.is_empty() {
                self.scope_tuning_predecessors.insert(index, identities);
            }
            let mapper = mapper
                .with_partition_composition(&composition)
                .map_err(|_| super::ExecutionError::Configuration)?;
            bindings.push((index, mapper));
        }
        for (index, mapper) in bindings {
            let identity = mapper.identity();
            if self.selected.len() == 1 {
                self.destination_identity = Some(identity.clone());
            }
            self.stream_outputs.insert(index, (mapper, identity));
        }
        Ok(())
    }

    /// What the parents of the stream at `index` do to the records its partitions come from: the
    /// transformations and the record filter of each, by the parent's stream key.
    fn parent_composition(&self, declarations: &[Value], index: usize) -> Value {
        let Some(partition) = self.streams[index].partition.as_ref() else {
            return Value::Null;
        };
        Value::Array(
            partition
                .parent_indices()
                .into_iter()
                .filter_map(|parent| {
                    let declaration = declarations.get(parent)?;
                    let transformations = declaration.get("transformations").map(|raw| {
                        composition_transformations(raw).unwrap_or_else(|_| raw.clone())
                    });
                    let record_filter = declaration
                        .get("reader")
                        .and_then(|reader| reader.get("record_select"))
                        .and_then(|select| select.get("record_filter"))
                        .and_then(|filter| filter.get("condition"));
                    Some(json!({
                        "stream": self.available_stream_keys.get(parent),
                        "transformations": transformations,
                        "record_filter": record_filter,
                    }))
                })
                .collect(),
        )
    }

    /// Give every stream of each name its own mapper, writer schema and output identity.
    /// Returns the names no stream of the source has (all of them without a GCS destination).
    pub(crate) fn set_stream_outputs(
        &mut self,
        outputs: Vec<(String, Mapper, OutputIdentity)>,
    ) -> Vec<String> {
        let Some(destination) = self.destination.as_mut() else {
            return outputs.into_iter().map(|(name, ..)| name).collect();
        };
        let mut unknown = Vec::new();
        for (name, mapper, identity) in outputs {
            let indexes = self
                .available_stream_keys
                .iter()
                .enumerate()
                .filter(|(_, key)| {
                    serde_json::from_str::<(Option<String>, String)>(key)
                        .is_ok_and(|(_, stream_name)| stream_name == name)
                })
                .map(|(index, _)| index)
                .collect::<Vec<_>>();
            if indexes.is_empty() {
                unknown.push(name);
                continue;
            }
            for index in indexes {
                destination
                    .stream_schemas
                    .insert(index, mapper.format_schema().clone());
                self.stream_outputs
                    .insert(index, (mapper.clone(), identity.clone()));
            }
        }
        unknown
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/stream_outputs/tests.rs"]
mod tests;
