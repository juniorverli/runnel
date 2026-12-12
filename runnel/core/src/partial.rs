//! Partial manifests: a Custom component makes only the streams that reach it unsupported.
//!
//! The partition runs on the resolved document, where every `$ref` is already replaced by the
//! component it names, so a stream owns its whole subtree (shared definitions and the parent
//! streams of a substream router included). A Custom component is a node whose `type` starts with
//! `Custom` or that carries a string `class_name`, other than a registered `runnel.ext.*`
//! extension. The design is in `docs/architecture/partial-manifests-note.md`.
use crate::{Diagnostic, diagnostic};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub use crate::ignored_streams::{IgnoredCause, IgnoredKind, IgnoredStream, IgnoredStreams};

/// The result of partitioning one manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamSupport {
    /// The declared streams that do not reach a Custom component, in manifest order.
    pub supported: Vec<String>,
    /// What was left out.
    pub ignored: Vec<IgnoredStream>,
    /// A Custom component every stream shares (a config transformation, for example). Then no
    /// stream is supported and the manifest is refused whole.
    pub shared: Option<IgnoredStream>,
    /// Whether the manifest is a partial one: something runs, and the ignored parts were taken
    /// out of the document the passes read. False when nothing is ignored, and when nothing runs.
    pub pruned: bool,
}

/// The names under `secrets` of a connection.
pub(crate) fn secret_references_of(connection: &Value) -> BTreeSet<String> {
    connection
        .get("secrets")
        .and_then(Value::as_object)
        .map(crate::secret_paths::key_set_of)
        .unwrap_or_default()
}

/// The connection as the loaders read it: its `config` after the spec's normalization rules, or as
/// written when the rules cannot be applied (the loaders then report that failure themselves).
pub(crate) fn effective_connection(source: &Value, connection: &Value) -> Value {
    let mut normalized = connection.clone();
    if crate::execution::normalize_source_config(source, &mut normalized).is_err() {
        normalized = connection.clone();
    }
    normalized
}

/// The `config` of [`effective_connection`].
pub(crate) fn effective_config(source: &Value, connection: &Value) -> Map<String, Value> {
    effective_connection(source, connection)
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

/// Which declared streams of a manifest in the Airbyte declarative format run, and which are
/// ignored. This inspects the external format, which no loader reads: it is an import and
/// maintainer API, present only in a build with `airbyte-import`. A stream is ignored because it
/// depends on a Custom component, because it fails a validation pass, or because it does not
/// compile. The connection supplies the config that picks a `SelectiveAuthenticator` branch
/// and that the passes read.
#[cfg(feature = "airbyte-import")]
pub fn stream_support(manifest: &Value, connection: &Value) -> Result<StreamSupport, Diagnostic> {
    let mut source = manifest.clone();
    crate::manifest::infer_root_type(&mut source);
    let mut resolved = crate::manifest::resolve(&source)?;
    let connection = effective_connection(&resolved, connection);
    let config = connection
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut support = partition(&mut resolved, &config);
    if support.shared.is_none() && (support.pruned || support.ignored.is_empty()) {
        let secrets = secret_references_of(&connection);
        let mut refused = Vec::new();
        if let Some(passes) = crate::stream_refusal::SourcePasses::new(&config, &secrets) {
            refused = crate::stream_refusal::refuse_failing_streams(
                &mut resolved,
                &config,
                &|document| passes.run(document),
            );
        }
        // The compiler reads the streams the loaders expand from conditions and dynamic declarations.
        if let Some(mut expanded) = crate::load::expanded_for_support(&resolved, &config, &secrets)
        {
            refused.extend(crate::stream_refusal::refuse_uncompilable_streams(
                &mut expanded,
                &connection,
            ));
        }
        if !refused.is_empty() {
            let names: BTreeSet<&str> = refused
                .iter()
                .map(|ignored| ignored.name.as_str())
                .collect();
            support
                .supported
                .retain(|name| !names.contains(name.as_str()));
            support.ignored.extend(refused);
            support.pruned = !support.supported.is_empty();
        }
    }
    Ok(support)
}

/// A selected stream that is ignored gets its own diagnostic, naming the stream and the cause.
pub(crate) fn check_selection(
    ignored: &IgnoredStreams,
    connection: &Value,
) -> Result<(), crate::ValidationFailure> {
    let refused = refuse_selected(ignored, connection);
    if refused.is_empty() {
        Ok(())
    } else {
        Err(crate::ValidationFailure(refused))
    }
}

/// A selected stream that is ignored gets its own diagnostic, naming the stream and the cause.
pub(crate) fn refuse_selected(ignored: &IgnoredStreams, connection: &Value) -> Vec<Diagnostic> {
    let Some(selections) = connection.get("streams").and_then(Value::as_array) else {
        return Vec::new();
    };
    selections
        .iter()
        .enumerate()
        .filter_map(|(index, selection)| {
            let name = selection.get("name").and_then(Value::as_str)?;
            let found = ignored
                .streams
                .iter()
                .find(|stream| stream.kind == IgnoredKind::Stream && stream.name == name)?;
            Some(if found.cause == IgnoredCause::Custom {
                diagnostic(
                    "RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED",
                    "connection",
                    format!(
                        "/streams/{index} stream `{name}` depends on {} via {}",
                        found.custom_component, found.path
                    ),
                    "The selected stream depends on a Custom component, which Runnel does not run. The other streams of the manifest are not affected.",
                )
            } else {
                diagnostic(
                    "RNL-MANIFEST-STREAM-UNSUPPORTED",
                    "connection",
                    format!(
                        "/streams/{index} stream `{name}` is refused ({}): {} at {}",
                        found.cause.as_str(),
                        found.code,
                        found.path
                    ),
                    "The selected stream fails a validation pass or does not compile, so Runnel does not run it. The other streams of the manifest are not affected.",
                )
            })
        })
        .collect()
}

/// Whether anything in the document looks like a Custom component. A cheap test run before the
/// real partition, which resolves the document again.
fn has_custom(value: &Value) -> bool {
    match value {
        Value::Object(object) => {
            object
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind.starts_with("Custom"))
                || object.get("class_name").is_some_and(Value::is_string)
                || object.values().any(has_custom)
        }
        Value::Array(items) => items.iter().any(has_custom),
        _ => false,
    }
}

/// Whether a node is a Custom component, as the partition reads it.
pub(crate) fn is_custom(node: &Map<String, Value>) -> bool {
    custom_class(node).is_some()
}

fn custom_class(node: &Map<String, Value>) -> Option<String> {
    if crate::extensions::Extension::of(node).is_some() {
        return None;
    }
    let kind = node.get("type").and_then(Value::as_str);
    let class = node.get("class_name").and_then(Value::as_str);
    if !kind.is_some_and(|kind| kind.starts_with("Custom")) && class.is_none() {
        return None;
    }
    Some(match (kind, class) {
        (Some(kind), Some(class)) => format!("{kind} ({class})"),
        (Some(kind), None) => kind.to_owned(),
        (None, Some(class)) => format!("class {class}"),
        (None, None) => unreachable!("one of them is set"),
    })
}

/// The first Custom component in a subtree, as its class and path. Data zones are not scanned: an
/// inline schema, `schemas`, request maps and the other places the component inspection skips.
fn find_custom(value: &Value, path: &str) -> Option<(String, String)> {
    match value {
        Value::Object(object) => {
            if let Some(class) = custom_class(object) {
                return Some((class, path.to_owned()));
            }
            let kind = object.get("type").and_then(Value::as_str);
            object.iter().find_map(|(key, child)| {
                if crate::manifest::metadata_field(kind, key)
                    || crate::components::request_map(kind, key)
                {
                    return None;
                }
                find_custom(child, &format!("{path}/{}", key.replace('/', "~1")))
            })
        }
        Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(index, child)| find_custom(child, &format!("{path}/{index}"))),
        _ => None,
    }
}

fn name_of(stream: &Value, index: usize) -> String {
    stream
        .get("name")
        .and_then(Value::as_str)
        .map_or_else(|| format!("#{index}"), str::to_owned)
}

fn ignored(kind: IgnoredKind, name: String, found: (String, String)) -> IgnoredStream {
    IgnoredStream {
        kind,
        name,
        custom_component: found.0,
        path: found.1,
        code: "RNL-MANIFEST-COMPONENT-UNSUPPORTED".to_owned(),
        cause: IgnoredCause::Custom,
    }
}

/// Split the declared streams of a resolved document into supported and ignored, and prune the
/// document so that only what runs is left. A document with no supported stream, or with a Custom
/// component every stream shares, is left as it is: the caller's passes refuse it whole.
pub(crate) fn partition(source: &mut Value, config: &Map<String, Value>) -> StreamSupport {
    let mut support = StreamSupport::default();
    if source.as_object().is_none() {
        return support;
    }
    if has_custom(source) {
        // The connection picks the branch of a selective authenticator: a Custom branch that the
        // config does not select runs nothing, so it is dropped before streams are judged.
        narrow_selective(source, config, true);
    }
    let root = source.as_object().expect("checked above");
    if !has_custom(source) {
        support.supported = declared_names(root);
        return support;
    }
    // A Custom component outside the streams that every stream shares.
    for (key, child) in root {
        if matches!(
            key.as_str(),
            "streams" | "dynamic_streams" | "definitions" | "stream_groups"
        ) {
            continue;
        }
        let found = if key == "spec" {
            find_custom_in_spec(child)
        } else {
            find_custom(child, &format!("/{key}"))
        };
        if let Some(found) = found {
            support.ignored = declared_names(root)
                .into_iter()
                .map(|name| ignored(IgnoredKind::Stream, name, found.clone()))
                .collect();
            support.shared = Some(ignored(IgnoredKind::Stream, "*".to_owned(), found));
            return support;
        }
    }
    let mut kept_streams = Vec::new();
    let mut ignored_list = Vec::new();
    let mut supported_total = 0usize;
    for (index, stream) in root
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        let path = format!("/streams/{index}");
        if stream.get("type").and_then(Value::as_str) == Some("ConditionalStreams") {
            let mut children = Vec::new();
            for (child_index, child) in stream
                .get("streams")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .enumerate()
            {
                match find_custom(child, &format!("{path}/streams/{child_index}")) {
                    Some(found) => ignored_list.push(ignored(
                        IgnoredKind::Stream,
                        name_of(child, child_index),
                        found,
                    )),
                    None => {
                        children.push(child.clone());
                        supported_total += 1;
                    }
                }
            }
            if !children.is_empty() {
                let mut kept = stream.clone();
                kept["streams"] = Value::Array(children);
                kept_streams.push(kept);
            }
            continue;
        }
        match find_custom(stream, &path) {
            Some(found) => {
                ignored_list.push(ignored(IgnoredKind::Stream, name_of(stream, index), found));
            }
            None => {
                supported_total += 1;
                kept_streams.push(stream.clone());
            }
        }
    }
    let mut kept_dynamic = Vec::new();
    for (index, declaration) in root
        .get("dynamic_streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        match find_custom(declaration, &format!("/dynamic_streams/{index}")) {
            Some(found) => {
                let name = declaration
                    .get("name")
                    .and_then(Value::as_str)
                    .map_or_else(|| format!("dynamic_stream_{index}"), str::to_owned);
                ignored_list.push(ignored(IgnoredKind::DynamicStream, name, found));
            }
            None => {
                supported_total += 1;
                kept_dynamic.push(declaration.clone());
            }
        }
    }
    ignored_list.extend(dropped_validations(root.get("spec")));
    if supported_total == 0 {
        // Nothing runs: leave the document alone so the ordinary passes refuse it.
        support.ignored = ignored_list;
        return support;
    }
    support.supported = kept_streams
        .iter()
        .flat_map(|stream| match stream.get("type").and_then(Value::as_str) {
            Some("ConditionalStreams") => stream
                .get("streams")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .enumerate()
                .map(|(index, child)| name_of(child, index))
                .collect::<Vec<_>>(),
            _ => vec![name_of(stream, 0)],
        })
        .collect();
    let ignored_names: BTreeSet<String> = ignored_list
        .iter()
        .filter(|stream| stream.kind == IgnoredKind::Stream)
        .map(|stream| stream.name.clone())
        .collect();
    let object = source.as_object_mut().expect("checked above");
    object.insert("streams".into(), Value::Array(kept_streams));
    if object.contains_key("dynamic_streams") {
        object.insert("dynamic_streams".into(), Value::Array(kept_dynamic));
    }
    prune_groups(object);
    if let Some(definitions) = object.get_mut("definitions") {
        prune_definitions(definitions);
    }
    prune_checks(object, &ignored_names);
    prune_validations(object);
    support.ignored = ignored_list;
    support.pruned = true;
    support
}

/// Resolve every `SelectiveAuthenticator` whose selection the config settles: drop the unselected
/// branches (only those that hold a Custom component when `only_custom`). A selection that does not
/// resolve leaves the authenticator as it is. Returns how many branches were dropped.
pub(crate) fn narrow_selective(
    value: &mut Value,
    config: &Map<String, Value>,
    only_custom: bool,
) -> usize {
    let mut dropped = 0;
    match value {
        Value::Object(object) => {
            if object.get("type").and_then(Value::as_str) == Some("SelectiveAuthenticator")
                && let Ok((chosen, _)) =
                    crate::execution::selected_authenticator(&Value::Object(object.clone()), config)
            {
                let chosen = chosen.to_owned();
                if let Some(branches) = object
                    .get_mut("authenticators")
                    .and_then(Value::as_object_mut)
                {
                    let before = branches.len();
                    branches.retain(|name, branch| {
                        *name == chosen || (only_custom && find_custom(branch, "").is_none())
                    });
                    dropped += before - branches.len();
                }
            }
            for child in object.values_mut() {
                dropped += narrow_selective(child, config, only_custom);
            }
        }
        Value::Array(items) => {
            for child in items {
                dropped += narrow_selective(child, config, only_custom);
            }
        }
        _ => {}
    }
    dropped
}

fn declared_names(root: &Map<String, Value>) -> Vec<String> {
    root.get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, stream)| name_of(stream, index))
        .collect()
}

/// Take out of `definitions` every component that holds a Custom component. After resolution no
/// supported stream reads a definition, so what is left only has to pass the audit.
fn prune_definitions(definitions: &mut Value) {
    let Some(map) = definitions.as_object_mut() else {
        return;
    };
    let keys: Vec<String> = map.keys().cloned().collect();
    for key in keys {
        let child = &map[&key];
        if find_custom(child, "").is_none() {
            continue;
        }
        let is_group = child
            .as_object()
            .is_some_and(|object| !object.contains_key("type") && custom_class(object).is_none());
        if is_group {
            prune_definitions(map.get_mut(&key).expect("key exists"));
        } else {
            map.remove(&key);
        }
    }
}

/// A Custom component in the spec that every stream shares. A Custom validation strategy is not
/// one: it only rejects a configuration.
fn find_custom_in_spec(spec: &Value) -> Option<(String, String)> {
    let object = spec.as_object()?;
    object.iter().find_map(|(key, child)| {
        if crate::manifest::metadata_field(Some("Spec"), key) {
            return None;
        }
        if key != "config_normalization_rules" {
            return find_custom(child, &format!("/spec/{key}"));
        }
        child.as_object()?.iter().find_map(|(rule, entries)| {
            if rule == "validations" {
                return None;
            }
            find_custom(entries, &format!("/spec/{key}/{rule}"))
        })
    })
}

fn dropped_validations(spec: Option<&Value>) -> Vec<IgnoredStream> {
    spec.and_then(|spec| spec.pointer("/config_normalization_rules/validations"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, validation)| {
            let found = find_custom(
                validation,
                &format!("/spec/config_normalization_rules/validations/{index}"),
            )?;
            let name = validation
                .pointer("/field_path")
                .map_or_else(|| format!("validation {index}"), ToString::to_string);
            Some(ignored(IgnoredKind::Validation, name, found))
        })
        .collect()
}

fn prune_validations(root: &mut Map<String, Value>) {
    if let Some(validations) = root
        .get_mut("spec")
        .and_then(|spec| spec.pointer_mut("/config_normalization_rules/validations"))
        .and_then(Value::as_array_mut)
    {
        validations.retain(|validation| find_custom(validation, "").is_none());
    }
}

fn prune_groups(root: &mut Map<String, Value>) {
    let Some(groups) = root.get_mut("stream_groups").and_then(Value::as_object_mut) else {
        return;
    };
    for group in groups.values_mut() {
        if let Some(members) = group.get_mut("streams").and_then(Value::as_array_mut) {
            members.retain(|member| find_custom(member, "").is_none());
        }
    }
}

/// Take the members with these names out of every stream group.
pub(crate) fn prune_groups_named(root: &mut Map<String, Value>, names: &BTreeSet<String>) {
    let Some(groups) = root.get_mut("stream_groups").and_then(Value::as_object_mut) else {
        return;
    };
    for group in groups.values_mut() {
        if let Some(members) = group.get_mut("streams").and_then(Value::as_array_mut) {
            members.retain(|member| {
                member
                    .get("name")
                    .and_then(Value::as_str)
                    .is_none_or(|name| !names.contains(name))
            });
        }
    }
}

pub(crate) fn prune_checks(root: &mut Map<String, Value>, ignored: &BTreeSet<String>) {
    if let Some(names) = root
        .get_mut("check")
        .and_then(|check| check.get_mut("stream_names"))
        .and_then(Value::as_array_mut)
    {
        names.retain(|name| name.as_str().is_none_or(|name| !ignored.contains(name)));
    }
}

#[cfg(test)]
#[path = "../tests/unit/partial/tests.rs"]
mod tests;
