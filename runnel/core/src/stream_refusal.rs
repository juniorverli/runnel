//! Stream-level refusal for every cause: a stream that fails a validation pass or does not compile is
//! ignored on its own, and the other streams of the manifest are validated and run.
//!
//! Stage A runs the source passes (schema, components, inline secrets, semantics, audit) over the
//! whole document and, only when they report errors, once per stream unit. Stage B compiles the
//! document and ignores the stream that a compile failure names. A defect that every stream shares
//! leaves no stream supported, and the document is handed back untouched, so the loader's own passes
//! refuse the manifest whole with every error.
use crate::partial::{IgnoredCause, IgnoredKind, IgnoredStream};
use crate::{Diagnostic, execution};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// The passes a stage runs over a document: every error found.
pub(crate) type Passes<'a> = &'a dyn Fn(&Value) -> Vec<Diagnostic>;

/// The source passes both loaders run over a resolved document: the component table (and, with
/// `airbyte-import`, the pinned schema), the component allow-list, inline secrets, the spec's secret
/// rules, the component semantics and the audit.
pub(crate) struct SourcePasses<'a> {
    config: &'a Map<String, Value>,
    secrets: &'a BTreeSet<String>,
}

impl<'a> SourcePasses<'a> {
    /// `None` when the pinned schema cannot be read: the loaders report that themselves.
    pub(crate) fn new(
        config: &'a Map<String, Value>,
        secrets: &'a BTreeSet<String>,
    ) -> Option<Self> {
        #[cfg(feature = "airbyte-import")]
        crate::components::schema_validator().ok()?;
        Some(Self { config, secrets })
    }

    pub(crate) fn run(&self, document: &Value) -> Vec<Diagnostic> {
        let mut errors =
            crate::components::graph_findings(document).unwrap_or_else(|error| vec![error]);
        crate::validation::inspect_inline_secrets(document, "source", "", &mut errors);
        errors.extend(crate::validation::spec_secret_diagnostics(
            document,
            self.config,
        ));
        crate::components::validate_component_semantics(
            document,
            "",
            self.secrets,
            self.config,
            &mut errors,
        );
        if let Err(error) = crate::manifest::audit(document, "", self.config, self.secrets) {
            errors.push(error);
        }
        errors
    }
}

/// One part of a manifest that is accepted or refused on its own. A dynamic stream declaration is
/// not one: it is validated and expanded by the loaders, which see the streams it produces.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Unit {
    /// `streams/<index>`.
    Stream(usize),
    /// A child of a `ConditionalStreams` entry: `streams/<index>/streams/<child>`.
    Child(usize, usize),
}

impl Unit {
    /// Position in the document, last first when sorted descending.
    fn key(&self) -> (usize, usize) {
        match self {
            Self::Stream(index) => (*index, 0),
            Self::Child(index, child) => (*index, *child),
        }
    }
}

fn array<'a>(source: &'a Value, key: &str) -> &'a [Value] {
    source
        .get(key)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn is_conditional(stream: &Value) -> bool {
    stream.get("type").and_then(Value::as_str) == Some("ConditionalStreams")
}

fn units(source: &Value) -> Vec<Unit> {
    let mut units = Vec::new();
    for (index, stream) in array(source, "streams").iter().enumerate() {
        if is_conditional(stream) {
            units
                .extend((0..array(stream, "streams").len()).map(|child| Unit::Child(index, child)));
        } else {
            units.push(Unit::Stream(index));
        }
    }
    units
}

fn node<'a>(source: &'a Value, unit: &Unit) -> &'a Value {
    match unit {
        Unit::Stream(index) => &array(source, "streams")[*index],
        Unit::Child(index, child) => &array(&array(source, "streams")[*index], "streams")[*child],
    }
}

fn name_of(source: &Value, unit: &Unit) -> String {
    node(source, unit)
        .get("name")
        .and_then(Value::as_str)
        .map_or_else(|| format!("#{}", unit.key().0), str::to_owned)
}

/// Where the unit is in the document, and where it is in the document that isolates it.
fn path_of(unit: &Unit) -> (String, &'static str) {
    match unit {
        Unit::Stream(index) => (format!("/streams/{index}"), "/streams/0"),
        Unit::Child(index, child) => (
            format!("/streams/{index}/streams/{child}"),
            "/streams/0/streams/0",
        ),
    }
}

/// The document a unit is judged in: every shared part, no `definitions` (resolution copied what a
/// stream reads, and the compiler never reads them), no group, and that unit alone.
fn isolate(source: &Value, unit: &Unit) -> Value {
    let mut document = Map::new();
    for (key, value) in source.as_object().into_iter().flatten() {
        if !matches!(
            key.as_str(),
            "streams" | "dynamic_streams" | "definitions" | "stream_groups"
        ) {
            document.insert(key.clone(), value.clone());
        }
    }
    let name = name_of(source, unit);
    match unit {
        Unit::Stream(_) => {
            document.insert(
                "streams".into(),
                Value::Array(vec![node(source, unit).clone()]),
            );
        }
        Unit::Child(index, _) => {
            let mut conditional = array(source, "streams")[*index].clone();
            conditional["streams"] = Value::Array(vec![node(source, unit).clone()]);
            document.insert("streams".into(), Value::Array(vec![conditional]));
        }
    }
    if let Some(names) = document
        .get_mut("check")
        .and_then(|check| check.get_mut("stream_names"))
        .and_then(Value::as_array_mut)
    {
        *names = vec![Value::String(name)];
    }
    Value::Object(document)
}

/// Take the units out of the document, with their names out of the checks and the groups.
fn remove(source: &mut Value, mut doomed: Vec<Unit>) {
    let names: BTreeSet<String> = doomed.iter().map(|unit| name_of(source, unit)).collect();
    doomed.sort_by_key(|unit| std::cmp::Reverse(unit.key()));
    for unit in &doomed {
        let object = source.as_object_mut().expect("a document is an object");
        match unit {
            Unit::Stream(index) => {
                object["streams"]
                    .as_array_mut()
                    .expect("streams")
                    .remove(*index);
            }
            Unit::Child(index, child) => {
                let streams = object["streams"].as_array_mut().expect("streams");
                streams[*index]["streams"]
                    .as_array_mut()
                    .expect("children")
                    .remove(*child);
            }
        }
    }
    let object = source.as_object_mut().expect("a document is an object");
    if let Some(streams) = object.get_mut("streams").and_then(Value::as_array_mut) {
        streams.retain(|stream| !is_conditional(stream) || !array(stream, "streams").is_empty());
    }
    crate::partial::prune_groups_named(object, &names);
    crate::partial::prune_checks(object, &names);
}

/// The first error that points at the unit, else the first error.
fn first_error<'a>(errors: &'a [Diagnostic], unit: &Unit) -> &'a Diagnostic {
    let (_, isolated) = path_of(unit);
    errors
        .iter()
        .find(|error| error.path.starts_with(isolated))
        .unwrap_or(&errors[0])
}

fn ignored_for(source: &Value, unit: &Unit, error: &Diagnostic) -> IgnoredStream {
    let (own, isolated) = path_of(unit);
    // The path in the document as written, not in the one that isolates the stream.
    let path = match error.path.strip_prefix(isolated) {
        Some(rest) => format!("{own}{rest}"),
        None => error.path.clone(),
    };
    IgnoredStream {
        kind: IgnoredKind::Stream,
        name: name_of(source, unit),
        custom_component: String::new(),
        cause: classify(error, source.pointer(&path)),
        path,
        code: error.code.to_owned(),
    }
}

/// Whether a value is, or holds, a Jinja expression or block.
fn holds_template(value: &Value, depth: usize) -> bool {
    match value {
        Value::String(text) => text.contains("{{") || text.contains("{%"),
        Value::Array(items) if depth < 16 => {
            items.iter().any(|item| holds_template(item, depth + 1))
        }
        Value::Object(object) if depth < 16 => {
            object.values().any(|item| holds_template(item, depth + 1))
        }
        _ => false,
    }
}

/// The class of a validation error, from its code and the value its path points at.
fn classify(error: &Diagnostic, at: Option<&Value>) -> IgnoredCause {
    let code = error.code;
    if code.contains("API-BUDGET") {
        IgnoredCause::ApiBudget
    } else if code.contains("SECRET") {
        IgnoredCause::SecretPlacement
    } else if code.starts_with("RNL-AUTH") {
        IgnoredCause::Authentication
    } else if at.is_some_and(|value| holds_template(value, 0)) || error.message.contains("template")
    {
        IgnoredCause::Interpolation
    } else {
        IgnoredCause::UnsupportedComponent
    }
}

/// Stage A. Returns the units that failed the passes and were taken out of `source`. Returns
/// nothing, and leaves `source` as it was, when the document is clean or when the failure is not
/// one a stream can take on its own.
pub(crate) fn refuse_failing_streams(
    source: &mut Value,
    config: &Map<String, Value>,
    passes: Passes<'_>,
) -> Vec<IgnoredStream> {
    let errors = passes(source);
    if errors.is_empty() {
        return Vec::new();
    }
    let original = source.clone();
    // A branch of a selective authenticator that the config does not select runs nothing, so what
    // is unsupported in it must not matter.
    if crate::partial::narrow_selective(source, config, false) > 0 && passes(source).is_empty() {
        return Vec::new();
    }
    let all = units(source);
    let mut failing = Vec::new();
    for unit in &all {
        let verdict = passes(&isolate(source, unit));
        if !verdict.is_empty() {
            failing.push((
                unit.clone(),
                ignored_for(source, unit, first_error(&verdict, unit)),
            ));
        }
    }
    // Every stream fails, or none does and the defect is shared: the manifest is refused whole.
    if failing.len() == all.len() && !all.is_empty() {
        return Vec::new();
    }
    let ignored: Vec<IgnoredStream> = failing.iter().map(|(_, ignored)| ignored.clone()).collect();
    remove(source, failing.into_iter().map(|(unit, _)| unit).collect());
    let mut remaining = passes(source);
    // What is left may be a defect in `definitions` only. The audit reports one error at a time,
    // and no stream reads a definition, so they all go.
    if !remaining.is_empty()
        && remaining
            .iter()
            .all(|error| error.path.starts_with("/definitions"))
    {
        if let Some(object) = source.as_object_mut() {
            object.remove("definitions");
        }
        remaining = passes(source);
    }
    if remaining.is_empty() {
        ignored
    } else {
        *source = original;
        Vec::new()
    }
}

/// How a compile failure is named in the report.
fn compile_cause(error: &execution::ExecutionError) -> (IgnoredCause, &'static str) {
    use execution::ExecutionError as E;
    let code = match error {
        E::TemplateUnsupported => crate::runnel_template::TEMPLATE_UNSUPPORTED,
        _ => "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
    };
    let cause = match error {
        E::Template | E::TemplateUnsupported => IgnoredCause::Interpolation,
        E::Secret | E::UnsafeRequest => IgnoredCause::SecretPlacement,
        E::Collision => IgnoredCause::CompileCollision,
        _ => IgnoredCause::Compile,
    };
    (cause, code)
}

/// Stage B. Compile the document with no mapper and no destination. A failure in the stream loop
/// ignores the stream it names, and the document is compiled again. A failure that is not tied to a
/// declared stream ends the stage. When the last stream fails too, nothing is ignored and the
/// document is handed back as it was, so the loader reports the failure whole. The path of an
/// ignored stream is its position in the document the stage was given.
#[cfg(feature = "airbyte-import")]
pub(crate) fn refuse_uncompilable_streams(
    source: &mut Value,
    connection: &Value,
) -> Vec<IgnoredStream> {
    audit_uncompilable_streams(source, connection).0
}

/// Retain the successful audit for the loader's final selected compilation.
pub(crate) fn audit_uncompilable_streams(
    source: &mut Value,
    connection: &Value,
) -> (Vec<IgnoredStream>, Option<execution::CompiledStreams>) {
    let original = source.clone();
    let mut ignored = Vec::new();
    loop {
        let mut failed = None;
        let error = match execution::compile_for_audit(source, connection, &mut failed) {
            Ok(compiled) => return (ignored, Some(compiled)),
            Err(error) => error,
        };
        let streams = array(source, "streams");
        // Not tied to a declared stream (the selection after the loop, a hidden parent, a shared
        // setting): the streams ignored so far are the stage's whole contribution.
        let Some(index) = failed.filter(|index| *index < streams.len()) else {
            return (ignored, None);
        };
        if streams.len() == 1 {
            // The last stream fails too: the manifest is refused whole.
            *source = original;
            return (Vec::new(), None);
        }
        let (cause, code) = compile_cause(&error);
        ignored.push(IgnoredStream {
            kind: IgnoredKind::Stream,
            name: name_of(source, &Unit::Stream(index)),
            custom_component: String::new(),
            path: format!("/streams/{index}"),
            code: code.to_owned(),
            cause,
        });
        remove(source, vec![Unit::Stream(index)]);
    }
}
