//! Pure component counting over one parsed Airbyte manifest.
//!
//! Nothing here performs I/O. A result holds only schema definition names,
//! counts, and fixed labels, plus the declared name of any component `type`
//! missing from the pinned schema. No other manifest text is retained.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

/// Root keys whose presence is a behavior with its own matrix row
/// (`ABM-ROOT-004`, `-009`, `-010`, `-011`, `-012`).
pub const ROOT_BEHAVIORS: &[&str] = &[
    "dynamic_streams",
    "concurrency_level",
    "api_budget",
    "stream_groups",
    "max_concurrent_async_job_count",
];

/// Grant types reported by name; anything else is reported as a fixed label.
pub const KNOWN_GRANT_TYPES: &[&str] = &[
    "refresh_token",
    "client_credentials",
    "authorization_code",
    "password",
    "urn:ietf:params:oauth:grant-type:jwt-bearer",
];
pub const GRANT_DEFAULT: &str = "refresh_token (default)";
pub const GRANT_INTERPOLATED: &str = "interpolated";
pub const GRANT_OTHER: &str = "other";

pub const WARN_CYCLE: &str = "cyclic-reference";
pub const WARN_MISSING: &str = "missing-reference";
pub const WARN_UNSUPPORTED: &str = "unsupported-reference";
pub const WARN_DEPTH: &str = "depth-limit";

/// Default component types the CDK assigns to objects without an explicit
/// `type` (the same table the runtime applies). Keyed by parent type and field.
const CDK_DEFAULT_TYPES: &[(&str, &str, &str)] = &[
    ("DeclarativeSource", "check", "CheckStream"),
    ("DeclarativeSource", "spec", "Spec"),
    ("DeclarativeSource", "streams", "DeclarativeStream"),
    ("StreamGroup", "streams", "DeclarativeStream"),
    ("StreamGroup", "action", "BlockSimultaneousSyncsAction"),
    ("ParentStreamConfig", "stream", "DeclarativeStream"),
    ("DeclarativeStream", "retriever", "SimpleRetriever"),
    ("DeclarativeStream", "schema_loader", "JsonFileSchemaLoader"),
    ("SimpleRetriever", "requester", "HttpRequester"),
    ("SimpleRetriever", "record_selector", "RecordSelector"),
    ("SimpleRetriever", "paginator", "NoPagination"),
    ("SimpleRetriever", "decoder", "JsonDecoder"),
    ("DefaultPaginator", "decoder", "JsonDecoder"),
    ("CursorPagination", "decoder", "JsonDecoder"),
    ("DpathExtractor", "decoder", "JsonDecoder"),
    ("AddFields", "fields", "AddedFieldDefinition"),
    (
        "DynamicDeclarativeStream",
        "stream_template",
        "DeclarativeStream",
    ),
    (
        "DynamicDeclarativeStream",
        "components_resolver",
        "ConfigComponentsResolver",
    ),
    ("HttpComponentsResolver", "retriever", "SimpleRetriever"),
    ("DynamicSchemaLoader", "retriever", "SimpleRetriever"),
    (
        "HttpComponentsResolver",
        "components_mapping",
        "ComponentMappingDefinition",
    ),
    (
        "ConfigComponentsResolver",
        "components_mapping",
        "ComponentMappingDefinition",
    ),
    ("ConfigComponentsResolver", "stream_config", "StreamConfig"),
    ("RecordSelector", "extractor", "DpathExtractor"),
    ("DpathExtractor", "record_expander", "RecordExpander"),
    ("RecordSelector", "record_filter", "RecordFilter"),
    ("HttpRequester", "error_handler", "DefaultErrorHandler"),
    (
        "CompositeErrorHandler",
        "error_handlers",
        "DefaultErrorHandler",
    ),
    (
        "DefaultErrorHandler",
        "response_filters",
        "HttpResponseFilter",
    ),
    ("DatetimeBasedCursor", "start_datetime", "MinMaxDatetime"),
    ("DatetimeBasedCursor", "end_datetime", "MinMaxDatetime"),
    ("DatetimeBasedCursor", "start_time_option", "RequestOption"),
    ("DatetimeBasedCursor", "end_time_option", "RequestOption"),
    ("DefaultPaginator", "page_size_option", "RequestOption"),
    ("ListPartitionRouter", "request_option", "RequestOption"),
    ("ParentStreamConfig", "request_option", "RequestOption"),
    (
        "SubstreamPartitionRouter",
        "parent_stream_configs",
        "ParentStreamConfig",
    ),
];

#[derive(Clone, Copy, Debug)]
enum Repeat {
    One,
    Each,
    MapValues,
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    /// An object without its own `type`.
    Object,
    NonEmptyObject,
    String,
    PrimaryKey,
}

/// Where a schema definition without a `type` discriminator appears. These
/// cannot be recognised by `type`, so they are counted at their field.
#[derive(Debug)]
struct UntypedLocation {
    parent: &'static str,
    field: &'static str,
    definition: &'static str,
    repeat: Repeat,
    shape: Shape,
    walk: bool,
}

const fn at(
    parent: &'static str,
    field: &'static str,
    definition: &'static str,
    repeat: Repeat,
    shape: Shape,
    walk: bool,
) -> UntypedLocation {
    UntypedLocation {
        parent,
        field,
        definition,
        repeat,
        shape,
        walk,
    }
}

const UNTYPED_LOCATIONS: &[UntypedLocation] = &[
    at(
        "Spec",
        "advanced_auth",
        "AuthFlow",
        Repeat::One,
        Shape::Object,
        true,
    ),
    at(
        "AuthFlow",
        "oauth_config_specification",
        "OAuthConfigSpecification",
        Repeat::One,
        Shape::Object,
        false,
    ),
    at(
        "MovingWindowCallRatePolicy",
        "rates",
        "Rate",
        Repeat::Each,
        Shape::Object,
        false,
    ),
    at(
        "FixedWindowCallRatePolicy",
        "matchers",
        "HttpRequestRegexMatcher",
        Repeat::Each,
        Shape::Object,
        false,
    ),
    at(
        "MovingWindowCallRatePolicy",
        "matchers",
        "HttpRequestRegexMatcher",
        Repeat::Each,
        Shape::Object,
        false,
    ),
    at(
        "UnlimitedCallRatePolicy",
        "matchers",
        "HttpRequestRegexMatcher",
        Repeat::Each,
        Shape::Object,
        false,
    ),
    at(
        "TokenQuota",
        "matchers",
        "HttpRequestRegexMatcher",
        Repeat::Each,
        Shape::Object,
        false,
    ),
    at(
        "CombinedExtractor",
        "mode",
        "CombineMode",
        Repeat::One,
        Shape::String,
        false,
    ),
    at(
        "SchemaTypeIdentifier",
        "types_mapping",
        "TypesMap",
        Repeat::Each,
        Shape::Object,
        true,
    ),
    at(
        "TypesMap",
        "target_type",
        "ComplexFieldType",
        Repeat::One,
        Shape::Object,
        true,
    ),
    at(
        "ComplexFieldType",
        "items",
        "ComplexFieldType",
        Repeat::One,
        Shape::Object,
        true,
    ),
    at(
        "DeclarativeStream",
        "primary_key",
        "PrimaryKey",
        Repeat::One,
        Shape::PrimaryKey,
        false,
    ),
    at(
        "RecordSelector",
        "schema_normalization",
        "SchemaNormalization",
        Repeat::One,
        Shape::String,
        false,
    ),
    at(
        "DeclarativeSource",
        "schemas",
        "Schemas",
        Repeat::One,
        Shape::NonEmptyObject,
        false,
    ),
    at(
        "DeclarativeSource",
        "stream_groups",
        "StreamGroup",
        Repeat::MapValues,
        Shape::Object,
        true,
    ),
    at(
        "AddedFieldDefinition",
        "value_type",
        "ValueType",
        Repeat::One,
        Shape::String,
        false,
    ),
    at(
        "ComponentMappingDefinition",
        "value_type",
        "ValueType",
        Repeat::One,
        Shape::String,
        false,
    ),
    at(
        "RequestBodyGraphQL",
        "value",
        "RequestBodyGraphQlQuery",
        Repeat::One,
        Shape::Object,
        false,
    ),
];

fn untyped_location(parent: &str, field: &str) -> Option<&'static UntypedLocation> {
    UNTYPED_LOCATIONS
        .iter()
        .find(|location| location.parent == parent && location.field == field)
}

/// Fields holding data rather than components: arbitrary JSON bodies,
/// JSON Schema documents, templates, and descriptive text. Nothing below them
/// is counted and no reference in them is followed.
fn inert(parent: &str, key: &str) -> bool {
    matches!(
        key,
        "$parameters"
            | "version"
            | "description"
            | "documentation_url"
            | "request_body_json"
            | "request_body_data"
    ) || matches!(
        (parent, key),
        ("DeclarativeSource", "definitions" | "metadata")
            | ("InlineSchemaLoader", "schema")
            | ("Spec", "connection_specification")
            | (
                "RequestBodyJsonObject" | "RequestBodyPlainText" | "RequestBodyUrlEncodedForm",
                "value"
            )
            | (
                "AddedFieldDefinition" | "ComponentMappingDefinition",
                "value"
            )
            | (
                "OAuthAuthenticator",
                "refresh_request_body" | "refresh_request_headers"
            )
            | (
                "JwtAuthenticator",
                "additional_jwt_headers" | "additional_jwt_payload"
            )
            | ("StreamGroup", "streams")
    )
}

/// A `type` value that looks like a component name (JSON Schema types such as
/// `object` are lowercase and are not components).
fn component_like(name: &str) -> bool {
    (1..=100).contains(&name.len())
        && name.starts_with(|c: char| c.is_ascii_uppercase())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The pinned schema's component vocabulary.
pub struct SchemaIndex {
    definitions: BTreeSet<String>,
    type_to_definition: BTreeMap<String, String>,
    defaults: BTreeMap<String, BTreeMap<String, String>>,
}

enum Alternative<'s> {
    Ref(&'s str),
    Inline,
}

fn alternatives<'s>(property: &'s Value, out: &mut Vec<Alternative<'s>>) {
    let Some(object) = property.as_object() else {
        return;
    };
    let before = out.len();
    if let Some(name) = object
        .get("$ref")
        .and_then(Value::as_str)
        .and_then(|r| r.strip_prefix("#/definitions/"))
    {
        out.push(Alternative::Ref(name));
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        for branch in object
            .get(key)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            alternatives(branch, out);
        }
    }
    if let Some(items) = object.get("items") {
        alternatives(items, out);
    }
    let object_schema = match object.get("type") {
        Some(Value::String(t)) => t == "object",
        Some(Value::Array(types)) => types.iter().any(|t| t == "object"),
        _ => false,
    };
    if out.len() == before && object_schema {
        out.push(Alternative::Inline);
    }
}

impl SchemaIndex {
    /// Index the pinned schema embedded in `runnel-core`.
    pub fn pinned() -> Self {
        Self::from_schema(&runnel_core::pinned_schema())
    }

    pub fn from_schema(schema: &Value) -> Self {
        let empty = Map::new();
        let definitions_map = schema
            .get("definitions")
            .and_then(Value::as_object)
            .unwrap_or(&empty);
        let definitions: BTreeSet<String> = definitions_map.keys().cloned().collect();
        let mut type_to_definition = BTreeMap::new();
        for (name, definition) in definitions_map {
            for kind in definition
                .pointer("/properties/type/enum")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                type_to_definition.insert(kind.to_owned(), name.clone());
            }
        }
        let definition_to_type: BTreeMap<&str, &str> = type_to_definition
            .iter()
            .map(|(kind, name)| (name.as_str(), kind.as_str()))
            .collect();

        // A field whose schema admits exactly one typed (non-custom)
        // component, and no inline object, can only hold that component.
        let mut defaults: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        let parents = std::iter::once(("DeclarativeSource", schema)).chain(
            definitions_map.iter().map(|(name, definition)| {
                (
                    definition_to_type
                        .get(name.as_str())
                        .copied()
                        .unwrap_or(name.as_str()),
                    definition,
                )
            }),
        );
        for (parent, definition) in parents {
            for (field, property) in definition
                .get("properties")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
            {
                let mut found = Vec::new();
                alternatives(property, &mut found);
                let inline = found.iter().any(|a| matches!(a, Alternative::Inline));
                let typed: BTreeSet<&str> = found
                    .iter()
                    .filter_map(|a| match a {
                        Alternative::Ref(name) => definition_to_type.get(name).copied(),
                        Alternative::Inline => None,
                    })
                    .filter(|kind| !kind.starts_with("Custom"))
                    .collect();
                if !inline && typed.len() == 1 {
                    defaults
                        .entry(parent.to_owned())
                        .or_default()
                        .insert(field.clone(), typed.into_iter().next().unwrap().to_owned());
                }
            }
        }
        for (parent, field, kind) in CDK_DEFAULT_TYPES {
            defaults
                .entry((*parent).to_owned())
                .or_default()
                .insert((*field).to_owned(), (*kind).to_owned());
        }
        Self {
            definitions,
            type_to_definition,
            defaults,
        }
    }

    pub fn definitions(&self) -> &BTreeSet<String> {
        &self.definitions
    }

    #[cfg(test)]
    pub fn component_types(&self) -> BTreeSet<String> {
        self.type_to_definition.keys().cloned().collect()
    }

    /// The `type` value a definition declares, when it has one.
    pub fn type_for_definition(&self, definition: &str) -> Option<&str> {
        self.type_to_definition
            .iter()
            .find(|(_, name)| name.as_str() == definition)
            .map(|(kind, _)| kind.as_str())
    }

    fn definition_for_type(&self, kind: &str) -> Option<&str> {
        self.type_to_definition.get(kind).map(String::as_str)
    }

    fn default_type(&self, parent: &str, field: &str) -> Option<&str> {
        self.defaults
            .get(parent)
            .and_then(|fields| fields.get(field))
            .map(String::as_str)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_nodes: usize,
    pub max_depth: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_nodes: 2_000_000,
            max_depth: 200,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum CountError {
    NotAMapping,
    ExpansionBudget,
}

impl CountError {
    pub fn reason(&self) -> &'static str {
        match self {
            CountError::NotAMapping => "not-a-mapping",
            CountError::ExpansionBudget => "expansion-budget",
        }
    }
}

/// Counts for one manifest. `components` is keyed by schema definition name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ManifestCounts {
    pub components: BTreeMap<String, u64>,
    pub unknown_types: BTreeMap<String, u64>,
    pub root_behaviors: BTreeSet<String>,
    pub oauth_grant_types: BTreeMap<String, u64>,
    pub oauth_refresh_token_updater: u64,
    pub warnings: BTreeMap<String, u64>,
    /// Components declared only inside `definitions` entries that nothing
    /// reaches. Not counted above, but runtime preflight still inspects them.
    pub unreferenced_only: BTreeSet<String>,
}

enum RefIssue {
    Cycle,
    Missing,
    Unsupported,
    Depth,
    Budget,
}

impl RefIssue {
    fn kind(&self) -> &'static str {
        match self {
            RefIssue::Cycle => WARN_CYCLE,
            RefIssue::Missing => WARN_MISSING,
            RefIssue::Unsupported => WARN_UNSUPPORTED,
            RefIssue::Depth => WARN_DEPTH,
            RefIssue::Budget => unreachable!("budget exhaustion is an error, not a warning"),
        }
    }
}

// The CDK gives an exact remaining key precedence over nested traversal
// (mirrors the runtime's reference lookup).
fn lookup<'a>(mut value: &'a Value, mut path: &str) -> Option<&'a Value> {
    loop {
        if let Some(found) = value.as_object().and_then(|o| o.get(path)) {
            return Some(found);
        }
        let (head, rest) = path.split_once('/').unwrap_or((path, ""));
        value = if let Some(array) = value.as_array() {
            array.get(head.parse::<usize>().ok()?)?
        } else {
            value.get(head)?
        };
        if rest.is_empty() {
            return Some(value);
        }
        path = rest;
    }
}

/// A resolved node. Object entries carry the length of the reference stack
/// that applies to them: keys inherited from a `$ref` target are walked with
/// that reference on the stack, sibling override keys without it (the CDK's
/// cycle semantics). Array items share one frame.
enum View<'v> {
    Object(Vec<(&'v str, &'v Value, usize)>),
    Array(&'v [Value], usize),
    Other(&'v Value),
}

impl View<'_> {
    fn get(&self, key: &str) -> Option<&Value> {
        match self {
            View::Object(entries) => entries.iter().find(|(k, _, _)| *k == key).map(|e| e.1),
            _ => None,
        }
    }
}

impl Shape {
    fn matches(self, view: &View<'_>) -> bool {
        match (self, view) {
            (Shape::Object, View::Object(_)) => view.get("type").is_none(),
            (Shape::NonEmptyObject, View::Object(entries)) => !entries.is_empty(),
            (Shape::String, View::Other(value)) => value.is_string(),
            (Shape::PrimaryKey, View::Other(Value::String(s))) => !s.is_empty(),
            (Shape::PrimaryKey, View::Array(items, _)) => !items.is_empty(),
            _ => false,
        }
    }
}

type Continuation<'c, 'm> =
    dyn FnMut(&mut Walker<'m>, &View<'_>, Option<&[String]>) -> Result<(), CountError> + 'c;

struct Walker<'m> {
    root: &'m Value,
    schema: &'m SchemaIndex,
    stack: Vec<String>,
    nodes: usize,
    limits: Limits,
    out: ManifestCounts,
}

/// Count every component reachable from the manifest root. References are
/// followed where they are used; the root `definitions` block is never
/// walked directly, so an unreferenced definition counts nothing.
pub fn count_manifest(
    manifest: &Value,
    schema: &SchemaIndex,
    limits: Limits,
) -> Result<ManifestCounts, CountError> {
    let Value::Object(root) = manifest else {
        return Err(CountError::NotAMapping);
    };
    let mut walker = Walker {
        root: manifest,
        schema,
        stack: Vec::new(),
        nodes: 0,
        limits,
        out: ManifestCounts::default(),
    };
    for behavior in ROOT_BEHAVIORS {
        let present = match root.get(*behavior) {
            None | Some(Value::Null) => false,
            Some(Value::Array(items)) => !items.is_empty(),
            Some(Value::Object(map)) => !map.is_empty(),
            Some(_) => true,
        };
        if present {
            walker.out.root_behaviors.insert((*behavior).to_owned());
        }
    }
    let entries: Vec<_> = root.iter().map(|(k, v)| (k.as_str(), v, 0)).collect();
    walker.visit_entries(&entries, "DeclarativeSource", 0, None)?;
    let mut out = walker.out;

    // Walk the definitions block on its own (explicit types only, as there is
    // no parent field to default from) to find components nothing reaches.
    if let Some(Value::Object(definitions)) = root.get("definitions") {
        let mut dead = Walker {
            root: manifest,
            schema,
            stack: Vec::new(),
            nodes: 0,
            limits,
            out: ManifestCounts::default(),
        };
        for definition in definitions.values() {
            dead.visit(definition, "", "", 1)?;
        }
        out.unreferenced_only = dead
            .out
            .components
            .into_keys()
            .filter(|name| !out.components.contains_key(name))
            .collect();
    }
    Ok(out)
}

impl<'m> Walker<'m> {
    fn charge(&mut self) -> Result<(), CountError> {
        self.nodes += 1;
        if self.nodes > self.limits.max_nodes {
            return Err(CountError::ExpansionBudget);
        }
        Ok(())
    }

    fn warn(&mut self, kind: &str) {
        *self.out.warnings.entry(kind.to_owned()).or_default() += 1;
    }

    fn count(&mut self, definition: &str) {
        *self
            .out
            .components
            .entry(definition.to_owned())
            .or_default() += 1;
    }

    fn follow(&mut self, reference: &str) -> Result<&'m Value, RefIssue> {
        // Every hop costs a node and a level, so a long chain of distinct
        // references stays within the same bounds as nested values.
        self.nodes += 1;
        if self.nodes > self.limits.max_nodes {
            return Err(RefIssue::Budget);
        }
        if self.stack.len() >= self.limits.max_depth {
            return Err(RefIssue::Depth);
        }
        if self.stack.iter().any(|seen| seen == reference) {
            return Err(RefIssue::Cycle);
        }
        let target = lookup(self.root, &reference[2..]).ok_or(RefIssue::Missing)?;
        self.stack.push(reference.to_owned());
        Ok(target)
    }

    /// Resolve a `#/…` string or a `$ref` object. Sibling keys override the
    /// referenced object shallowly. Every followed reference is left on the
    /// stack; entry frames say how much of it applies to each child.
    fn resolve<'v>(&mut self, value: &'v Value) -> Result<View<'v>, RefIssue>
    where
        'm: 'v,
    {
        match value {
            Value::String(reference) if reference.starts_with("#/") => {
                let target = self.follow(reference)?;
                self.resolve(target)
            }
            Value::Object(object) if object.contains_key("$ref") => {
                let outer = self.stack.len();
                let reference = object
                    .get("$ref")
                    .and_then(Value::as_str)
                    .filter(|r| r.starts_with("#/"))
                    .ok_or(RefIssue::Unsupported)?;
                let target = self.follow(reference)?;
                let mut entries = match self.resolve(target)? {
                    View::Object(entries) => entries,
                    other => return Ok(other),
                };
                for (key, child) in object {
                    if key == "$ref" {
                        continue;
                    }
                    entries.retain(|(k, _, _)| *k != key.as_str());
                    entries.push((key.as_str(), child, outer));
                }
                Ok(View::Object(entries))
            }
            Value::Object(object) => {
                let frame = self.stack.len();
                Ok(View::Object(
                    object.iter().map(|(k, v)| (k.as_str(), v, frame)).collect(),
                ))
            }
            Value::Array(items) => Ok(View::Array(items, self.stack.len())),
            other => Ok(View::Other(other)),
        }
    }

    /// Make the stack equal `chain[..frame]` (the chain is what the current
    /// node's resolution pushed; without one, frames never differ).
    fn set_frame(&mut self, chain: Option<&[String]>, frame: usize) {
        if let Some(chain) = chain {
            self.stack.truncate(frame);
            let have = self.stack.len();
            if have < frame {
                self.stack.extend_from_slice(&chain[have..frame]);
            }
        }
    }

    /// Resolve `value` and run `then` on it with the stack restored afterwards.
    fn with_resolved(
        &mut self,
        value: &Value,
        depth: usize,
        then: &mut Continuation<'_, 'm>,
    ) -> Result<(), CountError> {
        self.charge()?;
        if depth > self.limits.max_depth {
            self.warn(WARN_DEPTH);
            return Ok(());
        }
        let mark = self.stack.len();
        let result = match self.resolve(value) {
            Ok(view) => {
                let chain = (self.stack.len() > mark).then(|| self.stack.clone());
                then(self, &view, chain.as_deref())
            }
            Err(RefIssue::Budget) => Err(CountError::ExpansionBudget),
            Err(issue) => {
                self.warn(issue.kind());
                Ok(())
            }
        };
        self.stack.truncate(mark);
        result
    }

    fn visit(
        &mut self,
        value: &Value,
        parent: &str,
        field: &str,
        depth: usize,
    ) -> Result<(), CountError> {
        self.with_resolved(value, depth, &mut |walker, view, chain| {
            if let Some(location) = untyped_location(parent, field)
                && walker.visit_untyped(location, view, depth, chain)?
            {
                return Ok(());
            }
            walker.visit_generic(view, parent, field, depth, chain)
        })
    }

    fn visit_generic(
        &mut self,
        view: &View<'_>,
        parent: &str,
        field: &str,
        depth: usize,
        chain: Option<&[String]>,
    ) -> Result<(), CountError> {
        match view {
            View::Array(items, frame) => {
                for item in items.iter() {
                    self.set_frame(chain, *frame);
                    self.visit(item, parent, field, depth + 1)?;
                }
                Ok(())
            }
            View::Object(entries) => self.visit_object(entries, parent, field, depth, chain),
            View::Other(_) => Ok(()),
        }
    }

    fn visit_untyped(
        &mut self,
        location: &'static UntypedLocation,
        view: &View<'_>,
        depth: usize,
        chain: Option<&[String]>,
    ) -> Result<bool, CountError> {
        match (location.repeat, view) {
            (Repeat::One, _) if location.shape.matches(view) => {
                self.enter_untyped(location, view, depth, chain)?;
            }
            (Repeat::Each, View::Array(items, frame)) => {
                for item in items.iter() {
                    self.set_frame(chain, *frame);
                    self.visit_untyped_element(location, item, depth + 1)?;
                }
            }
            (Repeat::MapValues, View::Object(entries)) => {
                for (_, item, frame) in entries {
                    self.set_frame(chain, *frame);
                    self.visit_untyped_element(location, item, depth + 1)?;
                }
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn visit_untyped_element(
        &mut self,
        location: &'static UntypedLocation,
        item: &Value,
        depth: usize,
    ) -> Result<(), CountError> {
        self.with_resolved(item, depth, &mut |walker, view, chain| {
            if location.shape.matches(view) {
                walker.enter_untyped(location, view, depth, chain)
            } else {
                walker.visit_generic(view, location.parent, location.field, depth, chain)
            }
        })
    }

    fn enter_untyped(
        &mut self,
        location: &'static UntypedLocation,
        view: &View<'_>,
        depth: usize,
        chain: Option<&[String]>,
    ) -> Result<(), CountError> {
        self.count(location.definition);
        match view {
            View::Object(entries) if location.walk => {
                self.visit_entries(entries, location.definition, depth, chain)
            }
            _ => Ok(()),
        }
    }

    fn visit_object(
        &mut self,
        entries: &[(&str, &Value, usize)],
        parent: &str,
        field: &str,
        depth: usize,
        chain: Option<&[String]>,
    ) -> Result<(), CountError> {
        let schema = self.schema;
        let declared = entries
            .iter()
            .find(|(key, _, _)| *key == "type")
            .and_then(|(_, value, _)| value.as_str());
        // An untyped request body is literal request data, not a component.
        if declared.is_none() && parent == "HttpRequester" && field == "request_body" {
            return Ok(());
        }
        let context = match declared {
            Some(kind) => {
                if let Some(definition) = schema.definition_for_type(kind) {
                    self.count(definition);
                    kind
                } else if schema.definitions.contains(kind) {
                    // A definition without a `type` discriminator that the
                    // manifest labels explicitly anyway.
                    self.count(kind);
                    kind
                } else if component_like(kind) {
                    *self.out.unknown_types.entry(kind.to_owned()).or_default() += 1;
                    kind
                } else {
                    ""
                }
            }
            None => match schema.default_type(parent, field) {
                Some(kind) => {
                    if let Some(definition) = schema.definition_for_type(kind) {
                        self.count(definition);
                    }
                    kind
                }
                None => "",
            },
        };
        if context == "OAuthAuthenticator" {
            self.oauth(entries);
        }
        self.visit_entries(entries, context, depth, chain)
    }

    fn visit_entries(
        &mut self,
        entries: &[(&str, &Value, usize)],
        context: &str,
        depth: usize,
        chain: Option<&[String]>,
    ) -> Result<(), CountError> {
        for (key, child, frame) in entries {
            if *key == "type" || inert(context, key) {
                continue;
            }
            self.set_frame(chain, *frame);
            if matches!(*key, "request_parameters" | "request_headers") {
                // Name-to-value maps: a key literally named `type` is a
                // parameter, not a component discriminator.
                self.with_resolved(child, depth + 1, &mut |walker, view, chain| {
                    if let View::Object(values) = view {
                        for (_, value, frame) in values {
                            walker.set_frame(chain, *frame);
                            walker.visit(value, context, key, depth + 2)?;
                        }
                    }
                    Ok(())
                })?;
                continue;
            }
            self.visit(child, context, key, depth + 1)?;
        }
        Ok(())
    }

    fn oauth(&mut self, entries: &[(&str, &Value, usize)]) {
        let field = |name: &str| {
            entries
                .iter()
                .find(|(key, _, _)| *key == name)
                .map(|(_, value, _)| *value)
        };
        let grant = match field("grant_type") {
            None | Some(Value::Null) => GRANT_DEFAULT,
            Some(Value::String(s)) if s.contains("{{") => GRANT_INTERPOLATED,
            Some(Value::String(s)) => KNOWN_GRANT_TYPES
                .iter()
                .copied()
                .find(|known| known == s)
                .unwrap_or(GRANT_OTHER),
            Some(_) => GRANT_OTHER,
        };
        *self
            .out
            .oauth_grant_types
            .entry(grant.to_owned())
            .or_default() += 1;
        if field("refresh_token_updater").is_some_and(|updater| !updater.is_null()) {
            self.out.oauth_refresh_token_updater += 1;
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/count/tests.rs"]
mod tests;
