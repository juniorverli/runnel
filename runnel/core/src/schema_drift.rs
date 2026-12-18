//! Schema drift (experimental): what Runnel does when the shape of a stream's records changes
//! between runs.
//!
//! The current schema of a stream is the document its output identity hashes
//! ([`crate::mapping::Mapper::identity_document`]): declared in the manifest or the pipeline,
//! or discovered for a database source. The schema of the last committed run is the document the
//! committed view's identity names, recorded in the destination's control store
//! (`pipelines/<pipeline>/schemas/<hash>.json`). This module compares the two, classifies each
//! difference of a top-level field, and decides, from the policy of the pipeline and of the
//! stream, whether the run may continue. It touches no store and no destination.
//!
//! The classes and their defaults are in `docs/reference/schema-drift.md`.
use crate::mapping::{declared_format, declared_scalar};
use serde_json::{Map, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// The registered diagnostic code of an additive change.
pub const CODE_ADDITIVE: &str = "RNL-SCHEMA-DRIFT-ADDITIVE";
/// The registered diagnostic code of a removal.
pub const CODE_REMOVAL: &str = "RNL-SCHEMA-DRIFT-REMOVAL";
/// The registered diagnostic code of a widening.
pub const CODE_WIDENING: &str = "RNL-SCHEMA-DRIFT-WIDENING";
/// The registered diagnostic code of a breaking change.
pub const CODE_BREAKING: &str = "RNL-SCHEMA-DRIFT-BREAKING";
/// A `schema_drift` value the pipeline schema does not allow.
pub const CODE_POLICY_INVALID: &str = "RNL-SCHEMA-DRIFT-POLICY-INVALID";
/// A `schema_drift` value the destination type cannot honour.
pub const CODE_POLICY_UNSUPPORTED: &str = "RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED";

/// The registered diagnostic code of a run stopped by a field its stream's schema does not declare.
pub const CODE_UNDECLARED: &str = "RNL-SCHEMA-DRIFT-UNDECLARED";

/// The key of the policy in the `output` block of a pipeline and in an item of `streams`.
pub const POLICY_FIELD: &str = "schema_drift";

/// What the operator does about a refused change of the stream's key or cursor, or a breaking
/// type change.
const BREAKING_ACTION: &str = "Reset the stream with runnel state reset --pipeline <file> --stream-key <key> --confirm <key> and run it as a refresh, or write it under a new stream name.";

/// How a difference between the committed schema and the current one is classified.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DriftClass {
    /// A new field that may be null.
    Additive,
    /// A field the schema no longer declares.
    Removal,
    /// A change of type that loses nothing.
    Widening,
    /// Any other change of type, and a change of key or cursor.
    Breaking,
}

impl DriftClass {
    pub const ALL: [DriftClass; 4] = [
        DriftClass::Additive,
        DriftClass::Removal,
        DriftClass::Widening,
        DriftClass::Breaking,
    ];

    /// The class name used in documents, manifests and diagnostics.
    pub fn name(self) -> &'static str {
        match self {
            Self::Additive => "additive",
            Self::Removal => "removal",
            Self::Widening => "widening",
            Self::Breaking => "breaking",
        }
    }

    /// The registered diagnostic code of the class.
    pub fn code(self) -> &'static str {
        match self {
            Self::Additive => CODE_ADDITIVE,
            Self::Removal => CODE_REMOVAL,
            Self::Widening => CODE_WIDENING,
            Self::Breaking => CODE_BREAKING,
        }
    }
}

/// The logical type of a top-level field, as the destinations map it to a column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldKind {
    Integer,
    /// A JSON Schema `number` with no declared precision.
    Number,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Boolean,
    String,
    Date,
    DateTime,
    DateTimeLocal,
    Time,
    /// An object, an array, or a value of more than one type: JSON in every destination.
    Json,
}

impl FieldKind {
    /// The spelling used in diagnostics and in the destination reference pages.
    pub fn describe(self) -> String {
        match self {
            Self::Integer => "integer".to_owned(),
            Self::Number => "number".to_owned(),
            Self::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
            Self::Boolean => "boolean".to_owned(),
            Self::String => "string".to_owned(),
            Self::Date => "date".to_owned(),
            Self::DateTime => "date-time".to_owned(),
            Self::DateTimeLocal => "date-time-local".to_owned(),
            Self::Time => "time".to_owned(),
            Self::Json => "json".to_owned(),
        }
    }

    /// Whether every value of `self` is a value of `wider`, so a column of `wider` holds what a
    /// column of `self` held.
    fn widens_to(self, wider: FieldKind) -> bool {
        use FieldKind::*;
        match (self, wider) {
            (a, b) if a == b => true,
            // Any scalar is text in a string column. An object or an array is not a scalar:
            // a reader that queried it as structured data would meet text.
            (Json, String) => false,
            (_, String) => true,
            (Integer, Number) => true,
            // The widest integer is 19 digits.
            (Integer, Decimal { precision, scale }) => precision.saturating_sub(scale) >= 19,
            (
                Decimal {
                    precision: p1,
                    scale: s1,
                },
                Decimal {
                    precision: p2,
                    scale: s2,
                },
            ) => s2 >= s1 && p2.saturating_sub(s2) >= p1.saturating_sub(s1),
            (Date, DateTime | DateTimeLocal) => true,
            (DateTimeLocal, DateTime) => false,
            _ => false,
        }
    }
}

/// One top-level field of a stream's schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldShape {
    pub kind: FieldKind,
    /// The column may hold null: the field is not required, or its type allows null.
    pub nullable: bool,
}

impl FieldShape {
    pub fn describe(self) -> String {
        if self.nullable {
            self.kind.describe()
        } else {
            format!("{} not null", self.kind.describe())
        }
    }
}

/// The top-level fields of a stream's schema.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Shape {
    pub fields: BTreeMap<String, FieldShape>,
}

/// One difference between the committed schema and the current one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub class: DriftClass,
    /// The field, or `primary_key` or `cursor` for a change of key or cursor.
    pub field: String,
    /// The committed type, `None` for a field that did not exist.
    pub old_type: Option<String>,
    /// The current type, `None` for a field that no longer exists.
    pub new_type: Option<String>,
}

/// A change with the stream it belongs to, ready to print.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DriftDiagnostic {
    pub code: String,
    pub class: String,
    pub stream: String,
    pub field: String,
    pub old_type: Option<String>,
    pub new_type: Option<String>,
    /// `applied` or `refused`.
    pub outcome: String,
    pub message: String,
    /// What the operator does; empty when the change was applied.
    pub action: String,
}

/// The schema object (the destination schema whose `properties` are the columns) of an identity
/// document, whichever of the document forms it has.
fn schema_object(document: &Value) -> Option<&Value> {
    let object = document.as_object()?;
    if let Some(base) = object.get("base_output") {
        return schema_object(base);
    }
    if let Some(schema) = object.get("schema") {
        return schema.is_object().then_some(schema);
    }
    (object.get("type").and_then(Value::as_str) == Some("object")
        && object.get("properties").is_some_and(Value::is_object))
    .then_some(document)
}

fn required_names(schema: &Value) -> Vec<&str> {
    schema
        .get("required")
        .and_then(Value::as_array)
        .map(|names| names.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

fn kind_of(root: &Value, property: &Value) -> FieldKind {
    let Some((scalar, _)) = declared_scalar(root, property) else {
        return FieldKind::Json;
    };
    let format = declared_format(root, property);
    match scalar.as_str() {
        "integer" => FieldKind::Integer,
        "boolean" => FieldKind::Boolean,
        "number" => {
            let precision = property.get("x-runnel-precision").and_then(Value::as_u64);
            let scale = property.get("x-runnel-scale").and_then(Value::as_u64);
            match (precision, scale) {
                (Some(precision), Some(scale)) if precision <= 38 && scale <= precision => {
                    FieldKind::Decimal {
                        precision: precision as u8,
                        scale: scale as u8,
                    }
                }
                _ => FieldKind::Number,
            }
        }
        "string" => match format {
            Some("date") => FieldKind::Date,
            Some("date-time") => FieldKind::DateTime,
            Some("date-time-local" | "datetime") => FieldKind::DateTimeLocal,
            Some("time") => FieldKind::Time,
            _ => FieldKind::String,
        },
        _ => FieldKind::Json,
    }
}

/// The top-level fields of the schema an identity document describes, or `None` when the
/// document has no schema of named properties.
pub fn shape_of(document: &Value) -> Option<Shape> {
    let schema = schema_object(document)?;
    let properties = schema.get("properties")?.as_object()?;
    let required = required_names(schema);
    let fields = properties
        .iter()
        .map(|(name, property)| {
            let nullable =
                !required.contains(&name.as_str()) || crate::mapping::allows_null(schema, property);
            let shape = FieldShape {
                kind: kind_of(schema, property),
                nullable,
            };
            (name.clone(), shape)
        })
        .collect();
    Some(Shape { fields })
}

/// Compare the committed shape with the current one, in the order of the field names.
pub fn classify(old: &Shape, new: &Shape) -> Vec<Change> {
    let mut changes = Vec::new();
    for (name, current) in &new.fields {
        match old.fields.get(name) {
            None => {
                // A new field that rows already written cannot hold is breaking.
                let class = if current.nullable {
                    DriftClass::Additive
                } else {
                    DriftClass::Breaking
                };
                changes.push(Change {
                    class,
                    field: name.clone(),
                    old_type: None,
                    new_type: Some(current.describe()),
                });
            }
            Some(previous) if previous == current => {}
            Some(previous) => {
                let type_ok = previous.kind.widens_to(current.kind);
                let null_ok = !previous.nullable || current.nullable;
                let changed_type = previous.kind != current.kind;
                let class = if !type_ok || !null_ok {
                    DriftClass::Breaking
                } else if changed_type || previous.nullable != current.nullable {
                    DriftClass::Widening
                } else {
                    continue;
                };
                changes.push(Change {
                    class,
                    field: name.clone(),
                    old_type: Some(previous.describe()),
                    new_type: Some(current.describe()),
                });
            }
        }
    }
    for (name, previous) in &old.fields {
        if !new.fields.contains_key(name) {
            changes.push(Change {
                class: DriftClass::Removal,
                field: name.clone(),
                old_type: Some(previous.describe()),
                new_type: None,
            });
        }
    }
    changes.sort_by(|a, b| a.field.cmp(&b.field));
    changes
}

/// The change of a stream's key or cursor, which is always breaking.
pub fn definition_change(what: &'static str) -> Change {
    Change {
        class: DriftClass::Breaking,
        field: what.to_owned(),
        old_type: None,
        new_type: None,
    }
}

/// The field name a change of the primary key carries.
pub const KEY_FIELD: &str = "primary_key";
/// The field name a change of the cursor carries.
pub const CURSOR_FIELD: &str = "cursor";

/// What a stream's key and cursor were when its output was last committed: recorded beside the
/// committed state, so that a later run can name what changed.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StreamDefinition {
    /// The primary key paths, in the order the source declares them.
    pub primary_key: Vec<Vec<String>>,
    /// The cursor field, when the stream has a named one.
    pub cursor_field: Option<String>,
    /// The kind of the cursor (`datetime`, `incrementing`, `sync_token`), when it has one.
    pub cursor_kind: Option<String>,
}

impl StreamDefinition {
    /// The key as an operator writes it: `id`, `tenant, id`, `address.zip`, or `none`.
    pub fn describe_key(&self) -> String {
        if self.primary_key.is_empty() {
            return "none".to_owned();
        }
        self.primary_key
            .iter()
            .map(|path| path.join("."))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The cursor as an operator writes it: `updated_at (datetime)`, or `none`.
    pub fn describe_cursor(&self) -> String {
        match (&self.cursor_field, &self.cursor_kind) {
            (Some(field), Some(kind)) => format!("{field} ({kind})"),
            (Some(field), None) => field.clone(),
            (None, Some(kind)) => format!("a {kind} cursor"),
            (None, None) => "none".to_owned(),
        }
    }
}

/// The changes of key and cursor from `old` to `new`, each breaking, each naming both sides.
/// `key_matters` is false where the key plays no part in what is stored (an overwrite of objects).
pub fn compare_definitions(
    old: &StreamDefinition,
    new: &StreamDefinition,
    key_matters: bool,
) -> Vec<Change> {
    let mut changes = Vec::new();
    if key_matters && old.primary_key != new.primary_key {
        changes.push(definition_difference(
            KEY_FIELD,
            old.describe_key(),
            new.describe_key(),
        ));
    }
    // A definition recorded before a field was named for the cursor (a streaming stream's
    // position field) has no field: it matches by its kind alone.
    let field_changed = match (&old.cursor_field, &new.cursor_field) {
        (Some(before), Some(now)) => before != now,
        (Some(_), None) => true,
        (None, _) => false,
    };
    if (old.cursor_field.is_some() || old.cursor_kind.is_some())
        && (old.cursor_kind != new.cursor_kind || field_changed)
    {
        changes.push(definition_difference(
            CURSOR_FIELD,
            old.describe_cursor(),
            new.describe_cursor(),
        ));
    }
    changes
}

/// A change of the stream's key or cursor that names the old and the new definition.
pub fn definition_difference(what: &'static str, old: String, new: String) -> Change {
    Change {
        class: DriftClass::Breaking,
        field: what.to_owned(),
        old_type: Some(old),
        new_type: Some(new),
    }
}

/// The classes of `changes`, in order, once each.
pub fn classes(changes: &[Change]) -> Vec<DriftClass> {
    let mut classes = changes
        .iter()
        .map(|change| change.class)
        .collect::<Vec<_>>();
    classes.sort();
    classes.dedup();
    classes
}

/// Whether the two identity documents differ in the shape of their columns only: the wrapper,
/// the mapping policy and every schema keyword outside `properties` and `required` are equal, and
/// every field both documents declare with the same type is equal too. A change this does not
/// hold for is another kind of change of the output, which the commit protocol refuses.
pub fn columns_differ_only(old: &Value, new: &Value) -> bool {
    fn wrapper(document: &Value) -> Option<Map<String, Value>> {
        let object = document.as_object()?;
        if let Some(base) = object.get("base_output") {
            let mut rest = object.clone();
            rest.remove("base_output");
            let inner = wrapper(base)?;
            rest.insert("base".into(), Value::Object(inner));
            return Some(rest);
        }
        let mut rest = object.clone();
        if let Some(schema) = rest.get_mut("schema").and_then(Value::as_object_mut) {
            schema.remove("properties");
            schema.remove("required");
        } else {
            rest.remove("properties");
            rest.remove("required");
        }
        Some(rest)
    }
    let (Some(old_wrapper), Some(new_wrapper)) = (wrapper(old), wrapper(new)) else {
        return false;
    };
    if old_wrapper != new_wrapper {
        return false;
    }
    let (Some(old_schema), Some(new_schema)) = (schema_object(old), schema_object(new)) else {
        return false;
    };
    let (Some(old_properties), Some(new_properties)) = (
        old_schema.get("properties").and_then(Value::as_object),
        new_schema.get("properties").and_then(Value::as_object),
    ) else {
        return false;
    };
    let (Some(old_shape), Some(new_shape)) = (shape_of(old), shape_of(new)) else {
        return false;
    };
    old_properties.iter().all(|(name, definition)| {
        let Some(current) = new_properties.get(name) else {
            return true;
        };
        old_shape.fields.get(name) != new_shape.fields.get(name) || current == definition
    })
}

/// What a pipeline does about additive changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdditivePolicy {
    Apply,
    Refuse,
}

/// What a pipeline does about a removed field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalPolicy {
    /// The column stays and receives null.
    Keep,
    Refuse,
}

/// What a pipeline does about a widened type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WideningPolicy {
    Refuse,
    Apply,
}

/// What a pipeline does about a top-level field of the records that the stream's schema does not
/// declare. Such a field is kept in the raw payload column only, so no column holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UndeclaredPolicy {
    /// Nothing is said about it.
    Ignore,
    /// The run reports the field names at the end of each commit unit and goes on.
    Warn,
    /// The run ends before the commit unit is committed, so the cursor does not move.
    Refuse,
}

/// The `schema_drift` policy of a pipeline, or of one stream. A breaking change is never a
/// setting: it is always refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriftPolicy {
    pub additive: AdditivePolicy,
    pub removal: RemovalPolicy,
    pub widening: WideningPolicy,
    /// What the run does about a field of the records that the schema does not declare. It judges
    /// the records the source sent, not the declared schema, so it is no class of a change.
    pub undeclared: UndeclaredPolicy,
}

impl Default for DriftPolicy {
    fn default() -> Self {
        Self {
            additive: AdditivePolicy::Apply,
            removal: RemovalPolicy::Keep,
            widening: WideningPolicy::Refuse,
            undeclared: UndeclaredPolicy::Ignore,
        }
    }
}

/// The values the policy keys allow, for each class: the pipeline schema and the destination
/// manifests agree with them.
pub const ADDITIVE_VALUES: [&str; 2] = ["apply", "refuse"];
pub const REMOVAL_VALUES: [&str; 2] = ["keep", "refuse"];
pub const WIDENING_VALUES: [&str; 2] = ["refuse", "apply"];
pub const UNDECLARED_VALUES: [&str; 3] = ["ignore", "warn", "refuse"];

/// A `schema_drift` value that is not a mapping of the four keys with allowed values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyError {
    pub key: String,
}

impl DriftPolicy {
    /// The policy a pipeline has when it names none, for a destination that declares `support`
    /// (the `schema_drift` block of its manifest): the engine default where the destination
    /// honours it, else the first value it lists, else a refusal, because a class the destination
    /// cannot carry out must stop the run before anything is written.
    pub fn within(support: &Value) -> DriftPolicy {
        let listed = |key: &str| -> Vec<&str> {
            support
                .get(key)
                .and_then(Value::as_array)
                .map(|values| values.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default()
        };
        let default = DriftPolicy::default();
        let additive = listed("additive");
        let removal = listed("removal");
        let widening = listed("widening");
        DriftPolicy {
            additive: if additive.contains(&"apply") {
                AdditivePolicy::Apply
            } else {
                AdditivePolicy::Refuse
            },
            removal: if removal.contains(&"keep") {
                RemovalPolicy::Keep
            } else {
                RemovalPolicy::Refuse
            },
            widening: if widening.contains(&"refuse") || widening.is_empty() {
                default.widening
            } else {
                WideningPolicy::Apply
            },
            undeclared: default.undeclared,
        }
    }

    /// Read a `schema_drift` value over `base`: a key it does not name keeps the value of `base`.
    pub fn overlay(base: DriftPolicy, value: &Value) -> Result<DriftPolicy, PolicyError> {
        let invalid = |key: &str| PolicyError {
            key: key.to_owned(),
        };
        let object = value.as_object().ok_or_else(|| invalid(""))?;
        let mut policy = base;
        for (key, value) in object {
            let text = value.as_str().ok_or_else(|| invalid(key))?;
            match (key.as_str(), text) {
                ("additive", "apply") => policy.additive = AdditivePolicy::Apply,
                ("additive", "refuse") => policy.additive = AdditivePolicy::Refuse,
                ("removal", "keep") => policy.removal = RemovalPolicy::Keep,
                ("removal", "refuse") => policy.removal = RemovalPolicy::Refuse,
                ("widening", "refuse") => policy.widening = WideningPolicy::Refuse,
                ("widening", "apply") => policy.widening = WideningPolicy::Apply,
                ("undeclared", "ignore") => policy.undeclared = UndeclaredPolicy::Ignore,
                ("undeclared", "warn") => policy.undeclared = UndeclaredPolicy::Warn,
                ("undeclared", "refuse") => policy.undeclared = UndeclaredPolicy::Refuse,
                _ => return Err(invalid(key)),
            }
        }
        Ok(policy)
    }

    /// Whether `class` is applied under this policy.
    pub fn applies(&self, class: DriftClass) -> bool {
        match class {
            DriftClass::Additive => self.additive == AdditivePolicy::Apply,
            DriftClass::Removal => self.removal == RemovalPolicy::Keep,
            DriftClass::Widening => self.widening == WideningPolicy::Apply,
            DriftClass::Breaking => false,
        }
    }

    /// The classes this policy applies that differ from the defaults or are not automatic, for
    /// the check against a destination's declared support.
    pub fn requested(&self) -> Vec<(&'static str, &'static str)> {
        vec![
            (
                "additive",
                match self.additive {
                    AdditivePolicy::Apply => "apply",
                    AdditivePolicy::Refuse => "refuse",
                },
            ),
            (
                "removal",
                match self.removal {
                    RemovalPolicy::Keep => "keep",
                    RemovalPolicy::Refuse => "refuse",
                },
            ),
            (
                "widening",
                match self.widening {
                    WideningPolicy::Refuse => "refuse",
                    WideningPolicy::Apply => "apply",
                },
            ),
        ]
    }
}

/// The policy of every stream of a plan: the pipeline's, and each stream's own over it.
#[derive(Clone, Debug, Default)]
pub struct DriftPolicies {
    pub pipeline: DriftPolicy,
    pub streams: BTreeMap<usize, DriftPolicy>,
    /// The destination writes no typed columns (its manifest says `typed_columns: false`), so the
    /// schema of a stream has no column to drift and the run does not compare it.
    pub unchecked: bool,
}

impl DriftPolicies {
    pub fn of(&self, stream_index: usize) -> DriftPolicy {
        self.streams
            .get(&stream_index)
            .copied()
            .unwrap_or(self.pipeline)
    }
}

/// The outcome of one stream's comparison.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Decision {
    pub applied: Vec<Change>,
    pub refused: Vec<Change>,
}

/// Decide each change by the policy. A breaking change is always refused.
pub fn decide(changes: Vec<Change>, policy: &DriftPolicy) -> Decision {
    let mut decision = Decision::default();
    for change in changes {
        if policy.applies(change.class) {
            decision.applied.push(change);
        } else {
            decision.refused.push(change);
        }
    }
    decision
}

impl Change {
    /// What a widening keeps. An integer that becomes a number is exact only up to 2^53 where the
    /// destination stores a number as binary64 (the files of every object store do), so that
    /// widening does not claim to lose nothing.
    fn widening_exactness(&self) -> &'static str {
        // The spelling of a type carries its nullability ("integer not null").
        fn base(text: Option<&str>) -> Option<&str> {
            text.map(|text| text.trim_end_matches(" not null"))
        }
        match (
            base(self.old_type.as_deref()),
            base(self.new_type.as_deref()),
        ) {
            (Some("integer"), Some("number")) => {
                "a change that is exact for integers up to 2^53 (a number is binary64 in files and in destinations that store it as a double, so a larger integer is rounded)"
            }
            _ => "a change that loses nothing",
        }
    }

    /// The change as a diagnostic of `stream`.
    pub fn diagnostic(&self, stream: &str, outcome: &'static str) -> DriftDiagnostic {
        let refused = outcome == "refused";
        let old = self.old_type.as_deref();
        let new = self.new_type.as_deref();
        let (message, action) = match (self.class, refused) {
            (DriftClass::Additive, false) => (
                format!(
                    "Stream {stream}: field {} is new ({}). The destination adds it, and rows written before it read null.",
                    self.field,
                    new.unwrap_or("unknown")
                ),
                String::new(),
            ),
            (DriftClass::Additive, true) => (
                format!(
                    "Stream {stream}: field {} is new ({}), and schema_drift.additive is refuse. Nothing was written.",
                    self.field,
                    new.unwrap_or("unknown")
                ),
                "Set schema_drift.additive to apply, or reset the stream with runnel state reset --pipeline <file> --stream-key <key> --confirm <key> and run it as a refresh.".to_owned(),
            ),
            (DriftClass::Removal, false) => (
                format!(
                    "Stream {stream}: field {} ({}) is no longer in the schema. Its column stays and new rows read null.",
                    self.field,
                    old.unwrap_or("unknown")
                ),
                String::new(),
            ),
            (DriftClass::Removal, true) => (
                format!(
                    "Stream {stream}: field {} ({}) is no longer in the schema, and schema_drift.removal is refuse. Nothing was written.",
                    self.field,
                    old.unwrap_or("unknown")
                ),
                "Declare the field again, set schema_drift.removal to keep (a destination that lists it), or reset the stream with runnel state reset --pipeline <file> --stream-key <key> --confirm <key> and run it as a refresh.".to_owned(),
            ),
            (DriftClass::Widening, false) => (
                format!(
                    "Stream {stream}: field {} changed from {} to {}, {}, and schema_drift.widening is apply.",
                    self.field,
                    old.unwrap_or("unknown"),
                    new.unwrap_or("unknown"),
                    self.widening_exactness()
                ),
                String::new(),
            ),
            (DriftClass::Widening, true) => (
                format!(
                    "Stream {stream}: field {} changed from {} to {}, {}, and schema_drift.widening is refuse. Nothing was written.",
                    self.field,
                    old.unwrap_or("unknown"),
                    new.unwrap_or("unknown"),
                    self.widening_exactness()
                ),
                "Set schema_drift.widening to apply (a destination that supports it), declare the old type again, or reset the stream with runnel state reset --pipeline <file> --stream-key <key> --confirm <key> and run it as a refresh.".to_owned(),
            ),
            (DriftClass::Breaking, _) => {
                let what = match (old, new) {
                    (Some(old), Some(new)) if self.field == KEY_FIELD => {
                        format!("the primary key changed from {old} to {new}")
                    }
                    (Some(old), Some(new)) if self.field == CURSOR_FIELD => {
                        format!("the cursor changed from {old} to {new}")
                    }
                    (Some(old), Some(new)) => format!(
                        "field {} changed from {old} to {new}",
                        self.field
                    ),
                    (None, Some(new)) => format!(
                        "field {} is new ({new}) and cannot be null, so rows already written cannot hold it",
                        self.field
                    ),
                    (Some(old), None) => format!("field {} ({old}) is gone", self.field),
                    (None, None) => format!("the {} of the stream changed", self.field.replace('_', " ")),
                };
                (
                    format!("Stream {stream}: {what}. This change is never applied. Nothing was written."),
                    BREAKING_ACTION.to_owned(),
                )
            }
        };
        DriftDiagnostic {
            code: self.class.code().to_owned(),
            class: self.class.name().to_owned(),
            stream: stream.to_owned(),
            field: self.field.clone(),
            old_type: self.old_type.clone(),
            new_type: self.new_type.clone(),
            outcome: outcome.to_owned(),
            message,
            action,
        }
    }
}

/// The most field names a report of undeclared fields lists.
pub const UNDECLARED_NAMES_LISTED: usize = 64;
/// The most bytes of each name a report of undeclared fields keeps.
pub const UNDECLARED_NAME_BYTES: usize = 128;

/// `name` cut to at most [`UNDECLARED_NAME_BYTES`], on a character boundary.
fn clipped(name: &str) -> &str {
    if name.len() <= UNDECLARED_NAME_BYTES {
        return name;
    }
    let mut end = UNDECLARED_NAME_BYTES;
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    &name[..end]
}

/// The top-level fields the records of one commit unit of a stream carried that its schema does
/// not declare. Names only, never a value, and at most [`UNDECLARED_NAMES_LISTED`] of them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UndeclaredFields {
    names: BTreeSet<String>,
    /// Occurrences of names past the listed ones.
    others: u64,
    /// Records that carried at least one undeclared field.
    records: u64,
    /// The record ordinal and the field name of the first one seen: where a refusal points.
    first: Option<(usize, String)>,
}

impl UndeclaredFields {
    /// Whether no record of the unit carried an undeclared field.
    pub fn is_empty(&self) -> bool {
        self.records == 0
    }

    /// Count the undeclared `names` of the record at `ordinal`.
    pub fn observe<'a>(&mut self, ordinal: usize, names: impl IntoIterator<Item = &'a str>) {
        let mut carried = false;
        for name in names {
            carried = true;
            let name = clipped(name);
            if self.first.is_none() {
                self.first = Some((ordinal, name.to_owned()));
            }
            if self.names.contains(name) {
                continue;
            }
            if self.names.len() < UNDECLARED_NAMES_LISTED {
                self.names.insert(name.to_owned());
            } else {
                self.others = self.others.saturating_add(1);
            }
        }
        if carried {
            self.records = self.records.saturating_add(1);
        }
    }

    /// The ordinal of the first record that carried one and the name of its first field.
    pub fn first(&self) -> Option<(usize, &str)> {
        self.first
            .as_ref()
            .map(|(ordinal, name)| (*ordinal, name.as_str()))
    }

    /// The listed names, in order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }

    /// The diagnostic of `stream`'s unit under `policy`, or `None` when the policy ignores them
    /// or the unit carried none.
    pub fn diagnostic(&self, stream: &str, policy: UndeclaredPolicy) -> Option<DriftDiagnostic> {
        if self.is_empty() || policy == UndeclaredPolicy::Ignore {
            return None;
        }
        let refused = policy == UndeclaredPolicy::Refuse;
        let listed = self.names().collect::<Vec<_>>().join(", ");
        let more = if self.others > 0 {
            format!(" and {} more occurrences of other names", self.others)
        } else {
            String::new()
        };
        let message = if refused {
            format!(
                "Stream {stream}: {} records carry fields the schema does not declare ({listed}{more}), and schema_drift.undeclared is refuse. The commit unit was not committed and the cursor did not move.",
                self.records
            )
        } else {
            format!(
                "Stream {stream}: {} records carry fields the schema does not declare ({listed}{more}). They are kept in the raw payload column only; no column holds them.",
                self.records
            )
        };
        Some(DriftDiagnostic {
            code: CODE_UNDECLARED.to_owned(),
            class: "undeclared".to_owned(),
            stream: stream.to_owned(),
            field: listed,
            old_type: None,
            new_type: None,
            outcome: if refused { "refused" } else { "reported" }.to_owned(),
            message,
            action: if refused {
                "Declare the fields in the stream's schema (runnel manifest infer-schema --write reads them from a sample), or set schema_drift.undeclared to warn or ignore.".to_owned()
            } else {
                String::new()
            },
        })
    }
}

/// Note what `stream`'s commit unit carried that its schema does not declare, for the tool that
/// started the run, on this thread. Returns whether the policy refuses it.
pub fn note_undeclared(stream: &str, policy: UndeclaredPolicy, fields: &UndeclaredFields) -> bool {
    let Some(diagnostic) = fields.diagnostic(stream, policy) else {
        return false;
    };
    let refused = policy == UndeclaredPolicy::Refuse;
    #[cfg(feature = "otel")]
    crate::telemetry::schema_undeclared(refused);
    NOTED.with(|noted| {
        let mut noted = noted.borrow_mut();
        if refused {
            noted.refused.push(diagnostic.clone());
        }
        noted.undeclared.push(diagnostic);
    });
    refused
}

thread_local! {
    static NOTED: RefCell<Noted> = const { RefCell::new(Noted { applied: Vec::new(), refused: Vec::new(), undeclared: Vec::new(), coerced: Vec::new() }) };
}

#[derive(Default)]
struct Noted {
    applied: Vec<DriftDiagnostic>,
    refused: Vec<DriftDiagnostic>,
    undeclared: Vec<DriftDiagnostic>,
    coerced: Vec<(String, u64)>,
}

/// Note that the normalization of `stream` (`schema_normalization: default`) converted `count`
/// values to their declared type in this run, for the tool that started it, on this thread.
pub fn note_coerced(stream: &str, count: u64) {
    if count == 0 {
        return;
    }
    #[cfg(feature = "otel")]
    crate::telemetry::schema_coerced(count);
    NOTED.with(|noted| noted.borrow_mut().coerced.push((stream.to_owned(), count)));
}

/// The streams whose values the normalization converted since the last take, with the counts,
/// taken. A count, never a value.
pub fn take_coerced() -> Vec<(String, u64)> {
    NOTED.with(|noted| std::mem::take(&mut noted.borrow_mut().coerced))
}

/// Note the decision about `stream` for the tool that started the run, on this thread.
pub fn note(stream: &str, decision: &Decision) {
    #[cfg(feature = "otel")]
    crate::telemetry::schema_drift(decision);
    NOTED.with(|noted| {
        let mut noted = noted.borrow_mut();
        noted.applied.extend(
            decision
                .applied
                .iter()
                .map(|change| change.diagnostic(stream, "applied")),
        );
        noted.refused.extend(
            decision
                .refused
                .iter()
                .map(|change| change.diagnostic(stream, "refused")),
        );
    });
}

/// Note a diagnostic that is not a schema change (what a run did about a changed cursor: it
/// continued, started the stream again, or was refused for another source), for the tool that
/// started the run, on this thread. It prints with the others.
pub fn note_diagnostic(diagnostic: DriftDiagnostic) {
    NOTED.with(|noted| noted.borrow_mut().refused.push(diagnostic));
}

/// The changes this thread noted as applied since the last take, taken.
pub fn take_applied() -> Vec<DriftDiagnostic> {
    NOTED.with(|noted| std::mem::take(&mut noted.borrow_mut().applied))
}

/// The changes this thread noted as refused since the last take, taken.
pub fn take_refused() -> Vec<DriftDiagnostic> {
    NOTED.with(|noted| std::mem::take(&mut noted.borrow_mut().refused))
}

/// The reports of undeclared fields this thread noted since the last take, taken: `reported` for
/// a run that went on, `refused` for the one that ended. A refused one is also in
/// [`take_refused`], where the tool that started the run prints it.
pub fn take_undeclared() -> Vec<DriftDiagnostic> {
    NOTED.with(|noted| std::mem::take(&mut noted.borrow_mut().undeclared))
}

pub(crate) fn refused() -> Vec<DriftDiagnostic> {
    NOTED.with(|noted| noted.borrow().refused.clone())
}

#[cfg(test)]
#[path = "../tests/unit/schema_drift/tests.rs"]
mod tests;
