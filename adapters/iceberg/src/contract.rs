//! The `table: iceberg` contract: the rules an object destination applies to an Iceberg table, the
//! check that a document declares one, and the settings its snapshot publication reads. The core
//! runs the rules through its table-format hook, so `runnel-core` names no Iceberg rule.
use runnel_core::destinations::{TableFormat, destination_document, register_table_format};
use runnel_core::mapping::MetadataNames;
use runnel_core::{Diagnostic, diagnostic, execution};
use serde_json::{Map, Value, json};
use std::sync::Arc;

/// The table's JSON schema with the `_runnel_*` control columns, which the sink writes into every
/// data file; the table takes them with the reserved field IDs of `runnel_formats::iceberg`.
pub fn with_control_columns(json_schema: &Value) -> Value {
    let mut schema = json_schema.clone();
    let names = MetadataNames::new();
    if let Some(object) = schema.as_object_mut() {
        let properties = object.entry("properties").or_insert_with(|| json!({}));
        if let Some(properties) = properties.as_object_mut() {
            for (name, property) in names.format_properties() {
                properties.insert(name, property);
            }
        }
        let required = object.entry("required").or_insert_with(|| json!([]));
        if let Some(required) = required.as_array_mut() {
            for name in names.required() {
                let name = Value::String(name.to_owned());
                if !required.contains(&name) {
                    required.push(name);
                }
            }
        }
    }
    schema
}

/// The BigLake REST host. A BigLake document's uri must name it, so Google's token never goes elsewhere.
const BIGLAKE_HOST: &str = "biglake.googleapis.com";
const CATALOG_CODE: &str = "RNL-DESTINATION-ICEBERG-CATALOG-INVALID";
const CATALOG_MESSAGE: &str =
    "The catalog must be biglake with an https uri and a non-empty warehouse.";
const BIGLAKE_HOST_MESSAGE: &str = "A biglake catalog uri must be an https URL on biglake.googleapis.com, without userinfo, query or fragment.";
const BIGLAKE_AUTH_MESSAGE: &str = "A biglake catalog takes no auth or credentials_ref; Google application default credentials authenticate it.";
const REST_MESSAGE: &str = "A rest catalog needs an https uri of at most 2048 bytes without userinfo, query or fragment, and a non-empty warehouse of at most 2048 bytes when given.";
const AUTH_TYPE_MESSAGE: &str = "Catalog auth.type must be none, bearer or oauth2.";
const SCOPE_MESSAGE: &str = "Catalog auth.scope needs oauth2 and 1 to 256 characters of letters, digits, colon, dot, underscore, space or hyphen.";
const TOKEN_URI_MESSAGE: &str =
    "Catalog auth.token_uri needs oauth2 and an https uri without userinfo, query or fragment.";
const CREDENTIALS_REQUIRED_MESSAGE: &str =
    "Bearer and oauth2 auth need credentials_ref, a valid secret reference.";
const CREDENTIALS_FORBIDDEN_MESSAGE: &str = "Catalog auth none takes no credentials_ref.";
const TABLE_TEMPLATE_MESSAGE: &str = "An Iceberg table template needs exactly one {stream} placeholder, with letters, digits, underscores or hyphens around it, and at most 128 characters after expansion.";
const TABLE_LOCATION_MESSAGE: &str = "iceberg.table_location must start with this destination's bucket as gs://<bucket>/, and contain no .. or ?.";

/// Registers the Iceberg table format with the core. The first registration of a name wins, so a
/// repeated call changes nothing and returns `false`.
pub fn register() -> bool {
    register_table_format(Arc::new(IcebergTableFormat))
}

/// The `iceberg` table format. The core runs its rules where a destination names the `iceberg` table.
struct IcebergTableFormat;

impl TableFormat for IcebergTableFormat {
    fn name(&self) -> &'static str {
        "iceberg"
    }

    fn validate(&self, destination: &Value, selected: usize, errors: &mut Vec<Diagnostic>) {
        validate_iceberg(destination, selected, errors);
    }
}

/// Whether a destination document declares `table: iceberg`. A document that does not parse, or
/// names no table, does not.
pub fn declares_iceberg_table(destination: &[u8]) -> bool {
    destination_document(destination)
        .and_then(|value| {
            value
                .get("table")
                .and_then(Value::as_str)
                .map(|table| table == "iceberg")
        })
        .unwrap_or(false)
}

/// `table: iceberg` writes Parquet data files and commits them as an Iceberg table through a REST
/// catalog, the way Airbyte's GCS data lake connector does with BigLake. `append_deduped` needs
/// merge-on-read equality deletes, which this release does not implement.
fn validate_iceberg(destination: &Value, selected: usize, errors: &mut Vec<Diagnostic>) {
    match destination.get("table").and_then(Value::as_str) {
        None | Some("files") => return,
        Some("iceberg") => {}
        Some(_) => {
            errors.push(diagnostic(
                "RNL-DESTINATION-TABLE-INVALID",
                "destination",
                "/table",
                "Destination table must be files or iceberg.",
            ));
            return;
        }
    }
    // One selected stream takes a plain table name; several take a `{stream}` template, one table each.
    let templated = destination
        .pointer("/iceberg/table")
        .and_then(Value::as_str)
        .is_some_and(|table| split_template(table).is_some());
    if (templated && selected == 0) || (!templated && selected != 1) {
        errors.push(diagnostic(
            "RNL-DESTINATION-ICEBERG-STREAM-COUNT",
            "destination",
            "/streams",
            "An Iceberg table publishes exactly one selected stream in this release.",
        ));
    }
    if destination.get("format").and_then(Value::as_str) != Some("parquet") {
        errors.push(diagnostic(
            "RNL-DESTINATION-ICEBERG-FORMAT-INVALID",
            "destination",
            "/format",
            "An Iceberg table writes Parquet data files.",
        ));
    }
    let write_mode = destination
        .get("write_mode")
        .and_then(Value::as_str)
        .and_then(execution::WriteMode::parse);
    if write_mode.is_none() {
        errors.push(diagnostic(
            "RNL-DESTINATION-ICEBERG-WRITE-MODE-INVALID",
            "destination",
            "/write_mode",
            "An Iceberg table supports append, append_deduped, overwrite and overwrite_deduped.",
        ));
    }
    // A deduplicated view is only duplicate-free when it is merged every run. With deferred
    // compaction the committed view can hold duplicates, and the snapshot would publish them.
    if write_mode == Some(execution::WriteMode::AppendDeduped)
        && destination
            .get("compact_every_runs")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            != 1
    {
        errors.push(diagnostic(
            "RNL-DESTINATION-ICEBERG-COMPACTION-INVALID",
            "destination",
            "/compact_every_runs",
            "append_deduped on an Iceberg table needs compact_every_runs 1, so each snapshot is duplicate-free.",
        ));
    }
    // A top-level date_partitioning becomes one identity partition on the date column. The core
    // applies the shared date rules to it (run-level publication, immediate compaction),
    // and Parquet is required above. A stream override names its own partitioning, which the table's
    // one spec cannot take, so it is refused here.
    if stream_overrides_date_partitioning(destination) {
        errors.push(diagnostic(
            "RNL-DESTINATION-ICEBERG-PARTITIONING-INVALID",
            "destination",
            "/stream_overrides",
            "An Iceberg table takes date_partitioning in the output block only; remove it from the stream.",
        ));
    }
    let Some(iceberg) = destination.get("iceberg").and_then(Value::as_object) else {
        errors.push(diagnostic(
            "RNL-DESTINATION-ICEBERG-INVALID",
            "destination",
            "/iceberg",
            "An Iceberg table requires iceberg.catalog, iceberg.namespace and iceberg.table.",
        ));
        return;
    };
    validate_catalog(iceberg, destination, errors);
    for name in ["namespace", "table"] {
        let value = iceberg.get(name).and_then(Value::as_str);
        // A table text with a brace is a template attempt: it has its own rule and message.
        let template_attempt =
            name == "table" && value.is_some_and(|value| value.contains(['{', '}']));
        let valid = if template_attempt {
            value.is_some_and(|value| split_template(value).is_some())
        } else {
            value.is_some_and(is_identifier)
        };
        if !valid {
            errors.push(diagnostic(
                "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID",
                "destination",
                if name == "namespace" {
                    "/iceberg/namespace"
                } else {
                    "/iceberg/table"
                },
                if template_attempt {
                    TABLE_TEMPLATE_MESSAGE
                } else {
                    "Iceberg namespace and table names must be 1-128 letters, digits, underscores or hyphens."
                },
            ));
        }
    }
}

/// The longest Iceberg namespace or table name.
const MAX_IDENTIFIER: usize = 128;
/// Where a template takes the stream's name.
const STREAM_PLACEHOLDER: &str = "{stream}";

/// 1 to 128 letters, digits, underscores or hyphens.
fn is_identifier(text: &str) -> bool {
    (1..=MAX_IDENTIFIER).contains(&text.len()) && text.chars().all(is_identifier_char)
}

fn is_identifier_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '-'
}

/// The text before and after the one `{stream}` of a template. The text around it is identifier
/// characters only, and leaves room for at least one character of the stream's name.
fn split_template(table: &str) -> Option<(&str, &str)> {
    let mut parts = table.split(STREAM_PLACEHOLDER);
    let (Some(before), Some(after), None) = (parts.next(), parts.next(), parts.next()) else {
        return None;
    };
    let plain = before.chars().chain(after.chars()).all(is_identifier_char);
    (plain && before.len() + after.len() < MAX_IDENTIFIER).then_some((before, after))
}

/// Why a stream list has no table names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableNameError {
    /// The table is neither a plain identifier nor a template with exactly one `{stream}`.
    Template,
    /// A plain table name takes exactly one stream.
    StreamCount,
    /// A stream's name has no character.
    EmptyStreamName,
    /// A table name is over 128 characters after expansion.
    TooLong,
    /// Two streams map to one table name.
    Collision,
}

impl TableNameError {
    /// What an operator reads. It names no stream and no value.
    pub fn message(self) -> &'static str {
        match self {
            Self::Template => TABLE_TEMPLATE_MESSAGE,
            Self::StreamCount => {
                "A plain iceberg.table takes exactly one selected stream; use a {stream} template for several."
            }
            Self::EmptyStreamName => "A selected stream has no name to put in iceberg.table.",
            Self::TooLong => {
                "A table name made from iceberg.table and a stream name is over 128 characters."
            }
            Self::Collision => {
                "Two selected streams map to one table name; characters outside letters, digits and underscores become underscores."
            }
        }
    }
}

/// The table of one stream: the template with `{stream}` replaced by the stream's name, each character
/// outside `[A-Za-z0-9_]` turned into `_`. `None` when `template` is not a template, the name is empty,
/// or the result is over 128 characters.
pub fn iceberg_table_name(template: &str, stream_key: &str) -> Option<String> {
    expand(template, stream_key).ok()
}

fn expand(template: &str, stream_key: &str) -> Result<String, TableNameError> {
    let (before, after) = split_template(template).ok_or(TableNameError::Template)?;
    let sanitized: String = stream_key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        return Err(TableNameError::EmptyStreamName);
    }
    let name = format!("{before}{sanitized}{after}");
    if name.len() > MAX_IDENTIFIER {
        return Err(TableNameError::TooLong);
    }
    Ok(name)
}

/// The table of each stream, in the order of `stream_keys`. A template gives one table per stream and
/// refuses two streams that map to one name. A plain identifier names the table of exactly one stream.
pub fn table_names<K: AsRef<str>>(
    template: &str,
    stream_keys: &[K],
) -> Result<Vec<String>, TableNameError> {
    if !template.contains(['{', '}']) && is_identifier(template) {
        return match stream_keys {
            [_] => Ok(vec![template.to_owned()]),
            _ => Err(TableNameError::StreamCount),
        };
    }
    let mut names = Vec::with_capacity(stream_keys.len());
    for key in stream_keys {
        let name = expand(template, key.as_ref())?;
        if names.contains(&name) {
            return Err(TableNameError::Collision);
        }
        names.push(name);
    }
    Ok(names)
}

/// Whether a stream override names date partitioning, as a policy or as `null`. The table has one spec.
fn stream_overrides_date_partitioning(destination: &Value) -> bool {
    destination
        .get("stream_overrides")
        .and_then(Value::as_object)
        .is_some_and(|overrides| {
            overrides
                .values()
                .any(|value| value.get("date_partitioning").is_some())
        })
}

/// The catalog block: `biglake` keeps its rules, `rest` is a generic Iceberg REST catalog with an auth
/// mode. Any other type, or no catalog object, is refused with the BigLake message the golden pins.
fn validate_catalog(
    iceberg: &Map<String, Value>,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let catalog = iceberg.get("catalog").and_then(Value::as_object);
    let kind = catalog
        .and_then(|catalog| catalog.get("type"))
        .and_then(Value::as_str);
    match (catalog, kind) {
        (Some(catalog), Some("biglake")) => validate_biglake(catalog, errors),
        (Some(catalog), Some("rest")) => validate_rest(catalog, errors),
        _ => push_catalog(errors, CATALOG_MESSAGE),
    }
    validate_table_location(iceberg, destination, errors);
}

fn push_catalog(errors: &mut Vec<Diagnostic>, message: &'static str) {
    errors.push(diagnostic(
        CATALOG_CODE,
        "destination",
        "/iceberg/catalog",
        message,
    ));
}

fn validate_biglake(catalog: &Map<String, Value>, errors: &mut Vec<Diagnostic>) {
    let uri = catalog.get("uri").and_then(Value::as_str).unwrap_or("");
    let warehouse_valid = catalog
        .get("warehouse")
        .and_then(Value::as_str)
        .is_some_and(|warehouse| !warehouse.trim().is_empty() && warehouse.len() <= 2048);
    if !uri.starts_with("https://") || !warehouse_valid {
        push_catalog(errors, CATALOG_MESSAGE);
    } else if https_authority(uri) != Some(BIGLAKE_HOST) {
        push_catalog(errors, BIGLAKE_HOST_MESSAGE);
    }
    if catalog.contains_key("auth") || catalog.contains_key("credentials_ref") {
        push_catalog(errors, BIGLAKE_AUTH_MESSAGE);
    }
}

fn validate_rest(catalog: &Map<String, Value>, errors: &mut Vec<Diagnostic>) {
    let uri_valid = catalog
        .get("uri")
        .and_then(Value::as_str)
        .is_some_and(|uri| uri.len() <= 2048 && https_authority(uri).is_some());
    let warehouse_valid = match catalog.get("warehouse") {
        None => true,
        Some(Value::String(warehouse)) => !warehouse.trim().is_empty() && warehouse.len() <= 2048,
        Some(_) => false,
    };
    if !uri_valid || !warehouse_valid {
        push_catalog(errors, REST_MESSAGE);
    }
    let kind = validate_auth(catalog, errors);
    validate_credentials_ref(catalog, kind, errors);
}

/// The auth block. `type` defaults to `none`; `scope` and `token_uri` belong to `oauth2` only.
/// Returns the auth type when it is valid, so the credential check knows what it must find.
fn validate_auth<'a>(
    catalog: &'a Map<String, Value>,
    errors: &mut Vec<Diagnostic>,
) -> Option<&'a str> {
    let auth = match catalog.get("auth") {
        None => None,
        Some(Value::Object(auth)) => Some(auth),
        Some(_) => {
            push_catalog(errors, AUTH_TYPE_MESSAGE);
            return None;
        }
    };
    let kind = match auth.and_then(|auth| auth.get("type")) {
        None => "none",
        Some(Value::String(kind)) if matches!(kind.as_str(), "none" | "bearer" | "oauth2") => {
            kind.as_str()
        }
        Some(_) => {
            push_catalog(errors, AUTH_TYPE_MESSAGE);
            return None;
        }
    };
    if let Some(scope) = auth.and_then(|auth| auth.get("scope")) {
        let valid = scope.as_str().is_some_and(|scope| {
            (1..=256).contains(&scope.len())
                && scope
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b":._ -".contains(&byte))
        });
        if kind != "oauth2" || !valid {
            push_catalog(errors, SCOPE_MESSAGE);
        }
    }
    if let Some(token_uri) = auth.and_then(|auth| auth.get("token_uri")) {
        let valid = token_uri
            .as_str()
            .is_some_and(|uri| uri.len() <= 2048 && https_authority(uri).is_some());
        if kind != "oauth2" || !valid {
            push_catalog(errors, TOKEN_URI_MESSAGE);
        }
    }
    Some(kind)
}

/// The credential names a secret reference, and `none` takes none. Skipped when the auth type is
/// already refused.
fn validate_credentials_ref(
    catalog: &Map<String, Value>,
    kind: Option<&str>,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(kind) = kind else { return };
    let reference = catalog.get("credentials_ref");
    if reference
        .and_then(Value::as_str)
        .is_some_and(runnel_core::secrets::names_reserved_variable)
    {
        errors.push(diagnostic(
            "RNL-SECRET-ENV-RESERVED",
            "destination",
            "/iceberg/catalog/credentials_ref",
            "A secret given as env: may not name a serve token variable.",
        ));
        return;
    }
    let message = if kind == "none" {
        reference.map(|_| CREDENTIALS_FORBIDDEN_MESSAGE)
    } else {
        let valid = reference
            .and_then(Value::as_str)
            .is_some_and(runnel_core::secrets::reference_is_valid);
        (!valid).then_some(CREDENTIALS_REQUIRED_MESSAGE)
    };
    if let Some(message) = message {
        errors.push(diagnostic(
            CATALOG_CODE,
            "destination",
            "/iceberg/catalog/credentials_ref",
            message,
        ));
    }
}

/// The table location, when named: under this destination's own bucket, with a path, and no `..` or `?`.
/// The destination type decides the scheme.
fn validate_table_location(
    iceberg: &Map<String, Value>,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(location) = iceberg.get("table_location") else {
        return;
    };
    let scheme = match destination.get("type").and_then(Value::as_str) {
        Some("gcs") => "gs",
        _ => "",
    };
    let bucket = destination
        .get("bucket")
        .and_then(Value::as_str)
        .unwrap_or("");
    let prefix = format!("{scheme}://{bucket}/");
    let valid = location.as_str().is_some_and(|location| {
        !scheme.is_empty()
            && !bucket.is_empty()
            && location.len() > prefix.len()
            && location.starts_with(prefix.as_str())
            && !location.contains("..")
            && !location.contains('?')
    });
    if !valid {
        errors.push(diagnostic(
            CATALOG_CODE,
            "destination",
            "/iceberg/table_location",
            TABLE_LOCATION_MESSAGE,
        ));
    }
}

/// The host and port of an https URI with no userinfo, query, fragment, space or control byte.
fn https_authority(uri: &str) -> Option<&str> {
    let authority = uri.strip_prefix("https://")?.split('/').next()?;
    let plain = !authority.is_empty()
        && !authority.contains('@')
        && !uri.contains(['?', '#'])
        && uri.bytes().all(|byte| byte > 0x20 && byte < 0x7f);
    plain.then_some(authority)
}

/// Where a `table: iceberg` destination's table is, and what it holds, as the document declares them.
pub struct TableSettings {
    pub bucket: String,
    pub catalog: CatalogSettings,
    pub namespace: String,
    pub table: String,
    /// The table's location, when the document names one.
    pub table_location: Option<String>,
    pub schema: Value,
    pub write_mode: String,
}

/// The catalog a document declares, with its endpoint and warehouse as written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogSettings {
    /// BigLake, authenticated by Google's application default credentials.
    BigLake { uri: String, warehouse: String },
    /// A generic Iceberg REST catalog. The warehouse is optional.
    Rest {
        uri: String,
        warehouse: Option<String>,
        auth: RestAuth,
    },
}

/// A REST catalog's authentication. The credential is a secret reference, read when the run starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestAuth {
    None,
    Bearer {
        credentials_ref: String,
    },
    OAuth2 {
        credentials_ref: String,
        scope: Option<String>,
        token_uri: Option<String>,
    },
}

impl TableSettings {
    /// Reads the settings from a parsed destination document. A missing value fails, naming its pointer.
    pub fn from_destination(destination: &Value) -> Result<Self, String> {
        let text = |pointer: &str| {
            destination
                .pointer(pointer)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("{pointer} missing"))
        };
        let catalog = match text("/iceberg/catalog/type")?.as_str() {
            "biglake" => CatalogSettings::BigLake {
                uri: text("/iceberg/catalog/uri")?,
                warehouse: text("/iceberg/catalog/warehouse")?,
            },
            "rest" => CatalogSettings::Rest {
                uri: text("/iceberg/catalog/uri")?,
                warehouse: text("/iceberg/catalog/warehouse").ok(),
                auth: rest_auth(destination)?,
            },
            _ => return Err("/iceberg/catalog/type unknown".to_owned()),
        };
        Ok(Self {
            bucket: text("/bucket")?,
            catalog,
            namespace: text("/iceberg/namespace")?,
            table: text("/iceberg/table")?,
            table_location: destination
                .pointer("/iceberg/table_location")
                .and_then(Value::as_str)
                .map(str::to_owned),
            schema: destination.get("schema").cloned().ok_or("schema missing")?,
            write_mode: destination
                .get("write_mode")
                .and_then(Value::as_str)
                .unwrap_or("append")
                .to_owned(),
        })
    }
}

/// The REST auth a validated document declares. A missing `auth.type` is `none`.
fn rest_auth(destination: &Value) -> Result<RestAuth, String> {
    let text = |pointer: &str| {
        destination
            .pointer(pointer)
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let reference = || {
        text("/iceberg/catalog/credentials_ref")
            .ok_or_else(|| "/iceberg/catalog/credentials_ref missing".to_owned())
    };
    Ok(match text("/iceberg/catalog/auth/type").as_deref() {
        Some("bearer") => RestAuth::Bearer {
            credentials_ref: reference()?,
        },
        Some("oauth2") => RestAuth::OAuth2 {
            credentials_ref: reference()?,
            scope: text("/iceberg/catalog/auth/scope"),
            token_uri: text("/iceberg/catalog/auth/token_uri"),
        },
        _ => RestAuth::None,
    })
}

#[cfg(test)]
#[path = "../tests/unit/contract/iceberg_validation_tests.rs"]
mod iceberg_validation_tests;

#[cfg(test)]
#[path = "../tests/unit/contract/table_name_tests.rs"]
mod table_name_tests;

#[cfg(test)]
#[path = "../tests/unit/contract/settings_tests.rs"]
mod settings_tests;
