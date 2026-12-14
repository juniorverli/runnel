//! The `table: iceberg` contract: the rules an object destination applies to an Iceberg table, the
//! check that a document declares one, and the settings its snapshot publication reads. The core
//! runs the rules through its table-format hook, so `runnel-core` names no Iceberg rule.
use crate::catalog::{ClientAuth, LocationScheme};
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
const BIGLAKE_STORE_MESSAGE: &str = "A biglake catalog fronts Cloud Storage; use a rest catalog with an s3 or azure_blob destination.";
const BIGLAKE_AUTH_MESSAGE: &str = "A biglake catalog takes no auth or credentials_ref; Google application default credentials authenticate it.";
const REST_MESSAGE: &str = "A rest catalog needs an https uri of at most 2048 bytes without userinfo, query or fragment, and a non-empty warehouse of at most 2048 bytes when given.";
const LOOPBACK_MESSAGE: &str = "Catalog allow_insecure_loopback must be true or false, and true takes a rest catalog; it is for a catalog on this machine and allows plain http on 127.0.0.1, localhost or [::1] with a port other than 80.";
const BIGLAKE_LOOPBACK_MESSAGE: &str = "A biglake catalog takes no allow_insecure_loopback.";
const AUTH_TYPE_MESSAGE: &str = "Catalog auth.type must be none, bearer, oauth2 or sigv4.";
const SIGV4_MESSAGE: &str = "Catalog auth sigv4 needs a region such as us-east-1, service glue or s3tables, and an https uri on <service>.<region>.amazonaws.com; region and service belong to sigv4 only.";
const CREDENTIALS_OPTIONAL_MESSAGE: &str = "Catalog auth sigv4 takes an optional credentials_ref, a valid secret reference; without it the AWS credential chain signs.";
const CLIENT_AUTH_MESSAGE: &str = "Catalog auth.client_auth needs oauth2 and must be body or basic; basic sends the client id and secret as HTTP Basic authentication, and the client id may not hold a colon.";
const SCOPE_MESSAGE: &str = "Catalog auth.scope needs oauth2 and 1 to 256 characters of letters, digits, colon, dot, underscore, space or hyphen.";
const TOKEN_URI_MESSAGE: &str =
    "Catalog auth.token_uri needs oauth2 and an https uri without userinfo, query or fragment.";
const CREDENTIALS_REQUIRED_MESSAGE: &str =
    "Bearer and oauth2 auth need credentials_ref, a valid secret reference.";
const CREDENTIALS_FORBIDDEN_MESSAGE: &str = "Catalog auth none takes no credentials_ref.";
const GLUE_CODE: &str = "RNL-DESTINATION-ICEBERG-GLUE-INVALID";
const GLUE_WAREHOUSE_MESSAGE: &str =
    "A glue catalog needs a warehouse that is the 12-digit AWS account ID.";
const GLUE_STORE_MESSAGE: &str =
    "A glue catalog needs an s3 destination: AWS Glue registers tables stored in Amazon S3.";
const GLUE_LOCATION_MESSAGE: &str = "A glue catalog needs iceberg.table_location, an s3://<bucket>/ location, because a Glue database has no default table location.";
const GLUE_IDENTIFIER_MESSAGE: &str = "A glue catalog takes namespace and table names of lowercase letters, digits and underscores only.";
const TABLE_TEMPLATE_MESSAGE: &str = "An Iceberg table template needs exactly one {stream} placeholder, with letters, digits, underscores or hyphens around it, and at most 128 characters after expansion.";
const TABLE_LOCATION_MESSAGE: &str = "iceberg.table_location must start with this destination's bucket as gs://<bucket>/, and contain no .. or ?.";
const TABLE_LOCATION_S3_MESSAGE: &str = "iceberg.table_location must start with this destination's bucket as s3://<bucket>/, and contain no .. or ?.";
const TABLE_LOCATION_ABFSS_MESSAGE: &str = "iceberg.table_location must start with this destination's container and storage account as abfss://<container>@<account>.dfs.core.windows.net/, and contain no .. or ?.";
const S3TABLES_STORE_MESSAGE: &str =
    "An s3tables catalog needs an s3 destination: Amazon S3 Tables are tables of Amazon S3.";
const S3TABLES_WAREHOUSE_MESSAGE: &str = "An s3tables catalog needs a warehouse that is a table bucket ARN, arn:aws:s3tables:<region>:<12-digit account>:bucket/<name>, in the region of the signature.";
const S3TABLES_NAMESPACE_MESSAGE: &str =
    "An s3tables or biglake catalog takes a namespace of one level, with no dot.";
const NAMESPACE_MESSAGE: &str = "Iceberg namespace must be 1 to 8 levels separated by dots, each 1-128 letters, digits, underscores or hyphens.";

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
        } else if name == "namespace" {
            value.is_some_and(is_namespace)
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
                } else if name == "namespace" {
                    NAMESPACE_MESSAGE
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

/// The most levels a nested namespace has.
const MAX_NAMESPACE_LEVELS: usize = 8;
/// The levels of a nested namespace are written with this separator.
const NAMESPACE_SEPARATOR: char = '.';

/// 1 to 8 levels separated by dots, each an identifier. A namespace of one level is an identifier.
fn is_namespace(text: &str) -> bool {
    let mut levels = 0;
    for level in text.split(NAMESPACE_SEPARATOR) {
        levels += 1;
        if levels > MAX_NAMESPACE_LEVELS || !is_identifier(level) {
            return false;
        }
    }
    true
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
        (Some(catalog), Some("biglake")) => validate_biglake(catalog, destination, errors),
        (Some(catalog), Some("rest")) => validate_rest(catalog, errors),
        _ => push_catalog(errors, CATALOG_MESSAGE),
    }
    validate_table_location(iceberg, destination, errors);
    if let Some(catalog) = catalog.filter(|catalog| is_glue(catalog)) {
        validate_glue(catalog, iceberg, destination, errors);
    }
    if let Some(catalog) = catalog.filter(|catalog| is_s3tables(catalog)) {
        validate_s3tables(catalog, destination, errors);
    }
    // The catalogs with one level of namespaces refuse a nested one before any request.
    let one_level = kind == Some("biglake") || catalog.is_some_and(is_s3tables);
    if one_level
        && iceberg
            .get("namespace")
            .and_then(Value::as_str)
            .is_some_and(|namespace| namespace.contains(NAMESPACE_SEPARATOR))
    {
        errors.push(diagnostic(
            "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID",
            "destination",
            "/iceberg/namespace",
            S3TABLES_NAMESPACE_MESSAGE,
        ));
    }
}

/// Whether a rest catalog signs for AWS Glue.
fn is_glue(catalog: &Map<String, Value>) -> bool {
    signs_for(catalog, "glue")
}

/// Whether a rest catalog signs for Amazon S3 Tables.
fn is_s3tables(catalog: &Map<String, Value>) -> bool {
    signs_for(catalog, "s3tables")
}

/// Whether a rest catalog signs with SigV4 for the AWS service `service`.
fn signs_for(catalog: &Map<String, Value>, service: &str) -> bool {
    catalog.get("type").and_then(Value::as_str) == Some("rest")
        && catalog
            .get("auth")
            .and_then(Value::as_object)
            .is_some_and(|auth| {
                auth.get("type").and_then(Value::as_str) == Some("sigv4")
                    && auth.get("service").and_then(Value::as_str) == Some(service)
            })
}

/// The rules of the Amazon S3 Tables Iceberg endpoint, kept as validation rules keyed on
/// `auth.service`: the warehouse is a table bucket ARN in the region of the signature, and the
/// destination is an s3 one. UNVERIFIED against a live account, like the Glue rules: the shape of the
/// ARN is from the documentation as remembered, and whether this endpoint takes a table location in
/// the destination's own bucket is not known (see the S3 Tables note of the Iceberg page).
fn validate_s3tables(
    catalog: &Map<String, Value>,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let region = catalog
        .get("auth")
        .and_then(Value::as_object)
        .and_then(|auth| auth.get("region"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let warehouse = catalog
        .get("warehouse")
        .and_then(Value::as_str)
        .and_then(|warehouse| warehouse.strip_prefix("arn:aws:s3tables:"))
        .and_then(|rest| {
            let mut parts = rest.splitn(3, ':');
            Some((parts.next()?, parts.next()?, parts.next()?))
        })
        .is_some_and(|(arn_region, account, resource)| {
            !region.is_empty()
                && arn_region == region
                && account.len() == 12
                && account.bytes().all(|byte| byte.is_ascii_digit())
                && resource
                    .strip_prefix("bucket/")
                    .is_some_and(is_table_bucket_name)
        });
    if !warehouse {
        errors.push(diagnostic(
            CATALOG_CODE,
            "destination",
            "/iceberg/catalog/warehouse",
            S3TABLES_WAREHOUSE_MESSAGE,
        ));
    }
    if destination.get("type").and_then(Value::as_str) != Some("s3") {
        push_catalog(errors, S3TABLES_STORE_MESSAGE);
    }
}

/// A table bucket name: 3 to 63 lowercase letters, digits and hyphens, starting and ending with a
/// letter or a digit.
fn is_table_bucket_name(name: &str) -> bool {
    (3..=63).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

/// The rules of the AWS Glue Iceberg catalog, kept as validation rules keyed on `auth.service` and not
/// as branches on a product name elsewhere. Every rule here is from memory of how Glue behaves and is
/// UNVERIFIED against a live account: check each one before its message is final.
fn validate_glue(
    catalog: &Map<String, Value>,
    iceberg: &Map<String, Value>,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let mut push = |path: &str, message: &'static str| {
        errors.push(diagnostic(GLUE_CODE, "destination", path, message));
    };
    // The warehouse is the AWS account ID, which Glue calls the catalog ID.
    let account = catalog
        .get("warehouse")
        .and_then(Value::as_str)
        .is_some_and(|warehouse| {
            warehouse.len() == 12 && warehouse.bytes().all(|byte| byte.is_ascii_digit())
        });
    if !account {
        push("/iceberg/catalog/warehouse", GLUE_WAREHOUSE_MESSAGE);
    }
    if destination.get("type").and_then(Value::as_str) != Some("s3") {
        push("/iceberg/catalog", GLUE_STORE_MESSAGE);
    }
    if !iceberg.contains_key("table_location") {
        push("/iceberg/table_location", GLUE_LOCATION_MESSAGE);
    }
    for (name, path) in [
        ("namespace", "/iceberg/namespace"),
        ("table", "/iceberg/table"),
    ] {
        // The `{stream}` placeholder of a table template is checked where it expands.
        let lowercase = iceberg
            .get(name)
            .and_then(Value::as_str)
            .is_none_or(|value| {
                value
                    .replace(STREAM_PLACEHOLDER, "")
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
            });
        if !lowercase {
            push(path, GLUE_IDENTIFIER_MESSAGE);
        }
    }
}

fn push_catalog(errors: &mut Vec<Diagnostic>, message: &'static str) {
    errors.push(diagnostic(
        CATALOG_CODE,
        "destination",
        "/iceberg/catalog",
        message,
    ));
}

fn validate_biglake(
    catalog: &Map<String, Value>,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    // BigLake fronts Cloud Storage only, so an s3 or azure_blob destination cannot publish to it.
    if matches!(
        destination.get("type").and_then(Value::as_str),
        Some("s3" | "azure_blob")
    ) {
        push_catalog(errors, BIGLAKE_STORE_MESSAGE);
    }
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
    if catalog.contains_key("allow_insecure_loopback") {
        push_catalog(errors, BIGLAKE_LOOPBACK_MESSAGE);
    }
}

fn validate_rest(catalog: &Map<String, Value>, errors: &mut Vec<Diagnostic>) {
    let loopback = match catalog.get("allow_insecure_loopback") {
        None => false,
        Some(Value::Bool(allowed)) => *allowed,
        Some(_) => {
            push_catalog(errors, LOOPBACK_MESSAGE);
            false
        }
    };
    let uri_valid = catalog
        .get("uri")
        .and_then(Value::as_str)
        .is_some_and(|uri| uri.len() <= 2048 && catalog_authority(uri, loopback).is_some());
    let warehouse_valid = match catalog.get("warehouse") {
        None => true,
        Some(Value::String(warehouse)) => !warehouse.trim().is_empty() && warehouse.len() <= 2048,
        Some(_) => false,
    };
    if !uri_valid || !warehouse_valid {
        push_catalog(errors, REST_MESSAGE);
    }
    let kind = validate_auth(catalog, loopback, errors);
    validate_credentials_ref(catalog, kind, errors);
}

/// The auth block. `type` defaults to `none`; `scope`, `token_uri` and `client_auth` belong to
/// `oauth2` only.
/// Returns the auth type when it is valid, so the credential check knows what it must find.
fn validate_auth<'a>(
    catalog: &'a Map<String, Value>,
    loopback: bool,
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
        Some(Value::String(kind))
            if matches!(kind.as_str(), "none" | "bearer" | "oauth2" | "sigv4") =>
        {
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
            .is_some_and(|uri| uri.len() <= 2048 && catalog_authority(uri, loopback).is_some());
        if kind != "oauth2" || !valid {
            push_catalog(errors, TOKEN_URI_MESSAGE);
        }
    }
    if let Some(client_auth) = auth.and_then(|auth| auth.get("client_auth")) {
        let valid = matches!(client_auth.as_str(), Some("body" | "basic"));
        if kind != "oauth2" || !valid {
            push_catalog(errors, CLIENT_AUTH_MESSAGE);
        }
    }
    validate_sigv4(catalog, auth, kind, errors);
    Some(kind)
}

/// The `sigv4` auth: a region, one of the two services this release signs for (`glue` and
/// `s3tables`), and a catalog uri on that service's host, so the signature and the credentials never
/// go to another host. `region` and
/// `service` belong to `sigv4` only.
fn validate_sigv4(
    catalog: &Map<String, Value>,
    auth: Option<&Map<String, Value>>,
    kind: &str,
    errors: &mut Vec<Diagnostic>,
) {
    let region = auth.and_then(|auth| auth.get("region"));
    let service = auth.and_then(|auth| auth.get("service"));
    if kind != "sigv4" {
        if region.is_some() || service.is_some() {
            push_catalog(errors, SIGV4_MESSAGE);
        }
        return;
    }
    let region = region.and_then(Value::as_str).filter(|region| {
        (1..=32).contains(&region.len())
            && region.as_bytes()[0].is_ascii_lowercase()
            && region
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    });
    let service_name = service
        .and_then(Value::as_str)
        .filter(|service| matches!(*service, "glue" | "s3tables"));
    let host_matches = region.zip(service_name).is_some_and(|(region, service)| {
        let host = format!("{service}.{region}.amazonaws.com");
        catalog
            .get("uri")
            .and_then(Value::as_str)
            .and_then(https_authority)
            == Some(host.as_str())
    });
    if !host_matches {
        push_catalog(errors, SIGV4_MESSAGE);
    }
}

/// The credential names a secret reference, `sigv4` may name one, and `none` takes none. Skipped when the auth type is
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
    } else if kind == "sigv4" {
        // Optional: without it the AWS credential chain signs, as it does for the s3 destination.
        reference.and_then(|value| {
            let valid = value
                .as_str()
                .is_some_and(runnel_core::secrets::reference_is_valid);
            (!valid).then_some(CREDENTIALS_OPTIONAL_MESSAGE)
        })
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

/// The domain of the Azure Data Lake Storage endpoint of a storage account. An `abfss://` location
/// names its container and account as `CONTAINER@ACCOUNT.dfs.core.windows.net`. A storage account of
/// a sovereign cloud has another suffix, which this release does not form (UNVERIFIED).
const ABFSS_DOMAIN: &str = "dfs.core.windows.net";

/// What a table location names as its bucket: the bucket of a `gcs` or `s3` destination, and for an
/// `azure_blob` destination the authority `CONTAINER@ACCOUNT.dfs.core.windows.net`, which names the
/// container and the storage account the table lives in. `None` when the document names none.
pub fn store_namespace(destination: &Value) -> Option<String> {
    let text = |field: &str| {
        destination
            .get(field)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    if destination.get("type").and_then(Value::as_str) == Some("azure_blob") {
        let (container, account) = (text("container")?, text("account")?);
        return Some(format!("{container}@{account}.{ABFSS_DOMAIN}"));
    }
    text("bucket").map(str::to_owned)
}

/// The table location, when named: under this destination's own bucket, with a path, and no `..` or `?`.
/// The destination type decides the scheme: `gs` for `gcs`, `s3` for `s3`, `abfss` for `azure_blob`,
/// and none for any other type.
fn validate_table_location(
    iceberg: &Map<String, Value>,
    destination: &Value,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(location) = iceberg.get("table_location") else {
        return;
    };
    let store = destination
        .get("type")
        .and_then(Value::as_str)
        .and_then(LocationScheme::for_destination_type);
    let scheme = store.map_or("", LocationScheme::name);
    let bucket = store_namespace(destination).unwrap_or_default();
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
            match store {
                Some(LocationScheme::S3) => TABLE_LOCATION_S3_MESSAGE,
                Some(LocationScheme::Abfss) => TABLE_LOCATION_ABFSS_MESSAGE,
                _ => TABLE_LOCATION_MESSAGE,
            },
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

/// The host and port of a catalog URI: an https one, or with `loopback` a plain http one on a loopback
/// host with a port other than 80, under the same plain-text rules as [`https_authority`].
fn catalog_authority(uri: &str, loopback: bool) -> Option<&str> {
    if let Some(authority) = https_authority(uri) {
        return Some(authority);
    }
    let authority = uri.strip_prefix("http://")?.split('/').next()?;
    let (host, port) = authority.rsplit_once(':')?;
    let plain = loopback
        && matches!(host, "127.0.0.1" | "localhost" | "[::1]")
        && port
            .parse::<u16>()
            .is_ok_and(|port| port != 0 && port != 80)
        && !uri.contains(['?', '#'])
        && uri.bytes().all(|byte| byte > 0x20 && byte < 0x7f);
    plain.then_some(authority)
}

/// Where a `table: iceberg` destination's table is, and what it holds, as the document declares them.
pub struct TableSettings {
    pub bucket: String,
    /// The object store the destination writes to, which decides the scheme of every table path.
    pub scheme: LocationScheme,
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
        /// Plain http on a loopback address is allowed, for a catalog on this machine. Test aid.
        allow_insecure_loopback: bool,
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
        /// How the client proves itself at the token endpoint. Default: in the form body.
        client_auth: ClientAuth,
    },
    /// AWS Signature Version 4. The credential reference is optional: without it the AWS credential
    /// chain signs.
    SigV4 {
        region: String,
        service: String,
        credentials_ref: Option<String>,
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
                allow_insecure_loopback: destination
                    .pointer("/iceberg/catalog/allow_insecure_loopback")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            },
            _ => return Err("/iceberg/catalog/type unknown".to_owned()),
        };
        Ok(Self {
            bucket: store_namespace(destination).ok_or("/bucket missing")?,
            scheme: destination
                .get("type")
                .and_then(Value::as_str)
                .and_then(LocationScheme::for_destination_type)
                .unwrap_or_default(),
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
            client_auth: match text("/iceberg/catalog/auth/client_auth").as_deref() {
                Some("basic") => ClientAuth::Basic,
                _ => ClientAuth::Body,
            },
        },
        Some("sigv4") => RestAuth::SigV4 {
            region: text("/iceberg/catalog/auth/region")
                .ok_or_else(|| "/iceberg/catalog/auth/region missing".to_owned())?,
            service: text("/iceberg/catalog/auth/service")
                .ok_or_else(|| "/iceberg/catalog/auth/service missing".to_owned())?,
            credentials_ref: text("/iceberg/catalog/credentials_ref"),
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
