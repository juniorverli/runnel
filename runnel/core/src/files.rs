//! Raw-file landing: configuration only. This module reads and validates the two places a file is
//! declared and downloads nothing.
//!
//! * The manifest says how to fetch: the stream's Airbyte `file_uploader` ([`FileUploader`]).
//!   `requester` is GET only. Its URL is either the record's download target or a template that
//!   reads the record; its query parameters and headers are templates too. Its authenticator, when
//!   it names one, is a static credential: an API key in a header, basic or bearer. The name comes
//!   from `filename_extractor` (which reads only `record.*` and `config.*`), and `file_extractor` is
//!   refused.
//! * The connection says how much to land: the stream's `files` block ([`FilesConfig`]). The operator
//!   reviews every value, and none is read from a payload.
//!
//! A destination that cannot hold files refuses the block ([`refuse_unsupported_destination`]).
//! The columns a landed file adds to its row are named in [`crate::mapping::file_columns`].
use crate::destinations;
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::file_download::ReuseExisting;
use crate::template_engine::{Profile, Program};
use crate::validation::secret_key;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// The stream field of a connection that turns file landing on.
pub const FILES_FIELD: &str = "files";
/// The manifest stream field that says how to fetch a file.
pub const FILE_UPLOADER_FIELD: &str = "file_uploader";
/// The reason a destination gives for refusing `files`.
pub const FILES_UNSUPPORTED_DESTINATION: &str = "files_unsupported_destination";

/// The fields of a stream's `files` block, in the order the schema lists them.
pub const FILES_BLOCK_FIELDS: &[&str] = &[
    "allowed_origins",
    "content_types",
    "max_file_bytes",
    "max_run_bytes",
    "max_files_per_run",
    "concurrency",
    "upload_chunk_bytes",
    "timeouts",
    "reuse_existing",
];
/// The fields of `files.timeouts`.
pub const FILES_TIMEOUT_FIELDS: &[&str] = &["first_byte_seconds", "idle_seconds", "file_seconds"];
/// The fields a manifest `file_uploader` may hold.
pub const FILE_UPLOADER_FIELDS: &[&str] = &[
    "type",
    "requester",
    "download_target_extractor",
    "list_extractor",
    "inherit_authenticator",
    "file_extractor",
    "filename_extractor",
    "$parameters",
];

pub const MAX_ALLOWED_ORIGINS: usize = 16;
pub const MAX_CONTENT_TYPES: usize = 32;
/// Bounds of the byte and count limits, as the schema states them. The byte ceiling is the engine's.
pub use crate::file_download::MAX_FILE_BYTES_LIMIT;
pub const MAX_RUN_BYTES_LIMIT: u64 = 1_099_511_627_776;
pub const MAX_FILES_PER_RUN_LIMIT: u64 = 1_000_000;
pub const MAX_CONCURRENCY: u64 = 16;
/// A resumable upload accepts chunks in multiples of this size.
pub const UPLOAD_CHUNK_QUANTUM_BYTES: u64 = 262_144;
pub const MAX_UPLOAD_CHUNK_BYTES: u64 = 67_108_864;
pub const MAX_TIMEOUT_SECONDS: u64 = 3600;

pub const DEFAULT_CONCURRENCY: u64 = 2;
pub const DEFAULT_UPLOAD_CHUNK_BYTES: u64 = 4_194_304;
pub const DEFAULT_FIRST_BYTE_SECONDS: u64 = 30;
pub const DEFAULT_IDLE_SECONDS: u64 = 30;
pub const DEFAULT_FILE_SECONDS: u64 = 300;

const CODE_CONFIG: &str = "RNL-FILES-CONFIG-INVALID";
const CODE_UPLOADER: &str = "RNL-FILES-UPLOADER-INVALID";
const CODE_FILENAME: &str = "RNL-FILES-FILENAME-INVALID";
const CODE_MISSING_UPLOADER: &str = "RNL-FILES-UPLOADER-MISSING";
const CODE_LIMITS_REQUIRED: &str = "RNL-FILES-LIMITS-REQUIRED";
const CODE_UNSUPPORTED_DESTINATION: &str = "RNL-FILES-UNSUPPORTED-DESTINATION";

/// The three timeouts of one download.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileTimeouts {
    pub first_byte_seconds: u64,
    pub idle_seconds: u64,
    pub file_seconds: u64,
}

/// A stream's `files` block, validated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilesConfig {
    /// Each is `https://host[:port]`. Every redirect hop is checked against the list again.
    pub allowed_origins: Vec<String>,
    pub content_types: Vec<String>,
    pub max_file_bytes: u64,
    /// Summed over all streams of a run.
    pub max_run_bytes: u64,
    pub max_files_per_run: u64,
    pub concurrency: u64,
    pub upload_chunk_bytes: u64,
    pub timeouts: FileTimeouts,
    /// What an object that already exists at a record's key does. Default `size_match`.
    pub reuse_existing: ReuseExisting,
}

fn config_error(path: &str, message: &'static str) -> Diagnostic {
    diagnostic(CODE_CONFIG, "connection", path, message)
}

fn unknown_fields(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
    errors: &mut Vec<Diagnostic>,
) {
    for key in object.keys().filter(|key| !allowed.contains(&key.as_str())) {
        errors.push(config_error(
            &format!("{path}/{}", escape(key)),
            "files does not take this field.",
        ));
    }
}

fn escape(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

/// A whole number in `low..=high`, or `default` when the field is absent. `None` means the field
/// is present and wrong, and its error is already pushed; or absent with no default.
fn integer(
    object: &Map<String, Value>,
    key: &str,
    (low, high): (u64, u64),
    default: Option<u64>,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<u64> {
    let Some(value) = object.get(key) else {
        if default.is_none() {
            errors.push(config_error(
                &format!("{path}/{key}"),
                "files requires this field.",
            ));
        }
        return default;
    };
    if let Some(number) = value.as_u64().filter(|n| (low..=high).contains(n)) {
        return Some(number);
    }
    errors.push(config_error(
        &format!("{path}/{key}"),
        "This files value must be a whole number inside the range the schema gives.",
    ));
    None
}

/// `type/subtype`, lowercase, no parameters and no wildcard.
fn content_type_ok(text: &str) -> bool {
    fn token(part: &str) -> bool {
        part.bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
            && part.bytes().all(|b| {
                b.is_ascii_lowercase()
                    || b.is_ascii_digit()
                    || matches!(
                        b,
                        b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
                    )
            })
    }
    text.len() <= 127
        && text
            .split_once('/')
            .is_some_and(|(kind, subtype)| token(kind) && token(subtype))
}

impl FilesConfig {
    /// Read the `files` block found at `path` (for example `/streams/0/files`).
    ///
    /// # Errors
    /// Every violation, each at the path of the offending field.
    pub fn parse(value: &Value, path: &str) -> Result<Self, Vec<Diagnostic>> {
        let mut errors = Vec::new();
        let Some(object) = value.as_object() else {
            return Err(vec![config_error(path, "files must be an object.")]);
        };
        unknown_fields(object, FILES_BLOCK_FIELDS, path, &mut errors);
        let allowed_origins = list(object, "allowed_origins", MAX_ALLOWED_ORIGINS, path, &mut errors)
            .map(|items| {
                items
                    .iter()
                    .enumerate()
                    .filter_map(|(index, item)| {
                        let origin = item.as_str().and_then(crate::execution::parse_origin);
                        if origin.is_none() {
                            errors.push(config_error(
                                &format!("{path}/allowed_origins/{index}"),
                                "An allowed origin is written https://host or https://host:port, with no path, query, fragment or credentials.",
                            ));
                        }
                        origin
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let content_types = list(object, "content_types", MAX_CONTENT_TYPES, path, &mut errors)
            .map(|items| {
                items
                    .iter()
                    .enumerate()
                    .filter_map(|(index, item)| {
                        let text = item.as_str().filter(|text| content_type_ok(text));
                        if text.is_none() {
                            errors.push(config_error(
                                &format!("{path}/content_types/{index}"),
                                "A content type is a lowercase type/subtype with no parameters or wildcard.",
                            ));
                        }
                        text.map(str::to_owned)
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let max_file_bytes = integer(
            object,
            "max_file_bytes",
            (1, MAX_FILE_BYTES_LIMIT),
            None,
            path,
            &mut errors,
        );
        let max_run_bytes = integer(
            object,
            "max_run_bytes",
            (1, MAX_RUN_BYTES_LIMIT),
            None,
            path,
            &mut errors,
        );
        let max_files_per_run = integer(
            object,
            "max_files_per_run",
            (1, MAX_FILES_PER_RUN_LIMIT),
            None,
            path,
            &mut errors,
        );
        let concurrency = integer(
            object,
            "concurrency",
            (1, MAX_CONCURRENCY),
            Some(DEFAULT_CONCURRENCY),
            path,
            &mut errors,
        );
        let upload_chunk_bytes = integer(
            object,
            "upload_chunk_bytes",
            (UPLOAD_CHUNK_QUANTUM_BYTES, MAX_UPLOAD_CHUNK_BYTES),
            Some(DEFAULT_UPLOAD_CHUNK_BYTES),
            path,
            &mut errors,
        );
        if upload_chunk_bytes.is_some_and(|bytes| bytes % UPLOAD_CHUNK_QUANTUM_BYTES != 0) {
            errors.push(config_error(
                &format!("{path}/upload_chunk_bytes"),
                "upload_chunk_bytes must be a multiple of 262144 (256 KiB).",
            ));
        }
        if let (Some(file), Some(run)) = (max_file_bytes, max_run_bytes)
            && file > run
        {
            errors.push(config_error(
                &format!("{path}/max_file_bytes"),
                "max_file_bytes must not exceed max_run_bytes.",
            ));
        }
        let timeouts = timeouts(object.get("timeouts"), path, &mut errors);
        let reuse_existing = reuse_existing(object.get("reuse_existing"), path, &mut errors);
        match (
            errors.is_empty(),
            max_file_bytes,
            max_run_bytes,
            max_files_per_run,
            concurrency,
            upload_chunk_bytes,
            timeouts,
        ) {
            (
                true,
                Some(file),
                Some(run),
                Some(count),
                Some(workers),
                Some(chunk),
                Some(timeouts),
            ) => Ok(Self {
                allowed_origins,
                content_types,
                max_file_bytes: file,
                max_run_bytes: run,
                max_files_per_run: count,
                concurrency: workers,
                upload_chunk_bytes: chunk,
                timeouts,
                reuse_existing: reuse_existing.unwrap_or_default(),
            }),
            _ => Err(errors),
        }
    }
}

/// `size_match` or `any`. Absent means `size_match`; any other value is refused.
fn reuse_existing(
    value: Option<&Value>,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<ReuseExisting> {
    let Some(value) = value else {
        return Some(ReuseExisting::default());
    };
    let parsed = value.as_str().and_then(ReuseExisting::parse);
    if parsed.is_none() {
        errors.push(config_error(
            &format!("{path}/reuse_existing"),
            "reuse_existing must be size_match or any.",
        ));
    }
    parsed
}

/// A required, non-empty, duplicate-free array of at most `limit` entries.
fn list<'a>(
    object: &'a Map<String, Value>,
    key: &str,
    limit: usize,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<&'a Vec<Value>> {
    let field = format!("{path}/{key}");
    let Some(items) = object.get(key).and_then(Value::as_array) else {
        errors.push(config_error(
            &field,
            "files requires this field as a non-empty list.",
        ));
        return None;
    };
    if items.is_empty() || items.len() > limit {
        errors.push(config_error(
            &field,
            "This files list must hold between 1 and its maximum number of entries.",
        ));
        return None;
    }
    let mut seen = std::collections::BTreeSet::new();
    if !items.iter().all(|item| seen.insert(item.to_string())) {
        errors.push(config_error(&field, "This files list repeats an entry."));
        return None;
    }
    Some(items)
}

fn timeouts(
    value: Option<&Value>,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<FileTimeouts> {
    let path = format!("{path}/timeouts");
    let empty = Map::new();
    let object = match value {
        None => &empty,
        Some(value) => {
            let Some(object) = value.as_object() else {
                errors.push(config_error(&path, "timeouts must be an object."));
                return None;
            };
            object
        }
    };
    unknown_fields(object, FILES_TIMEOUT_FIELDS, &path, errors);
    let bounds = (1, MAX_TIMEOUT_SECONDS);
    let first = integer(
        object,
        "first_byte_seconds",
        bounds,
        Some(DEFAULT_FIRST_BYTE_SECONDS),
        &path,
        errors,
    );
    let idle = integer(
        object,
        "idle_seconds",
        bounds,
        Some(DEFAULT_IDLE_SECONDS),
        &path,
        errors,
    );
    let file = integer(
        object,
        "file_seconds",
        bounds,
        Some(DEFAULT_FILE_SECONDS),
        &path,
        errors,
    );
    let (first, idle, file) = (first?, idle?, file?);
    if file < first.max(idle) {
        errors.push(config_error(
            &format!("{path}/file_seconds"),
            "file_seconds must be at least first_byte_seconds and idle_seconds.",
        ));
        return None;
    }
    Some(FileTimeouts {
        first_byte_seconds: first,
        idle_seconds: idle,
        file_seconds: file,
    })
}

/// Most query parameters, and most request headers, one file request names.
pub const MAX_FILE_REQUEST_FIELDS: usize = 16;
/// The longest template text a file request holds: its URL, one parameter value or one header value.
pub const MAX_FILE_REQUEST_TEXT: usize = 2048;

/// A manifest `file_uploader`, validated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileUploader {
    /// Where the download URL sits in each record. `None` when the requester builds the URL from
    /// [`Self::url_template`].
    pub download_target_path: Option<Vec<String>>,
    /// The download URL as a template over `record` and `config`, when the requester builds it.
    pub url_template: Option<String>,
    /// Query parameters, each value a template over `record` and `config`.
    pub parameters: BTreeMap<String, String>,
    /// Request headers, each value a template over `record` and `config`. Like the credential, they
    /// go only to the origin of the rendered URL.
    pub headers: BTreeMap<String, String>,
    /// A template over `record` and `config` that renders the object name.
    pub filename_template: String,
    /// The static authenticator the requester names, as the manifest writes it. `None` for an
    /// anonymous download. Its credential goes only to an origin in `allowed_origins`.
    pub authenticator: Option<Value>,
    /// Where the record's list of files sits: each element is one file, and
    /// [`Self::download_target_path`] finds its URL. `None` when the record holds one file.
    pub list_path: Option<Vec<String>>,
    /// The credential is the stream's own requester authenticator, which the run acquires for the
    /// files as it does for the requests. Set only by `inherit_authenticator`.
    pub inherits_authenticator: bool,
}

impl FileUploader {
    /// Whether the requester names a credential, its own or the stream's.
    #[must_use]
    pub fn authenticated(&self) -> bool {
        self.authenticator.is_some() || self.inherits_authenticator
    }
}

fn uploader_error(path: &str, message: &'static str) -> Diagnostic {
    diagnostic(CODE_UPLOADER, "source", path, message)
}

/// Why a `filename_extractor` is refused. The text names the rule and never a value.
fn filename_problem(template: &str) -> Option<&'static str> {
    let Ok(program) = Program::compile(template, &["record", "config"], Profile::Record) else {
        return Some(
            "filename_extractor is not a template Runnel reads, or it reads a name other than record and config.",
        );
    };
    let facts = program.facts();
    if !facts.names.iter().any(|name| name == "record") {
        return Some(
            "filename_extractor must read record, so that two records never share one name.",
        );
    }
    if facts
        .names
        .iter()
        .any(|name| name != "record" && name != "config")
    {
        return Some("filename_extractor may read only record.* and config.*.");
    }
    if facts.config_keys.iter().any(|key| secret_key(key)) {
        return Some("filename_extractor must not read a config key that holds a secret.");
    }
    None
}

impl FileUploader {
    /// Read the `file_uploader` object found at `path` (for example `/streams/0/file_uploader`).
    ///
    /// # Errors
    /// Every violation, each at the path of the offending field.
    pub fn parse(value: &Value, path: &str) -> Result<Self, Vec<Diagnostic>> {
        let mut errors = Vec::new();
        let Some(object) = value.as_object() else {
            return Err(vec![uploader_error(
                path,
                "file_uploader must be an object.",
            )]);
        };
        for key in object
            .keys()
            .filter(|key| !FILE_UPLOADER_FIELDS.contains(&key.as_str()))
        {
            errors.push(uploader_error(
                &format!("{path}/{}", escape(key)),
                "file_uploader does not take this field.",
            ));
        }
        if object.contains_key("file_extractor") {
            errors.push(uploader_error(
                &format!("{path}/file_extractor"),
                "file_extractor (a file embedded in JSON) is not supported; the response body is the file.",
            ));
        }
        let requester = check_requester(object.get("requester"), path, &mut errors);
        let (download_target_path, url_template) = match &requester {
            Some(requester) if crate::execution::is_download_target(&requester.url) => (
                download_target_path(object.get("download_target_extractor"), path, &mut errors),
                None,
            ),
            Some(requester) => {
                if object.contains_key("download_target_extractor") {
                    errors.push(uploader_error(
                        &format!("{path}/download_target_extractor"),
                        "A requester that builds the URL from a template takes no download_target_extractor.",
                    ));
                }
                (None, Some(requester.url.clone()))
            }
            None => (None, None),
        };
        let filename_template = match object.get("filename_extractor") {
            Some(Value::String(template)) => {
                if let Some(message) = filename_problem(template) {
                    errors.push(diagnostic(
                        CODE_FILENAME,
                        "source",
                        format!("{path}/filename_extractor"),
                        message,
                    ));
                }
                Some(template.clone())
            }
            Some(_) => {
                errors.push(diagnostic(
                    CODE_FILENAME,
                    "source",
                    format!("{path}/filename_extractor"),
                    "filename_extractor must be a template string.",
                ));
                None
            }
            None => {
                errors.push(diagnostic(
                    CODE_FILENAME,
                    "source",
                    format!("{path}/filename_extractor"),
                    "filename_extractor is required: a random name would break idempotency.",
                ));
                None
            }
        };
        let list_path = match object.get("list_extractor") {
            None => None,
            Some(extractor) if url_template.is_none() && download_target_path.is_some() => {
                let list = literal_list_path(extractor);
                if list.is_none() {
                    errors.push(uploader_error(
                        &format!("{path}/list_extractor"),
                        "The list of files is a DpathExtractor whose field_path is a non-empty list of literal segments.",
                    ));
                }
                list
            }
            Some(_) => {
                errors.push(uploader_error(
                    &format!("{path}/list_extractor"),
                    "A list of files needs a requester whose URL is the download target and a download_target_extractor for each file.",
                ));
                None
            }
        };
        let inherits_authenticator = match object.get("inherit_authenticator") {
            None => false,
            Some(Value::Bool(true)) => true,
            Some(_) => {
                errors.push(uploader_error(
                    &format!("{path}/inherit_authenticator"),
                    "inherit_authenticator is true when given.",
                ));
                false
            }
        };
        if let Some(requester) = &requester {
            if inherits_authenticator && requester.authenticator.is_some() {
                errors.push(uploader_error(
                    &format!("{path}/requester/authenticator"),
                    "A file that inherits the stream's authenticator names no authenticator of its own.",
                ));
            }
            if list_path.is_some()
                && (!requester.parameters.is_empty() || !requester.headers.is_empty())
            {
                errors.push(uploader_error(
                    &format!("{path}/requester"),
                    "A list of files takes no request parameters or headers: each file is its URL alone.",
                ));
            }
        }
        match (errors.is_empty(), requester, filename_template) {
            (true, Some(requester), Some(filename_template)) => Ok(Self {
                download_target_path,
                url_template,
                parameters: requester.parameters,
                headers: requester.headers,
                filename_template,
                authenticator: requester.authenticator,
                list_path,
                inherits_authenticator,
            }),
            _ => Err(errors),
        }
    }
}

/// What a file's requester says: its URL (`{{ download_target }}`, or a template over `record` and
/// `config`), the query parameters and headers it names, and its static authenticator.
struct Requester {
    url: String,
    parameters: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    authenticator: Option<Value>,
}

/// The requester is a GET `HttpRequester`. Returns what it names, or `None` when it has no URL.
fn check_requester(
    value: Option<&Value>,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<Requester> {
    let at = format!("{path}/requester");
    let Some(requester) = value.and_then(Value::as_object) else {
        errors.push(uploader_error(
            &at,
            "file_uploader requires a requester object.",
        ));
        return None;
    };
    if requester
        .get("type")
        .is_some_and(|kind| kind.as_str() != Some("HttpRequester"))
    {
        errors.push(uploader_error(
            &at,
            "The file requester must be an HttpRequester.",
        ));
    }
    if requester
        .get("http_method")
        .is_some_and(|method| method.as_str() != Some("GET"))
    {
        errors.push(uploader_error(
            &format!("{at}/http_method"),
            "The file requester is GET only.",
        ));
    }
    if requester
        .get("path")
        .and_then(Value::as_str)
        .is_some_and(|path| !path.is_empty())
    {
        errors.push(uploader_error(
            &format!("{at}/path"),
            "The file requester takes no path beyond its URL.",
        ));
    }
    if [
        "request_body",
        "request_body_data",
        "request_body_json",
        "request_body_graphql",
    ]
    .iter()
    .any(|key| requester.contains_key(*key))
    {
        errors.push(uploader_error(&at, "The file requester sends no body."));
    }
    let url = match requester
        .get("url_base")
        .or_else(|| requester.get("url"))
        .and_then(Value::as_str)
    {
        Some(text) => {
            if !crate::execution::is_download_target(text)
                && let Some(message) = url_problem(text)
            {
                errors.push(uploader_error(&format!("{at}/url_base"), message));
            }
            text.to_owned()
        }
        None => {
            errors.push(uploader_error(
                &at,
                "The file requester needs a URL: {{ download_target }}, or a URL template that reads record.",
            ));
            return None;
        }
    };
    let parameters = template_map(
        requester.get("request_parameters"),
        &format!("{at}/request_parameters"),
        false,
        errors,
    );
    let headers = template_map(
        requester.get("request_headers"),
        &format!("{at}/request_headers"),
        true,
        errors,
    );
    let authenticator = match requester.get("authenticator") {
        None => None,
        Some(auth) => static_authenticator(auth).unwrap_or_else(|message| {
            errors.push(uploader_error(&format!("{at}/authenticator"), message));
            None
        }),
    };
    Some(Requester {
        url,
        parameters,
        headers,
        authenticator,
    })
}

/// The authenticators a file download may use: an API key in a header, basic and bearer. `NoAuth`
/// is no credential. Any other form is refused by name, because its token needs the run's token
/// cache, which a file download does not share.
fn static_authenticator(auth: &Value) -> Result<Option<Value>, &'static str> {
    match auth.get("type").and_then(Value::as_str) {
        Some("NoAuth") => Ok(None),
        Some("BearerAuthenticator" | "BasicHttpAuthenticator") => Ok(Some(auth.clone())),
        // The `header` shorthand, or the canonical `inject_into` option the native manifest writes.
        // Only a header: the credential goes in no URL and no body. Compilation checks it again.
        Some("ApiKeyAuthenticator")
            if (auth.get("header").is_some() && auth.get("inject_into").is_none())
                || (auth.get("header").is_none()
                    && auth
                        .pointer("/inject_into/inject_into")
                        .is_some_and(|place| place == "header")) =>
        {
            Ok(Some(auth.clone()))
        }
        _ => Err(
            "A file download authenticates with an API key in a header, basic or bearer. Other authenticators are not supported for files yet.",
        ),
    }
}

/// Why a file URL template is refused. The scheme and the host are literal, so a record can change
/// the path and the query of a file's URL, and never its origin.
fn url_problem(text: &str) -> Option<&'static str> {
    if text.len() > MAX_FILE_REQUEST_TEXT {
        return Some("A file URL is longer than the limit.");
    }
    let Some(rest) = text
        .strip_prefix("https://")
        .or_else(|| text.strip_prefix("http://"))
    else {
        return Some("A file URL template starts with https:// (or http:// for a loopback host).");
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if host.is_empty() || host.contains(['{', '}', '@', '\\', ' ', '*']) {
        return Some(
            "The host of a file URL is literal: it has no template, no userinfo and no wildcard.",
        );
    }
    if let Some(message) = template_problem(text) {
        return Some(message);
    }
    if !reads_record(text) {
        return Some(
            "A file URL template must read record, so that each record names its own file.",
        );
    }
    None
}

/// Whether a template reads `record`.
fn reads_record(text: &str) -> bool {
    Program::compile(text, &["record", "config"], Profile::Record)
        .is_ok_and(|program| program.facts().names.iter().any(|name| name == "record"))
}

/// Why a request value is refused: it reads only `record` and `config`, and no secret.
fn template_problem(text: &str) -> Option<&'static str> {
    let Ok(program) = Program::compile(text, &["record", "config"], Profile::Record) else {
        return Some(
            "A request value is not a template Runnel reads, or it reads a name other than record and config.",
        );
    };
    let facts = program.facts();
    if facts
        .names
        .iter()
        .any(|name| name != "record" && name != "config")
    {
        return Some("A request value may read only record.* and config.*.");
    }
    if facts.config_keys.iter().any(|key| secret_key(key)) {
        return Some(
            "A request value must not read a config key that holds a secret: a credential goes only in the authenticator.",
        );
    }
    None
}

/// Headers the connection or the authenticator sets, which a request may not set.
const RESERVED_REQUEST_HEADERS: &[&str] = &[
    "authorization",
    "connection",
    "content-length",
    "host",
    "proxy-authorization",
    "te",
    "transfer-encoding",
    "upgrade",
];

/// A header name is a token of letters, digits and hyphens that no reserved header uses.
fn header_name_problem(name: &str) -> Option<&'static str> {
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
        return Some("A request header name is letters, digits and hyphens.");
    }
    RESERVED_REQUEST_HEADERS
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
        .then_some("This header is set by the connection or the authenticator, so a request may not set it.")
}

/// A `request_parameters` or `request_headers` object: at most the field limit, each value a
/// template text within the text limit. `headers` also checks each name.
fn template_map(
    value: Option<&Value>,
    path: &str,
    headers: bool,
    errors: &mut Vec<Diagnostic>,
) -> BTreeMap<String, String> {
    let mut found = BTreeMap::new();
    let Some(value) = value else {
        return found;
    };
    let Some(object) = value.as_object() else {
        errors.push(uploader_error(
            path,
            "This request field must be an object of text values.",
        ));
        return found;
    };
    if object.len() > MAX_FILE_REQUEST_FIELDS {
        errors.push(uploader_error(
            path,
            "This request field names more entries than the limit.",
        ));
        return found;
    }
    for (key, item) in object {
        let at = format!("{path}/{}", escape(key));
        let problem = match item.as_str() {
            None => Some("A request value is text."),
            Some(text) if text.len() > MAX_FILE_REQUEST_TEXT => {
                Some("A request value is longer than the limit.")
            }
            Some(text) => template_problem(text),
        };
        let name_problem = headers.then(|| header_name_problem(key)).flatten();
        match problem.or(name_problem) {
            Some(message) => errors.push(uploader_error(&at, message)),
            None => {
                found.insert(key.clone(), item.as_str().unwrap_or_default().to_owned());
            }
        }
    }
    found
}

/// A `DpathExtractor` whose `field_path` is literal text segments.
fn download_target_path(
    value: Option<&Value>,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) -> Option<Vec<String>> {
    let at = format!("{path}/download_target_extractor");
    let Some(extractor) = value.and_then(Value::as_object) else {
        errors.push(uploader_error(
            &at,
            "file_uploader requires a download_target_extractor object.",
        ));
        return None;
    };
    if extractor
        .get("type")
        .is_some_and(|kind| kind.as_str() != Some("DpathExtractor"))
    {
        errors.push(uploader_error(
            &at,
            "download_target_extractor must be a DpathExtractor.",
        ));
        return None;
    }
    let segments = extractor
        .get("field_path")
        .and_then(Value::as_array)
        .filter(|segments| !segments.is_empty())
        .and_then(|segments| {
            segments
                .iter()
                .map(|segment| segment.as_str().filter(|text| !text.contains("{{")))
                .collect::<Option<Vec<_>>>()
        });
    if segments.is_none() {
        errors.push(uploader_error(
            &format!("{at}/field_path"),
            "The download target field_path is a non-empty list of literal segments.",
        ));
    }
    segments.map(|segments| segments.into_iter().map(str::to_owned).collect())
}

/// The `field_path` of a `list_extractor`, a `DpathExtractor` of literal segments, or `None`.
fn literal_list_path(extractor: &Value) -> Option<Vec<String>> {
    if extractor
        .get("type")
        .is_some_and(|kind| kind.as_str() != Some("DpathExtractor"))
    {
        return None;
    }
    extractor
        .get("field_path")
        .and_then(Value::as_array)
        .filter(|segments| !segments.is_empty())?
        .iter()
        .map(|segment| {
            segment
                .as_str()
                .filter(|text| !text.contains("{{"))
                .map(str::to_owned)
        })
        .collect()
}

/// Validate a manifest `file_uploader` found at `path`, appending its diagnostics.
pub(crate) fn check_file_uploader(value: &Value, path: &str, errors: &mut Vec<Diagnostic>) {
    if let Err(found) = FileUploader::parse(value, path) {
        errors.extend(found);
    }
}

/// Validate the `files` block of one connection stream selection against its manifest stream.
/// `stream` is the declared manifest stream, when the selection names one.
pub(crate) fn check_selection_files(
    source: &Value,
    selection: &Value,
    stream: Option<&Value>,
    path: &str,
    errors: &mut Vec<Diagnostic>,
) {
    let has_uploader = stream
        .and_then(|stream| stream.get(FILE_UPLOADER_FIELD))
        .is_some_and(|uploader| {
            crate::validation::resolve_local_ref(source, uploader).is_some_and(Value::is_object)
        });
    let Some(files) = selection.get(FILES_FIELD) else {
        if has_uploader {
            errors.push(diagnostic(
                CODE_LIMITS_REQUIRED,
                "connection",
                format!("{path}/{FILES_FIELD}"),
                "The manifest stream has a file_uploader, so the selection needs an explicit files block with allowed_origins and the size caps.",
            ));
        }
        return;
    };
    if let Err(found) = FilesConfig::parse(files, &format!("{path}/{FILES_FIELD}")) {
        errors.extend(found);
    }
    if stream.is_some() && !has_uploader {
        errors.push(diagnostic(
            CODE_MISSING_UPLOADER,
            "connection",
            format!("{path}/{FILES_FIELD}"),
            "The stream declares files, but its manifest stream has no file_uploader.",
        ));
    }
}

/// Refuse a `files` block whose file timeout is not shorter than the run deadline
/// (`limits.deadline_seconds`, or the default run limit). A download starts only while at least
/// `timeouts.file_seconds` of the run remain, so such a block would defer every file of every run;
/// a stream read once per parent record never asks for those files again. A block that does not
/// parse is reported by [`check_selection_files`] instead.
pub(crate) fn check_file_timeouts_fit_deadline(connection: &Value, errors: &mut Vec<Diagnostic>) {
    let deadline = crate::interval::run_deadline_seconds(connection);
    let selections = connection.get("streams").and_then(Value::as_array);
    for (index, selection) in selections.into_iter().flatten().enumerate() {
        let path = format!("/streams/{index}/{FILES_FIELD}");
        let Some(config) = selection
            .get(FILES_FIELD)
            .and_then(|files| FilesConfig::parse(files, &path).ok())
        else {
            continue;
        };
        if config.timeouts.file_seconds >= deadline {
            errors.push(config_error(
                &format!("{path}/timeouts/file_seconds"),
                "timeouts.file_seconds must be shorter than the run deadline (limits.deadline_seconds): a download starts only while that much of the run remains, so no file would ever land.",
            ));
        }
    }
}

/// Refuse `files` on every selected stream when the destination cannot land files.
pub(crate) fn refuse_unsupported_destination(
    kind: &str,
    destination: &Value,
    selections: Option<&Vec<Value>>,
    errors: &mut Vec<Diagnostic>,
) {
    for (index, selection) in selections.into_iter().flatten().enumerate() {
        if selection.get(FILES_FIELD).is_none() {
            continue;
        }
        let effective = destinations::effective_destination(
            destination,
            selection.get("name").and_then(Value::as_str),
        );
        if !destinations::accepts_files(kind, &effective) {
            errors.push(diagnostic(
                CODE_UNSUPPORTED_DESTINATION,
                "connection",
                format!("/streams/{index}/{FILES_FIELD}"),
                "files_unsupported_destination: this destination cannot land raw files. Remove the files block, or use a destination that lands files.",
            ));
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/files/tests.rs"]
mod tests;
