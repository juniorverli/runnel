//! `runnel source pull <id>[@<version>]`: download one published version of an official source
//! manifest into a bundle.
//!
//! The index and the files of a version come from the public repository (or from
//! `RUNNEL_SOURCES_URL`). Every file is checked against the SHA-256 of the index before any is
//! written, and the manifest must then lower in this binary (the step the loader takes first), so
//! a version this Runnel cannot read never replaces one it can. Then each file goes to a temporary
//! file beside its target and is renamed into place, the manifest last, to
//! `manifests/<id>/<name>`. A file that did not verify, or a manifest that does not lower, is
//! never written and the bundle is left as it was. Stored cursors live in the Pipeline's state,
//! not in the manifest, so replacing a manifest keeps them.
use super::source_index::{Entry, Index, IndexFault, MANIFEST_FILE, Version, is_id};
use runnel_core::digest::sha256_hex;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

/// The environment variable that points the command at a mirror of the `sources` folder: a base URL
/// under which `index.json` and `<id>/<version>/manifest.yaml` are served.
pub(crate) const SOURCES_URL: &str = runnel_core::product::env::SOURCES_URL;

/// The most bytes read of the index and of a manifest.
const MAX_INDEX_BYTES: usize = 1024 * 1024;
const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;

/// A failed pull: the diagnostic code and the sentence that carries its hint.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: &'static str,
    pub(crate) message: String,
}

impl Refusal {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// The closed class of the `runnel.start_failures` counter: `arguments` for a request the index
    /// cannot serve, `environment` for the network and the mirror, `resources` for the bundle.
    pub(crate) fn class(&self) -> &'static str {
        match self.code {
            "RNL-SOURCE-PULL-ARGUMENT-INVALID"
            | "RNL-SOURCE-PULL-ID-UNKNOWN"
            | "RNL-SOURCE-PULL-VERSION-UNKNOWN"
            | "RNL-SOURCE-PULL-VERSION-UNSUPPORTED"
            | "RNL-SOURCE-PULL-REPLACE-REQUIRED" => "arguments",
            "RNL-SOURCE-PULL-WRITE-FAILED" => "resources",
            "RNL-SOURCE-PULL-OFFLINE"
            | "RNL-SOURCE-PULL-HTTP-STATUS"
            | "RNL-SOURCE-PULL-RESPONSE-TOO-LARGE"
            | "RNL-SOURCE-PULL-INDEX-INVALID"
            | "RNL-SOURCE-PULL-MANIFEST-INVALID"
            | "RNL-SOURCE-PULL-HASH-MISMATCH" => "environment",
            _ => "other",
        }
    }

    pub(crate) fn line(&self) -> String {
        runnel_core::diagnostic_text_line(self.code, "source", &self.message, "")
    }
}

/// One file a pull put in the bundle.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PulledFile {
    /// Relative to the bundle: `manifests/<id>/<name>`.
    pub(crate) path: String,
    pub(crate) sha256: String,
}

/// What a pull did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Pulled {
    pub(crate) id: String,
    pub(crate) version: String,
    /// Every file of the version, the manifest first.
    pub(crate) files: Vec<PulledFile>,
    /// The version the replaced manifest declared, when a manifest was replaced.
    pub(crate) previous_version: Option<String>,
    pub(crate) replaced: bool,
    /// The bundle already held these bytes: nothing was written.
    pub(crate) unchanged: bool,
}

impl Pulled {
    fn manifest_path(&self) -> &str {
        self.files.first().map_or("", |file| file.path.as_str())
    }

    /// The files beside the manifest, as ` with <name>, <name>`, or nothing for a lone manifest.
    fn sidecars(&self) -> String {
        let names: Vec<&str> = self
            .files
            .iter()
            .skip(1)
            .filter_map(|file| file.path.rsplit('/').next())
            .collect();
        if names.is_empty() {
            String::new()
        } else {
            format!(" with {}", names.join(", "))
        }
    }

    pub(crate) fn to_json(&self) -> Value {
        let files: Vec<Value> = self
            .files
            .iter()
            .map(|file| json!({"path": file.path, "sha256": file.sha256}))
            .collect();
        json!({
            "schema_version": 1,
            "id": self.id,
            "version": self.version,
            "files": files,
            "replaced": self.replaced,
            "previous_version": self.previous_version,
            "unchanged": self.unchanged,
        })
    }

    pub(crate) fn text(&self) -> String {
        let path = self.manifest_path();
        let sidecars = self.sidecars();
        if self.unchanged {
            return format!(
                "{} {} is already in {path}{sidecars}; nothing was written",
                self.id, self.version
            );
        }
        match &self.previous_version {
            Some(previous) if self.replaced => format!(
                "replaced {} {previous} with {} in {path}{sidecars}",
                self.id, self.version
            ),
            _ if self.replaced => format!(
                "replaced {} with version {} in {path}{sidecars}",
                self.id, self.version
            ),
            _ => format!("pulled {} {} into {path}{sidecars}", self.id, self.version),
        }
    }
}

/// What a fetch can fail on, before any text of the server is read.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FetchFault {
    /// No connection, a timeout, a refused destination or a body that is not readable.
    Unreachable,
    /// The server answered with a status other than 200.
    Status(u16),
    /// The body is larger than the command reads.
    TooLarge,
}

/// The two ways a request names a manifest: `<id>` for the newest supported version, and
/// `<id>@<version>` for one version.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Request {
    pub(crate) id: String,
    pub(crate) version: Option<Version>,
}

impl Request {
    pub(crate) fn parse(text: &str) -> Result<Self, Refusal> {
        let invalid = || {
            Refusal::new(
                "RNL-SOURCE-PULL-ARGUMENT-INVALID",
                "The argument is not <id> or <id>@<version>: write a manifest id from `runnel source list`, optionally followed by @ and a version as x.y.z.",
            )
        };
        let (id, version) = match text.split_once('@') {
            Some((id, version)) => (id, Some(Version::parse(version).ok_or_else(invalid)?)),
            None => (text, None),
        };
        if !is_id(id) {
            return Err(invalid());
        }
        Ok(Self {
            id: id.to_owned(),
            version,
        })
    }
}

/// The base URL of the `sources` folder: `RUNNEL_SOURCES_URL`, else the folder on the `main` branch
/// of the public repository. A version of a manifest moves independently of the Runnel releases,
/// so the index is read from `main`; a published entry never changes and every file is checked
/// against its SHA-256, so reading the branch is safe.
pub(crate) fn base_url(environment: Option<&str>) -> String {
    match environment {
        Some(url) if !url.trim().is_empty() => url.trim().trim_end_matches('/').to_owned(),
        _ => "https://raw.githubusercontent.com/juniorverli/runnel/main/sources".to_owned(),
    }
}

fn offline(what: &str, fault: &FetchFault) -> Refusal {
    let (code, reason) = match fault {
        FetchFault::Unreachable => (
            "RNL-SOURCE-PULL-OFFLINE",
            "the server could not be reached".to_owned(),
        ),
        FetchFault::Status(status) => (
            "RNL-SOURCE-PULL-HTTP-STATUS",
            format!("the server answered {status}"),
        ),
        FetchFault::TooLarge => (
            "RNL-SOURCE-PULL-RESPONSE-TOO-LARGE",
            "the answer is larger than this command reads".to_owned(),
        ),
    };
    Refusal::new(
        code,
        format!(
            "The {what} could not be downloaded: {reason}. Nothing was written. Check the network and retry, or set {SOURCES_URL} to a mirror of the sources folder."
        ),
    )
}

fn index_invalid(fault: &IndexFault) -> Refusal {
    Refusal::new(
        "RNL-SOURCE-PULL-INDEX-INVALID",
        format!(
            "The downloaded index is not usable: {}. Nothing was written. Use a mirror that serves the index of a Runnel release, or leave {SOURCES_URL} unset.",
            fault.0
        ),
    )
}

/// The version a manifest declares, when it is a readable document that declares one.
fn declared_version(bytes: &[u8]) -> Option<String> {
    runnel_core::parse_config_yaml(bytes)
        .ok()?
        .get("version")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// The characters of a document location that are safe to print: a downloaded file is the text of
/// a server, so nothing but plain name characters reaches the terminal.
fn printable(text: &str) -> String {
    text.chars()
        .filter(|character| character.is_ascii_alphanumeric() || "/_-.~".contains(*character))
        .take(100)
        .collect()
}

/// Refuses a downloaded manifest that this binary cannot lower: the document is read and lowered
/// as the loader reads a manifest before any pipeline, so a manifest that passes here loads, and
/// one that does not would have broken every pipeline that names it. Only the code and the
/// location of the first finding are said, never a value of the file.
fn check_lowers(id: &str, version: &str, bytes: &[u8]) -> Result<(), Refusal> {
    let refuse = |finding: String| {
        Refusal::new(
            "RNL-SOURCE-PULL-MANIFEST-INVALID",
            format!(
                "Version {version} of {id} does not load in this Runnel ({finding}). Nothing was written and the manifest in the bundle is unchanged. Upgrade Runnel, or pull an older version of {id}."
            ),
        )
    };
    let document = runnel_core::parse_config_yaml(bytes)
        .map_err(|error| refuse(format!("{} in the document", error.code)))?;
    runnel_core::native_manifest::lower(&document).map_err(|failure| {
        let finding = failure.0.first().map_or_else(
            || "the manifest is refused".to_owned(),
            |first| {
                let path = printable(&first.path);
                if path.is_empty() {
                    first.code.to_owned()
                } else {
                    format!("{} at {path}", first.code)
                }
            },
        );
        refuse(finding)
    })?;
    Ok(())
}

/// Picks the entry a request names, or refuses with the reason.
pub(crate) fn choose<'a>(
    index: &'a Index,
    request: &Request,
    running: Version,
) -> Result<&'a Entry, Refusal> {
    if !index.knows(&request.id) {
        return Err(Refusal::new(
            "RNL-SOURCE-PULL-ID-UNKNOWN",
            format!(
                "The index has no manifest with the id {}. Run `runnel source list` to see the ids this release publishes.",
                request.id
            ),
        ));
    }
    match request.version {
        Some(version) => {
            let entry = index.find(&request.id, version).ok_or_else(|| {
                let known: Vec<&str> = index
                    .versions(&request.id)
                    .iter()
                    .map(|entry| entry.version.as_str())
                    .collect();
                Refusal::new(
                    "RNL-SOURCE-PULL-VERSION-UNKNOWN",
                    format!(
                        "The index has no version {} of {}. The published versions are: {}.",
                        version,
                        request.id,
                        known.join(", ")
                    ),
                )
            })?;
            if !entry.supported_by(running) {
                return Err(unsupported(&request.id, entry));
            }
            Ok(entry)
        }
        None => match index.newest_supported(&request.id, running) {
            Some(entry) => Ok(entry),
            None => match index.versions(&request.id).last() {
                Some(newest) => Err(unsupported(&request.id, newest)),
                None => Err(Refusal::new(
                    "RNL-SOURCE-PULL-VERSION-UNKNOWN",
                    format!("The index lists no version of {}.", request.id),
                )),
            },
        },
    }
}

fn unsupported(id: &str, entry: &Entry) -> Refusal {
    Refusal::new(
        "RNL-SOURCE-PULL-VERSION-UNSUPPORTED",
        format!(
            "Version {} of {id} needs Runnel {} or later, and this binary is {}. Upgrade Runnel, or pull a version the index marks for an older release.",
            entry.version,
            entry.min_runnel,
            env!("CARGO_PKG_VERSION")
        ),
    )
}

/// Refuses a path with a link or a non-directory in it, so a pull cannot write outside the bundle.
fn check_target(bundle: &Path, id: &str) -> Result<(), Refusal> {
    let unusable = || {
        Refusal::new(
            "RNL-SOURCE-PULL-WRITE-FAILED",
            "The manifest path of the bundle holds a link or a file where a folder belongs. Nothing was written. Remove it or choose another --dir.",
        )
    };
    let mut path = bundle.to_path_buf();
    for part in ["manifests", id] {
        path.push(part);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                return Err(unusable());
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(unusable());
            }
            _ => {}
        }
    }
    Ok(())
}

/// Pulls one manifest into `bundle`. `fetch` returns the body of a URL, at most the given bytes.
/// Reads one URL with a byte ceiling.
pub(crate) type Fetch<'a> = dyn Fn(&str, usize) -> Result<Vec<u8>, FetchFault> + 'a;

/// `replace` allows replacing a manifest that differs.
pub(crate) fn pull(
    request: &Request,
    bundle: &Path,
    replace: bool,
    base: &str,
    running: Version,
    fetch: &Fetch<'_>,
) -> Result<Pulled, Refusal> {
    check_target(bundle, &request.id)?;
    let index_bytes = fetch(&format!("{base}/index.json"), MAX_INDEX_BYTES)
        .map_err(|fault| offline("index", &fault))?;
    let index = Index::parse(&index_bytes).map_err(|fault| index_invalid(&fault))?;
    let entry = choose(&index, request, running)?;
    // Every file is downloaded and verified before the first byte reaches the bundle.
    let mut files: Vec<(&str, Vec<u8>, String)> = Vec::new();
    for file in &entry.files {
        let bytes = fetch(&format!("{base}/{}", file.path), MAX_FILE_BYTES)
            .map_err(|fault| offline("file", &fault))?;
        let digest = sha256_hex(&bytes);
        if digest != file.sha256 {
            return Err(Refusal::new(
                "RNL-SOURCE-PULL-HASH-MISMATCH",
                format!(
                    "The downloaded file {} of {} {} does not match the SHA-256 of the index. Nothing was written. Retry, or use another mirror: a file that does not verify is never installed.",
                    file.name, request.id, entry.version
                ),
            ));
        }
        // The manifest goes first in the report and last into place.
        if file.name == MANIFEST_FILE {
            files.insert(0, (file.name.as_str(), bytes, digest));
        } else {
            files.push((file.name.as_str(), bytes, digest));
        }
    }

    // The manifest must lower in this binary before anything of the version reaches the bundle:
    // with or without --replace, and when the bundle already holds the same bytes.
    if let Some((_, bytes, _)) = files.iter().find(|(name, _, _)| *name == MANIFEST_FILE) {
        check_lowers(&request.id, &entry.version, bytes)?;
    }

    let folder = format!("manifests/{}", request.id);
    let mut pulled = Pulled {
        id: request.id.clone(),
        version: entry.version.clone(),
        files: files
            .iter()
            .map(|(name, _, digest)| PulledFile {
                path: format!("{folder}/{name}"),
                sha256: digest.clone(),
            })
            .collect(),
        previous_version: None,
        replaced: false,
        unchanged: false,
    };
    // What the bundle holds of these files: identical, different or missing.
    let (mut differs, mut missing) = (false, false);
    for (name, bytes, _) in &files {
        match fs::read(bundle.join(&folder).join(name)) {
            Ok(existing) if existing == *bytes => {}
            Ok(existing) => {
                differs = true;
                if *name == MANIFEST_FILE {
                    pulled.previous_version = declared_version(&existing);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => missing = true,
            Err(_) => {
                return Err(Refusal::new(
                    "RNL-SOURCE-PULL-WRITE-FAILED",
                    "A file of the bundle could not be read. Nothing was written. Check its permissions or choose another --dir.",
                ));
            }
        }
    }
    if !differs && !missing {
        pulled.unchanged = true;
        return Ok(pulled);
    }
    if differs {
        if !replace {
            return Err(Refusal::new(
                "RNL-SOURCE-PULL-REPLACE-REQUIRED",
                format!(
                    "{} already holds {} of {}; pulling {} would replace it. Nothing was written. Run again with --replace to replace it: stored cursors are kept.",
                    pulled.manifest_path(),
                    pulled
                        .previous_version
                        .as_deref()
                        .map_or("a manifest with no version".to_owned(), |version| {
                            format!("version {version}")
                        }),
                    request.id,
                    pulled.version
                ),
            ));
        }
        pulled.replaced = true;
    }
    let ordered: Vec<(&str, &[u8])> = files
        .iter()
        .rev()
        .map(|(name, bytes, _)| (*name, bytes.as_slice()))
        .collect();
    install(&bundle.join(&folder), &ordered)?;
    Ok(pulled)
}

/// Writes every file to a temporary file in `folder`, and only when all are written renames each
/// into place, in the order given (the manifest is last). An interrupted pull leaves no truncated
/// file; a failure removes the temporary files that remain.
fn install(folder: &Path, files: &[(&str, &[u8])]) -> Result<(), Refusal> {
    let failed = || {
        Refusal::new(
            "RNL-SOURCE-PULL-WRITE-FAILED",
            "The manifest could not be written to the bundle. Check that --dir is writable and has room.",
        )
    };
    fs::create_dir_all(folder).map_err(|_| failed())?;
    let token = uuid::Uuid::new_v4();
    let temporary = |name: &str| -> PathBuf { folder.join(format!(".runnel-pull-{token}-{name}")) };
    let cleanup = || {
        for (name, _) in files {
            let _ = fs::remove_file(temporary(name));
        }
    };
    for (name, bytes) in files {
        if fs::write(temporary(name), bytes).is_err() {
            cleanup();
            return Err(failed());
        }
    }
    for (name, _) in files {
        if fs::rename(temporary(name), folder.join(name)).is_err() {
            cleanup();
            return Err(failed());
        }
    }
    Ok(())
}

/// Downloads `url` with the hardened client: HTTPS only (plain HTTP only for a loopback mirror
/// named by `RUNNEL_SOURCES_URL`), no redirect, no proxy, at most `limit` bytes.
#[cfg(feature = "http")]
pub(crate) fn download(
    url: &str,
    limit: usize,
    custom_mirror: bool,
) -> Result<Vec<u8>, FetchFault> {
    use std::io::Read;
    use std::time::Duration;
    let plain = url.starts_with("http://");
    if plain && !(custom_mirror && is_loopback(url)) {
        return Err(FetchFault::Unreachable);
    }
    let mut options = runnel_http::HardenedOptions::https();
    options.https_only = !plain;
    options.connect_timeout = Some(Duration::from_secs(10));
    options.never_retry = true;
    options.egress = Some(if custom_mirror {
        runnel_http::EgressPolicy::permissive()
    } else {
        runnel_http::EgressPolicy::strict(Vec::<String>::new())
    });
    let client =
        runnel_http::hardened_blocking_client(&options).map_err(|_| FetchFault::Unreachable)?;
    let response = client
        .get(url)
        .timeout(Duration::from_secs(30))
        .send()
        .map_err(|_| FetchFault::Unreachable)?;
    let status = response.status().as_u16();
    if status != 200 {
        return Err(FetchFault::Status(status));
    }
    let mut body = Vec::new();
    response
        .take(limit as u64 + 1)
        .read_to_end(&mut body)
        .map_err(|_| FetchFault::Unreachable)?;
    if body.len() > limit {
        return Err(FetchFault::TooLarge);
    }
    Ok(body)
}

/// Whether the host of a plain `http://` URL is this machine.
#[cfg(feature = "http")]
fn is_loopback(url: &str) -> bool {
    let rest = url.strip_prefix("http://").unwrap_or(url);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = match authority.rsplit_once(':') {
        Some((host, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => host,
        _ => authority,
    };
    matches!(host, "localhost" | "127.0.0.1" | "[::1]")
}

/// The event a failed pull writes to the log: the code, the id and the version asked for, and
/// never a URL, a path or a server's text.
pub(crate) fn failure_event(request: Option<&Request>, refusal: &Refusal) -> Value {
    json!({
        "severity": "ERROR",
        "message": "runnel_source_pull_failed",
        "code": refusal.code,
        "source_id": request.map(|request| request.id.as_str()),
        "source_version": request.and_then(|request| request.version).map(|version| version.to_string()),
    })
}

#[cfg(test)]
#[path = "../../tests/unit/commands/source_pull/tests.rs"]
mod tests;
