//! `runnel source pull <id>[@<version>]`: download one published version of an official source
//! manifest into a bundle.
//!
//! The index and the manifest come from the public repository (or from `RUNNEL_SOURCES_URL`), the
//! manifest is checked against the SHA-256 of the index, and only then is it written, by rename, to
//! `manifests/<id>/manifest.yaml`. A file that did not verify is never written. Stored cursors live in
//! the Pipeline's state, not in the manifest, so replacing a manifest keeps them.
use super::source_index::{Entry, Index, IndexFault, Version, is_id};
use runnel_core::digest::sha256_hex;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

/// The environment variable that points the command at a mirror of the `sources` folder: a base URL
/// under which `index.json` and `<id>/<version>/manifest.yaml` are served.
pub(crate) const SOURCES_URL: &str = "RUNNEL_SOURCES_URL";

/// The most bytes read of the index and of a manifest.
const MAX_INDEX_BYTES: usize = 1024 * 1024;
const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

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

    pub(crate) fn line(&self) -> String {
        runnel_core::diagnostic_text_line(self.code, "source", &self.message, "")
    }
}

/// What a pull did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Pulled {
    pub(crate) id: String,
    pub(crate) version: String,
    pub(crate) sha256: String,
    /// Relative to the bundle.
    pub(crate) path: String,
    /// The version the replaced manifest declared, when a manifest was replaced.
    pub(crate) previous_version: Option<String>,
    pub(crate) replaced: bool,
    /// The bundle already held these bytes: nothing was written.
    pub(crate) unchanged: bool,
}

impl Pulled {
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "schema_version": 1,
            "id": self.id,
            "version": self.version,
            "sha256": self.sha256,
            "path": self.path,
            "replaced": self.replaced,
            "previous_version": self.previous_version,
            "unchanged": self.unchanged,
        })
    }

    pub(crate) fn text(&self) -> String {
        if self.unchanged {
            return format!(
                "{} {} is already in {}; nothing was written",
                self.id, self.version, self.path
            );
        }
        match &self.previous_version {
            Some(previous) if self.replaced => format!(
                "replaced {} {previous} with {} in {}",
                self.id, self.version, self.path
            ),
            _ if self.replaced => format!(
                "replaced {} with version {} in {}",
                self.id, self.version, self.path
            ),
            _ => format!("pulled {} {} into {}", self.id, self.version, self.path),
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

/// The base URL of the `sources` folder: `RUNNEL_SOURCES_URL`, else the folder of the tag of this
/// binary in the public repository.
pub(crate) fn base_url(environment: Option<&str>) -> String {
    match environment {
        Some(url) if !url.trim().is_empty() => url.trim().trim_end_matches('/').to_owned(),
        _ => format!(
            "https://raw.githubusercontent.com/juniorverli/runnel/v{}/sources",
            env!("CARGO_PKG_VERSION")
        ),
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
/// `replace` allows replacing a manifest that differs.
pub(crate) fn pull(
    request: &Request,
    bundle: &Path,
    replace: bool,
    base: &str,
    running: Version,
    fetch: &dyn Fn(&str, usize) -> Result<Vec<u8>, FetchFault>,
) -> Result<Pulled, Refusal> {
    check_target(bundle, &request.id)?;
    let index_bytes = fetch(&format!("{base}/index.json"), MAX_INDEX_BYTES)
        .map_err(|fault| offline("index", &fault))?;
    let index = Index::parse(&index_bytes).map_err(|fault| index_invalid(&fault))?;
    let entry = choose(&index, request, running)?;
    let bytes = fetch(&format!("{base}/{}", entry.path), MAX_MANIFEST_BYTES)
        .map_err(|fault| offline("manifest", &fault))?;
    let digest = sha256_hex(&bytes);
    if digest != entry.sha256 {
        return Err(Refusal::new(
            "RNL-SOURCE-PULL-HASH-MISMATCH",
            format!(
                "The downloaded manifest {} {} does not match the SHA-256 of the index. Nothing was written. Retry, or use another mirror: a file that does not verify is never installed.",
                request.id, entry.version
            ),
        ));
    }

    let relative = format!("manifests/{}/manifest.yaml", request.id);
    let target = bundle.join(&relative);
    let mut pulled = Pulled {
        id: request.id.clone(),
        version: entry.version.clone(),
        sha256: digest,
        path: relative,
        previous_version: None,
        replaced: false,
        unchanged: false,
    };
    match fs::read(&target) {
        Ok(existing) if existing == bytes => {
            pulled.unchanged = true;
            return Ok(pulled);
        }
        Ok(existing) => {
            let previous = declared_version(&existing);
            if !replace {
                return Err(Refusal::new(
                    "RNL-SOURCE-PULL-REPLACE-REQUIRED",
                    format!(
                        "{} already holds {} of {}; pulling {} would replace it. Nothing was written. Run again with --replace to replace it: stored cursors are kept.",
                        pulled.path,
                        previous
                            .as_deref()
                            .map_or("a manifest with no version".to_owned(), |version| {
                                format!("version {version}")
                            }),
                        request.id,
                        pulled.version
                    ),
                ));
            }
            pulled.previous_version = previous;
            pulled.replaced = true;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => {
            return Err(Refusal::new(
                "RNL-SOURCE-PULL-WRITE-FAILED",
                "The manifest in the bundle could not be read. Nothing was written. Check its permissions or choose another --dir.",
            ));
        }
    }
    install(&target, &bytes)?;
    Ok(pulled)
}

/// Writes `bytes` beside `target` and renames them into place, so an interrupted pull never leaves
/// a truncated manifest.
fn install(target: &Path, bytes: &[u8]) -> Result<(), Refusal> {
    let failed = || {
        Refusal::new(
            "RNL-SOURCE-PULL-WRITE-FAILED",
            "The manifest could not be written to the bundle. Nothing was changed. Check that --dir is writable and has room.",
        )
    };
    let folder: PathBuf = target.parent().map(Path::to_path_buf).ok_or_else(failed)?;
    fs::create_dir_all(&folder).map_err(|_| failed())?;
    let temporary = folder.join(format!(".runnel-pull-{}", uuid::Uuid::new_v4()));
    if fs::write(&temporary, bytes)
        .and_then(|()| fs::rename(&temporary, target))
        .is_err()
    {
        let _ = fs::remove_file(&temporary);
        return Err(failed());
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
