//! The index of the published versions of the official source manifests (`sources/index.json` of the
//! repository). The binary embeds the index of its own release, so `runnel source list` names the
//! versions without a network; `runnel source pull` fetches the same file and checks every download
//! against it. Reading the index is pure: nothing here touches the network or the disk.
#![cfg_attr(not(feature = "http"), allow(dead_code))]
use serde_json::Value;
use std::collections::BTreeMap;

/// A release number, `x.y.z`. A pre-release suffix of the running binary (`0.1.8-rc.1`) is dropped
/// before the comparison: a release candidate supports what its release supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Version(u64, u64, u64);

impl Version {
    /// Parses `x.y.z`: three numbers with no sign, no leading zero and no suffix.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let mut numbers = text.split('.');
        let mut next = || -> Option<u64> {
            let part = numbers.next()?;
            let plain = !part.is_empty()
                && part.bytes().all(|byte| byte.is_ascii_digit())
                && (part == "0" || !part.starts_with('0'));
            if plain { part.parse().ok() } else { None }
        };
        let version = Self(next()?, next()?, next()?);
        numbers.next().is_none().then_some(version)
    }

    /// The version of the running binary.
    pub(crate) fn running() -> Self {
        let text = env!("CARGO_PKG_VERSION");
        let release = text.split(['-', '+']).next().unwrap_or(text);
        Self::parse(release).expect("the package version is x.y.z")
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

/// One published version of one manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) version: String,
    pub(crate) min_runnel: String,
    pub(crate) date: String,
    /// Every file of the version, `manifest.yaml` among them, in the order of the index.
    pub(crate) files: Vec<IndexedFile>,
    number: Version,
    minimum: Version,
}

/// One file of a version: its path relative to the `sources` folder (`<id>/<version>/<name>`), the
/// name it has in a bundle and the SHA-256 of its bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexedFile {
    pub(crate) path: String,
    pub(crate) name: String,
    pub(crate) sha256: String,
}

/// The name of the file every version holds, the manifest itself.
pub(crate) const MANIFEST_FILE: &str = "manifest.yaml";

/// A file name of a version: letters, digits, `.`, `-` and `_`, from a letter or a digit.
fn is_file_name(text: &str) -> bool {
    text.len() <= 64
        && text
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

impl Entry {
    /// Whether a binary of release `running` can use this version.
    pub(crate) fn supported_by(&self, running: Version) -> bool {
        self.minimum <= running
    }
}

/// Every published version of every official manifest, oldest first within an id.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Index {
    sources: BTreeMap<String, Vec<Entry>>,
}

/// Why a document is not an index. The text names the first fault and never repeats a value of
/// the document.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct IndexFault(pub(crate) &'static str);

/// A manifest id: lower-case letters, digits, `-` and `_`, from a letter or a digit.
pub(crate) fn is_id(text: &str) -> bool {
    let mut bytes = text.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && text.len() <= 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_".contains(&byte))
}

fn is_sha256(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_date(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 10
        && bytes
            .iter()
            .enumerate()
            .all(|(position, byte)| match position {
                4 | 7 => *byte == b'-',
                _ => byte.is_ascii_digit(),
            })
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

/// The `files` of one version: each a `path` of `<id>/<version>/<name>` and a `sha256`, with the
/// manifest among them.
fn indexed_files(version: &Value, id: &str, name: &str) -> Result<Vec<IndexedFile>, IndexFault> {
    let listed = version
        .get("files")
        .and_then(Value::as_array)
        .ok_or(IndexFault("a version has no files list"))?;
    let mut files: Vec<IndexedFile> = Vec::new();
    for file in listed {
        let path = text(file, "path").unwrap_or_default();
        let file_name = path
            .strip_prefix(&format!("{id}/{name}/"))
            .filter(|file_name| is_file_name(file_name))
            .ok_or(IndexFault("a file path is not <id>/<version>/<name>"))?;
        let sha256 = text(file, "sha256")
            .filter(|digest| is_sha256(digest))
            .ok_or(IndexFault(
                "a sha256 is not 64 lower-case hexadecimal digits",
            ))?;
        if files.iter().any(|known| known.name == file_name) {
            return Err(IndexFault("a version lists one file twice"));
        }
        files.push(IndexedFile {
            path: path.to_owned(),
            name: file_name.to_owned(),
            sha256: sha256.to_owned(),
        });
    }
    if files.iter().all(|file| file.name != MANIFEST_FILE) {
        return Err(IndexFault("a version lists no manifest.yaml"));
    }
    Ok(files)
}

impl Index {
    /// Reads an index document. Every version is `x.y.z`, no id lists a version twice, a version
    /// lists its files (each `<id>/<version>/<name>` once, `manifest.yaml` among them) and every
    /// digest is 64 lower-case hexadecimal digits.
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, IndexFault> {
        let document: Value =
            serde_json::from_slice(bytes).map_err(|_| IndexFault("it is not a JSON document"))?;
        if document.get("schema_version").and_then(Value::as_u64) != Some(1) {
            return Err(IndexFault("its schema_version is not 1"));
        }
        let sources = document
            .get("sources")
            .and_then(Value::as_object)
            .ok_or(IndexFault("it has no sources object"))?;
        let mut parsed = BTreeMap::new();
        for (id, source) in sources {
            if !is_id(id) {
                return Err(IndexFault("an id is not a manifest id"));
            }
            let versions = source
                .get("versions")
                .and_then(Value::as_array)
                .ok_or(IndexFault("an id has no versions list"))?;
            let mut entries: Vec<Entry> = Vec::new();
            for version in versions {
                let number = text(version, "version")
                    .and_then(Version::parse)
                    .ok_or(IndexFault("a version is not x.y.z"))?;
                let minimum = text(version, "min_runnel")
                    .and_then(Version::parse)
                    .ok_or(IndexFault("a min_runnel is not x.y.z"))?;
                let date = text(version, "date")
                    .filter(|date| is_date(date))
                    .ok_or(IndexFault("a date is not YYYY-MM-DD"))?;
                let name = text(version, "version").unwrap_or_default();
                let files = indexed_files(version, id, name)?;
                if entries.iter().any(|entry| entry.number == number) {
                    return Err(IndexFault("an id lists one version twice"));
                }
                entries.push(Entry {
                    version: name.to_owned(),
                    min_runnel: text(version, "min_runnel").unwrap_or_default().to_owned(),
                    date: date.to_owned(),
                    files,
                    number,
                    minimum,
                });
            }
            entries.sort_by_key(|entry| entry.number);
            parsed.insert(id.clone(), entries);
        }
        Ok(Self { sources: parsed })
    }

    /// The index this binary embeds. It is a file of the repository that a test checks, so a
    /// failure to read it is a build fault.
    pub(crate) fn embedded() -> Self {
        Self::parse(super::assets::INDEX).expect("the embedded sources/index.json is valid")
    }

    /// Whether the index knows `id`.
    pub(crate) fn knows(&self, id: &str) -> bool {
        self.sources.contains_key(id)
    }

    /// The versions of `id`, oldest first; none for an id the index does not list.
    pub(crate) fn versions(&self, id: &str) -> &[Entry] {
        self.sources.get(id).map_or(&[], Vec::as_slice)
    }

    /// The exact version `version` of `id`.
    pub(crate) fn find(&self, id: &str, version: Version) -> Option<&Entry> {
        self.versions(id)
            .iter()
            .find(|entry| entry.number == version)
    }

    /// The newest version of `id` that a binary of release `running` supports.
    pub(crate) fn newest_supported(&self, id: &str, running: Version) -> Option<&Entry> {
        self.versions(id)
            .iter()
            .rev()
            .find(|entry| entry.supported_by(running))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/source_index/tests.rs"]
mod tests;
