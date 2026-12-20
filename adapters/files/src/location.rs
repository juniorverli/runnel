//! The object-storage location of one stream: `<scheme>://<bucket>/<prefix>`, checked offline. The
//! scheme is `gs`, `s3` or `az` (the bucket of `az` is the container; its storage account is a
//! setting of the pipeline, not of the path), or `file` for a local directory.
//!
//! The location is a prefix, not a pattern: every object whose name starts with it belongs to the
//! stream. A prefix that is not empty ends with `/`, so `exports/orders/` never reaches
//! `exports/orders_old/`. A location carries no credential: no user information, no query (a signed
//! URL's signature lives there) and no fragment. Two streams may not reach the same object, so no
//! prefix of a bucket may start another stream's prefix of the same bucket.

use runnel_core::Diagnostic;

/// The longest location, in bytes.
const MAX_LOCATION_BYTES: usize = 1024;

/// One stream's location, parsed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Location {
    pub scheme: String,
    pub bucket: String,
    /// Empty (the whole bucket) or ending with `/`.
    pub prefix: String,
}

impl Location {
    /// Whether an object of one location can be an object of the other.
    pub(crate) fn overlaps(&self, other: &Location) -> bool {
        self.scheme == other.scheme
            && self.bucket == other.bucket
            && (self.prefix.starts_with(&other.prefix) || other.prefix.starts_with(&self.prefix))
    }
}

/// Parses `text`, found at `path`, for a store whose scheme is one of `schemes`.
pub(crate) fn parse(text: &str, path: &str, schemes: &[&str]) -> Result<Location, Diagnostic> {
    let invalid = |message: &'static str| super::diag("RNL-FILES-PATH-INVALID", path, message);
    if text.is_empty() || text.len() > MAX_LOCATION_BYTES || text.chars().any(char::is_control) {
        return Err(invalid(
            "A stream path is a URI of at most 1024 characters without control characters.",
        ));
    }
    let Some((scheme, rest)) = text.split_once("://") else {
        return Err(invalid(
            "A stream path is a URI <scheme>://<bucket>/<prefix>/, such as gs://bucket/exports/orders/, s3://bucket/exports/orders/ or az://container/exports/orders/.",
        ));
    };
    let (authority, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    if authority.contains('@') || text.contains('?') || text.contains('#') {
        return Err(super::diag(
            "RNL-FILES-PATH-CREDENTIALS",
            path,
            "A stream path carries no credential: no user information, no query and no fragment. The store's own credentials are used.",
        ));
    }
    if !schemes.contains(&scheme) {
        return Err(super::diag(
            "RNL-FILES-SCHEME-UNSUPPORTED",
            path,
            unsupported_message(scheme),
        ));
    }
    if scheme == "file" {
        if !authority.is_empty() {
            return Err(invalid(
                "A local file:// stream path uses an empty authority and an absolute directory ending with /, such as file:///data/exports/.",
            ));
        }
        let dir_path = format!("/{prefix}");
        if prefix.is_empty()
            || !prefix.ends_with('/')
            || prefix.contains('\\')
            || prefix
                .trim_end_matches('/')
                .split('/')
                .any(|segment| segment.is_empty() || segment == "." || segment == "..")
        {
            return Err(invalid(
                "A local file:// stream path is an absolute directory ending with /, with no empty, . or .. segment and no backslash.",
            ));
        }
        return Ok(Location {
            scheme: scheme.to_owned(),
            bucket: String::new(),
            prefix: dir_path,
        });
    }
    if !valid_bucket(scheme, authority) {
        return Err(invalid(bucket_message(scheme)));
    }
    if !prefix.is_empty()
        && (!prefix.ends_with('/')
            || prefix.contains('\\')
            || prefix
                .trim_end_matches('/')
                .split('/')
                .any(|segment| segment.is_empty() || segment == "." || segment == ".."))
    {
        return Err(invalid(
            "The prefix of a stream path ends with /, and has no empty, . or .. segment and no backslash.",
        ));
    }
    Ok(Location {
        scheme: scheme.to_owned(),
        bucket: authority.to_owned(),
        prefix: prefix.to_owned(),
    })
}

/// Why a scheme is refused: the build reads it only when the feature of its store is compiled in.
fn unsupported_message(scheme: &str) -> &'static str {
    match scheme {
        "s3" => {
            "An s3:// stream path needs a build with the s3 feature, and this build was compiled without it."
        }
        "az" => {
            "An az:// stream path needs a build with the azure feature, and this build was compiled without it."
        }
        "gs" => {
            "A gs:// stream path needs a build with the gcs feature, and this build was compiled without it."
        }
        _ => {
            "The stream path names a storage scheme this build does not read: the schemes are file://, gs://, s3:// and az://, each of the last three where its feature is compiled in."
        }
    }
}

/// Why a bucket (or container) name is refused, by scheme.
fn bucket_message(scheme: &str) -> &'static str {
    match scheme {
        "s3" => {
            "The bucket of an s3:// stream path is 3 to 63 lower-case letters, digits, dots or hyphens, starting and ending with a letter or a digit, with no two dots in a row and not an IP address."
        }
        "az" => {
            "The container of an az:// stream path is 3 to 63 lower-case letters, digits or hyphens, starting and ending with a letter or a digit, with no two hyphens in a row."
        }
        _ => {
            "The bucket of a stream path is 3 to 222 lower-case letters, digits, hyphens, underscores or dots."
        }
    }
}

/// A bucket name an object store can address, by the rules of the store the scheme names. The
/// store adapter validates it again.
fn valid_bucket(scheme: &str, name: &str) -> bool {
    match scheme {
        "s3" => {
            (3..=63).contains(&name.len())
                && name.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'-' | b'.')
                })
                && name.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                && name.ends_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                && !name.contains("..")
                && name.parse::<std::net::Ipv4Addr>().is_err()
        }
        "az" => {
            (3..=63).contains(&name.len())
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
                && !name.starts_with('-')
                && !name.ends_with('-')
                && !name.contains("--")
        }
        _ => {
            (3..=222).contains(&name.len())
                && name.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'-' | b'_' | b'.')
                })
                && !name.starts_with(['-', '_', '.'])
                && !name.ends_with(['-', '_', '.'])
        }
    }
}

/// Whether the object `name` is one a stream reads for `format`: matching extension, not a hidden
/// or marker object (a last segment starting with `_` or `.`), and not a folder placeholder.
pub(crate) fn readable_object_for(name: &str, format: crate::format::Format) -> bool {
    let last = name.rsplit('/').next().unwrap_or(name);
    !last.is_empty() && !last.starts_with(['_', '.']) && format.matches_file_name(last)
}

/// Whether the object `name` is a readable Parquet file (shorthand for tests).
#[cfg(test)]
pub(crate) fn readable_object(name: &str) -> bool {
    readable_object_for(name, crate::format::Format::Parquet)
}

#[cfg(test)]
#[path = "../tests/unit/location/tests.rs"]
mod tests;
