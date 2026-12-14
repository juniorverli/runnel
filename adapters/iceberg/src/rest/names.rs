//! How a catalog names things in a path: the levels of a nested namespace and the prefix its
//! configuration reply carries.

use super::CatalogError;
use serde_json::Value;

/// The unit separator, which joins the levels of a nested namespace in a request path.
pub(super) const NAMESPACE_SEPARATOR: u8 = 0x1f;
/// The most levels a nested namespace has.
pub(super) const MAX_NAMESPACE_LEVELS: usize = 8;

/// The levels of a namespace written with dots: 1 to 8 levels, each non-empty and of letters, digits,
/// `-` and `_`. A namespace of one level is the namespace as it was.
pub(super) fn namespace_levels(namespace: &str) -> Result<Vec<&str>, CatalogError> {
    let levels: Vec<&str> = namespace.split('.').collect();
    let plain = levels.len() <= MAX_NAMESPACE_LEVELS
        && levels.iter().all(|level| {
            !level.is_empty()
                && level
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        });
    plain.then_some(levels).ok_or(CatalogError::InvalidResponse)
}

/// The path segment of a namespace: its levels joined by the unit separator, which [`super::RestCatalog::url`]
/// writes as `%1F`.
pub(super) fn namespace_segment(namespace: &str) -> Result<String, CatalogError> {
    let separator = char::from(NAMESPACE_SEPARATOR).to_string();
    Ok(namespace_levels(namespace)?.join(&separator))
}

/// The prefix from a config reply: `overrides.prefix`, else `defaults.prefix`, else empty.
///
/// The prefix may carry percent escapes and `:`, because a federated catalog names its warehouse
/// there (for example `arn%3Aaws%3A...`). It is put in the path as it came, so an escape may not hide
/// a dot, a control byte or a byte outside this set: `%` must be followed by two hex digits that do
/// not decode to `.` or a control byte, and `..` is refused whatever the spelling.
pub(super) fn prefix_from(config: &Value) -> Result<String, CatalogError> {
    let prefix = match prefix_section(config, "overrides")? {
        Some(prefix) => prefix,
        None => prefix_section(config, "defaults")?.unwrap_or_default(),
    };
    if !prefix
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || b"-_./:%".contains(&byte))
        || prefix.contains("..")
        || !escapes_are_plain(prefix)
    {
        return Err(CatalogError::InvalidResponse);
    }
    Ok(prefix.to_owned())
}

/// Whether every `%` of `text` is followed by two hex digits that decode to a byte that is neither
/// `.` nor a control byte.
fn escapes_are_plain(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let decoded = bytes
                .get(at + 1..at + 3)
                .filter(|pair| pair.iter().all(u8::is_ascii_hexdigit))
                .and_then(|pair| std::str::from_utf8(pair).ok())
                .and_then(|pair| u8::from_str_radix(pair, 16).ok());
            match decoded {
                Some(byte) if byte > 0x1f && byte != 0x7f && byte != b'.' => at += 3,
                _ => return false,
            }
        } else {
            at += 1;
        }
    }
    true
}

fn prefix_section<'a>(config: &'a Value, section: &str) -> Result<Option<&'a str>, CatalogError> {
    match config
        .get(section)
        .and_then(|section| section.get("prefix"))
    {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(prefix)) => Ok(Some(prefix.as_str())),
        Some(_) => Err(CatalogError::InvalidResponse),
    }
}
