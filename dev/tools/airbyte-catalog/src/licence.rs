//! The licence gate of the catalog tool. Runnel converts, redistributes and fetches only the
//! Airbyte connectors that Airbyte publishes under the MIT licence. The licence is read from the
//! connector's registry entry, and every entry that does not state it is dropped before anything
//! is normalized or reported. There is no way to override a refusal.

use serde_json::Value;

/// The message that refuses a connector, or `None` when its registry entry states the MIT licence.
pub fn refusal(connector: &str, licence: Option<&str>) -> Option<String> {
    match licence.map(str::trim) {
        Some(licence) if licence.eq_ignore_ascii_case("MIT") => None,
        Some(licence) if !licence.is_empty() => Some(format!(
            "refused {connector}: its licence is {licence}, not MIT; Runnel catalogs MIT-licensed connectors only"
        )),
        _ => Some(format!(
            "refused {connector}: its registry entry states no licence, so it is not MIT; Runnel catalogs MIT-licensed connectors only"
        )),
    }
}

/// Keeps the MIT-licensed rows of a registry's `sources` and `destinations` and returns one
/// message for each row it dropped.
pub fn keep_mit(registry: &mut Value) -> Vec<String> {
    let mut refused = Vec::new();
    for key in ["sources", "destinations"] {
        let Some(rows) = registry.get_mut(key).and_then(Value::as_array_mut) else {
            continue;
        };
        rows.retain(|row| {
            let name = row
                .get("dockerRepository")
                .or_else(|| row.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("an unnamed connector");
            match refusal(name, row.get("license").and_then(Value::as_str)) {
                Some(message) => {
                    refused.push(message);
                    false
                }
                None => true,
            }
        });
    }
    refused
}

#[cfg(test)]
#[path = "../tests/unit/licence/tests.rs"]
mod tests;
