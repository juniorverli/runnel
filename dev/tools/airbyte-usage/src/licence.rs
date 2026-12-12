//! The licence gate of the fetch tool. Runnel converts, redistributes and fetches only the Airbyte
//! connectors that Airbyte publishes under the MIT licence. The licence is read from the
//! connector's registry entry before anything of the connector is downloaded. There is no way to
//! override a refusal.

/// The message that refuses a connector, or `None` when its registry entry states the MIT licence.
pub fn refusal(connector: &str, licence: Option<&str>) -> Option<String> {
    match licence.map(str::trim) {
        Some(licence) if licence.eq_ignore_ascii_case("MIT") => None,
        Some(licence) if !licence.is_empty() => Some(format!(
            "refused {connector}: its licence is {licence}, not MIT; Runnel fetches MIT-licensed connectors only"
        )),
        _ => Some(format!(
            "refused {connector}: its registry entry states no licence, so it is not MIT; Runnel fetches MIT-licensed connectors only"
        )),
    }
}
