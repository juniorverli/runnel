//! The transport settings of the connection a loaded configuration keeps, for the commands whose
//! connection is not read by `runnel_core`'s run reader. They are read before the client is built,
//! the way a run's connection is.
use serde_json::Value;

/// The `network.allow_hosts` of the merged connection a load kept. Loading already validated
/// those bytes. The parser keeps the first of a repeated key: the validation accepts a repeated
/// key only when the first and the last value agree, so both read the same document.
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
#[cfg_attr(not(feature = "airbyte-import"), allow(dead_code))]
pub(crate) fn hosts_from_loaded(loaded: &runnel_core::ValidatedConfiguration) -> Vec<String> {
    transport_from_loaded(loaded).egress_allow_hosts
}

/// The transport settings of the connection document a load kept, read the way
/// [`hosts_from_loaded`] reads the allow list. `state import` reads them on every destination, so the
/// function is in every build.
pub(crate) fn transport_from_loaded(
    loaded: &runnel_core::ValidatedConfiguration,
) -> runnel_core::TransportSettings {
    let mut options = serde_saphyr::Options::default();
    options.duplicate_keys = serde_saphyr::DuplicateKeyPolicy::FirstWins;
    serde_saphyr::from_slice_with_options::<Value>(&loaded.connection_bytes, options)
        .ok()
        .map(|connection| runnel_core::TransportSettings::from_connection(&connection))
        .unwrap_or_default()
}

#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
#[path = "../../tests/unit/commands/egress/tests.rs"]
mod tests;
