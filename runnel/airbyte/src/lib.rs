//! Conversion from the Airbyte formats into Runnel's own.
//!
//! `state_import` parses an exported Airbyte cursor state into the core's state-import types: its
//! matching is the core's. It is pure: `serde_json::Value` in, core types or a stable error code
//! out, with no file read and no network connection.
//!
//! The `overlay` module applies externally supplied patches through the core's
//! `ManifestAdaptation` port.
mod overlay;
pub mod state_import;

pub use overlay::OverlaySet;
