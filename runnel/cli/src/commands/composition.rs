//! CLI composition policy specific to `runnel`: local control database selection and
//! uncompiled cloud control responses. Shared secrets and GCS client constructors live in
//! `runnel_runtime::composition`.
use std::path::Path;

use runnel_core::destinations::LocalControl;
pub(crate) use runnel_runtime::composition::secrets;

/// Local control selection is explicit composition policy. The destination's runtime says whether
/// it keeps a local control database and checks the one the caller selects; a destination without
/// a runtime keeps none. Never silently ignore a selector.
pub(super) fn control_database<'a>(
    destination_type: &str,
    configured: Option<&'a Path>,
) -> Result<Option<&'a Path>, &'static str> {
    let bucket = std::env::var(runnel_core::product::env::CONTROL_BUCKET).ok();
    control_database_with_bucket(destination_type, configured, bucket)
}

/// [`control_database`] with the control bucket given. An `Optional` runtime needs no database when
/// its `control_bucket` rule accepts the bucket; otherwise the run still names the database.
pub(super) fn control_database_with_bucket<'a>(
    destination_type: &str,
    configured: Option<&'a Path>,
    bucket: Option<String>,
) -> Result<Option<&'a Path>, &'static str> {
    let Some(runtime) = runnel_core::destinations::runtime(destination_type) else {
        return match configured {
            Some(_) => Err("control_database_unsupported"),
            None => Ok(None),
        };
    };
    match (runtime.local_control(), configured) {
        (LocalControl::Unsupported, None) => Ok(None),
        (LocalControl::Unsupported, Some(_)) => Err("control_database_unsupported"),
        (LocalControl::Required, None) => Err("control_database_required"),
        (LocalControl::Optional, None) => match runtime.control_bucket(bucket) {
            Ok(Some(_)) => Ok(None),
            _ => Err("control_database_required"),
        },
        (LocalControl::Required | LocalControl::Optional, Some(path)) => {
            runtime.validate_control_database(path)?;
            Ok(Some(path))
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/composition/tests.rs"]
mod tests;
