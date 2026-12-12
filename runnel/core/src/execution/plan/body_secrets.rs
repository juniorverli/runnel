//! Which secrets a request body may read.
use super::*;
use crate::execution::SecretRefs;

/// Whether a stream's body reads a secret where none may go. A secret may be read into the body
/// only when the URL opens with a literal `https://host/`: it then goes to the host the manifest
/// fixes, as a header's would. A plain read of a reference (flat, or a nested leaf) is the value;
/// any other form (a statement template, a filter) may carry only whole flat references. An
/// object that merely holds a secret leaf is never a value.
pub(super) fn body_secret_unsafe(stream: &Stream, secrets: &SecretRefs) -> bool {
    let Some(body) = &stream.body else {
        return false;
    };
    let mut templates = Vec::new();
    body.templates(&mut templates);
    templates.iter().any(|template| {
        let keys = template.config_keys();
        keys.iter().any(|key| secrets.contains_key(key))
            && (!stream.literal_origin
                || (template.plain_secret_reads(secrets).is_none()
                    && keys
                        .iter()
                        .any(|key| secrets.contains_key(key) && secrets.resource(key).is_none())))
    })
}
