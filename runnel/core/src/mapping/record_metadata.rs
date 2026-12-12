//! Pure record metadata rules shared by physical destination mappers.
//!
//! Names, JSON storage and timestamp encodings belong to the mapper. Identity
//! policies are explicit because historical destinations use different namespaces
//! and versioned seeds; sharing semantics must never rewrite persisted identities.
use super::RecordContext;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataError {
    Identity,
    Generation,
    /// The unit began before its rows were extracted.
    LoadedAt,
}

/// Validate native identities without imposing a destination's representation limits.
pub fn validate_identity(
    run_id: &str,
    attempt_id: &str,
    stream_key: &str,
) -> Result<(), MetadataError> {
    if run_id.is_empty() || attempt_id.is_empty() || stream_key.is_empty() {
        return Err(MetadataError::Identity);
    }
    Ok(())
}

pub fn validate_context(context: &RecordContext) -> Result<(), MetadataError> {
    if context.connection_id.is_empty() {
        return Err(MetadataError::Identity);
    }
    if context.generation_id <= 0 {
        return Err(MetadataError::Generation);
    }
    if context.loaded_at < context.extracted_at {
        return Err(MetadataError::LoadedAt);
    }
    validate_identity(&context.run_id, &context.attempt_id, &context.stream_key)
}

/// A historical UUID v5 policy. Both namespace and seed version are persisted contracts.
#[derive(Clone, Copy, Debug)]
pub struct RecordIdentityPolicy {
    pub namespace: uuid::Uuid,
    pub version: &'static str,
}

impl RecordIdentityPolicy {
    /// `absolute_ordinal` already includes the checkpoint offset. Attempt IDs,
    /// generation and clocks deliberately do not participate in record identity.
    pub fn record_id(
        self,
        connection_id: Option<&str>,
        run_id: &str,
        stream_key: &str,
        absolute_ordinal: usize,
    ) -> uuid::Uuid {
        let seed = if let Some(connection_id) = connection_id {
            serde_json::to_vec(&(
                self.version,
                connection_id,
                run_id,
                stream_key,
                absolute_ordinal,
            ))
        } else {
            serde_json::to_vec(&(self.version, run_id, stream_key, absolute_ordinal))
        }
        .expect("string tuple JSON");
        uuid::Uuid::new_v5(&self.namespace, &seed)
    }

    /// The identity of a row by its content: `canonical` is the row's lossless JSON. The run, the
    /// attempt and the row's position do not participate, so the same row has the same identity in
    /// every run, and any change to the row gives another one.
    pub fn content_id(self, connection_id: &str, stream_key: &str, canonical: &str) -> uuid::Uuid {
        let seed = serde_json::to_vec(&(
            self.version,
            "content",
            connection_id,
            stream_key,
            canonical,
        ))
        .expect("string tuple JSON");
        uuid::Uuid::new_v5(&self.namespace, &seed)
    }
}
