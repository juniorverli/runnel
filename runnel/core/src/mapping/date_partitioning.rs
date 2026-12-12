//! Opt-in schema identity binding. Default mapper documents remain byte-identical.
use super::{Mapper, MappingConfigError, schema_document_identity};
use crate::date_partitioning::DatePartitionPolicy;
use serde_json::{Value, json};

impl Mapper {
    pub(crate) fn with_date_partitioning(
        mut self,
        policy: &DatePartitionPolicy,
    ) -> Result<Self, MappingConfigError> {
        let document = policy.identity_document(&self);
        self.schema_identity = schema_document_identity(&document).ok_or(MappingConfigError {
            code: "RNL-DESTINATION-DATE-PARTITIONING-INVALID",
            path: "/date_partitioning",
            message: "Date partition identity cannot be represented as canonical JSON.",
        })?;
        self.identity_document = document;
        Ok(self)
    }

    /// Bind an already validated, digest-only per-stream composition to the mapper.
    /// Callers must apply this only to a partitioned mapper after admission succeeds.
    pub(crate) fn with_partition_composition(
        mut self,
        composition: &Value,
    ) -> Result<Self, MappingConfigError> {
        let document = json!({
            "mapping_policy": self.identity_document["mapping_policy"],
            "base_output": self.identity_document,
            "composition": composition,
        });
        self.schema_identity = schema_document_identity(&document).ok_or(MappingConfigError {
            code: "RNL-DESTINATION-DATE-PARTITIONING-INVALID",
            path: "/date_partitioning",
            message: "Date partition composition identity cannot be represented as canonical JSON.",
        })?;
        self.identity_document = document;
        Ok(self)
    }
}
