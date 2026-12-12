//! Safe source-schema diagnostics, independent of destination record validation.
use serde::{Deserialize, Serialize};

/// Observations after source normalization and before connection filtering or mapping.
/// A stream without a usable source validator has no observation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Counts")]
pub struct SourceSchemaObservation {
    pub examined: usize,
    pub matching: usize,
    pub mismatching: usize,
}

#[derive(Deserialize)]
struct Counts {
    examined: usize,
    matching: usize,
    mismatching: usize,
}

impl TryFrom<Counts> for SourceSchemaObservation {
    type Error = &'static str;
    fn try_from(value: Counts) -> Result<Self, Self::Error> {
        let observation = Self {
            examined: value.examined,
            matching: value.matching,
            mismatching: value.mismatching,
        };
        observation
            .is_valid()
            .then_some(observation)
            .ok_or("invalid source schema observation")
    }
}

impl SourceSchemaObservation {
    pub fn is_valid(&self) -> bool {
        self.matching.checked_add(self.mismatching) == Some(self.examined)
    }

    pub(super) fn merge(&mut self, other: Self) {
        // Runtime record/page limits bound these totals before this merge.
        self.examined = self
            .examined
            .checked_add(other.examined)
            .expect("bounded schema observations");
        self.matching = self
            .matching
            .checked_add(other.matching)
            .expect("bounded schema observations");
        self.mismatching = self
            .mismatching
            .checked_add(other.mismatching)
            .expect("bounded schema observations");
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/schema_observation/tests.rs"]
mod tests;
