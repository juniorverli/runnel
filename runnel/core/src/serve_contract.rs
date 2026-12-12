//! Provider-neutral `serve` trigger and maintenance contract.
use serde::{Deserialize, Serialize};

/// Maintenance action requested via `serve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceAction {
    Gc,
    Compact,
    FlatParts,
}

/// Provider-neutral HTTP trigger request for `runnel serve`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServeTriggerRequest {
    pub connection_id: String,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub maintenance: Option<MaintenanceAction>,
}

impl ServeTriggerRequest {
    /// Validate that `connection_id` is non-empty.
    pub fn validate(&self) -> Result<(), String> {
        if self.connection_id.trim().is_empty() {
            return Err("connection_id must not be empty".to_string());
        }
        Ok(())
    }
}

/// Provider-neutral HTTP trigger response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServeTriggerResponse {
    pub status: String,
    pub run_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_and_round_trips_serve_contract() {
        let req = ServeTriggerRequest {
            connection_id: "pokeapi".to_string(),
            idempotency_key: Some("k1".to_string()),
            maintenance: Some(MaintenanceAction::Compact),
        };
        assert!(req.validate().is_ok());
        let json = serde_json::to_string(&req).unwrap();
        let decoded: ServeTriggerRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, req);

        assert!(
            ServeTriggerRequest {
                connection_id: "  ".to_string(),
                idempotency_key: None,
                maintenance: None
            }
            .validate()
            .is_err()
        );
    }
}
