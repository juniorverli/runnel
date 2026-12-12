//! Downstream run trigger evaluation from upstream commit events.
use serde::{Deserialize, Serialize};

/// CloudEvents type for a committed run notification.
pub const RUN_COMMITTED_EVENT_TYPE: &str = "run.committed";

/// Upstream commit notification emitted when a run finishes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitNotification {
    pub connection_id: String,
    pub run_id: String,
    pub streams: Vec<String>,
}

/// Rule linking an upstream connection's committed streams to a downstream connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownstreamRule {
    pub source_connection: String,
    pub required_streams: Vec<String>,
    pub target_connection: String,
}

/// A downstream run to invoke with a deterministic idempotency key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggeredRun {
    pub target_connection: String,
    pub idempotency_key: String,
    pub upstream_run_id: String,
}

/// Evaluate `rules` against `event` and return all triggered downstream runs.
pub fn evaluate_downstream_triggers(
    event: &CommitNotification,
    rules: &[DownstreamRule],
) -> Vec<TriggeredRun> {
    rules
        .iter()
        .filter(|rule| rule.source_connection == event.connection_id)
        .filter(|rule| {
            rule.required_streams
                .iter()
                .all(|req| event.streams.iter().any(|s| s == req))
        })
        .map(|rule| TriggeredRun {
            target_connection: rule.target_connection.clone(),
            idempotency_key: format!("{}:{}", rule.target_connection, event.run_id),
            upstream_run_id: event.run_id.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_rules_by_connection_and_required_streams() {
        let ev = CommitNotification {
            connection_id: "raw-pokeapi".to_string(),
            run_id: "run-99".to_string(),
            streams: vec!["pokemon".to_string(), "berries".to_string()],
        };
        let rules = vec![
            DownstreamRule {
                source_connection: "raw-pokeapi".to_string(),
                required_streams: vec!["pokemon".to_string()],
                target_connection: "derived-pokeapi".to_string(),
            },
            DownstreamRule {
                source_connection: "raw-pokeapi".to_string(),
                required_streams: vec!["missing_stream".to_string()],
                target_connection: "skipped-conn".to_string(),
            },
        ];
        let triggered = evaluate_downstream_triggers(&ev, &rules);
        assert_eq!(triggered.len(), 1);
        assert_eq!(triggered[0].target_connection, "derived-pokeapi");
        assert_eq!(triggered[0].idempotency_key, "derived-pokeapi:run-99");
    }
}
