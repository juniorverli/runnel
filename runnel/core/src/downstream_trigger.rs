//! Downstream run trigger evaluation from upstream commit events.
use serde::{Deserialize, Serialize};

/// CloudEvents type for a committed run notification.
pub const RUN_COMMITTED_EVENT_TYPE: &str = "run.committed";

/// Upstream commit notification emitted when a run finishes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitNotification {
    pub pipeline_id: String,
    pub run_id: String,
    pub streams: Vec<String>,
}

/// Rule linking an upstream pipeline's committed streams to a downstream pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownstreamRule {
    pub source_pipeline: String,
    pub required_streams: Vec<String>,
    pub target_pipeline: String,
}

/// A downstream run to invoke with a deterministic idempotency key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggeredRun {
    pub target_pipeline: String,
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
        .filter(|rule| rule.source_pipeline == event.pipeline_id)
        .filter(|rule| {
            rule.required_streams
                .iter()
                .all(|req| event.streams.iter().any(|s| s == req))
        })
        .map(|rule| TriggeredRun {
            target_pipeline: rule.target_pipeline.clone(),
            idempotency_key: format!("{}:{}", rule.target_pipeline, event.run_id),
            upstream_run_id: event.run_id.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_rules_by_pipeline_and_required_streams() {
        let ev = CommitNotification {
            pipeline_id: "raw-pokeapi".to_string(),
            run_id: "run-99".to_string(),
            streams: vec!["pokemon".to_string(), "berries".to_string()],
        };
        let rules = vec![
            DownstreamRule {
                source_pipeline: "raw-pokeapi".to_string(),
                required_streams: vec!["pokemon".to_string()],
                target_pipeline: "derived-pokeapi".to_string(),
            },
            DownstreamRule {
                source_pipeline: "raw-pokeapi".to_string(),
                required_streams: vec!["missing_stream".to_string()],
                target_pipeline: "skipped-conn".to_string(),
            },
        ];
        let triggered = evaluate_downstream_triggers(&ev, &rules);
        assert_eq!(triggered.len(), 1);
        assert_eq!(triggered[0].target_pipeline, "derived-pokeapi");
        assert_eq!(triggered[0].idempotency_key, "derived-pokeapi:run-99");
    }
}
