use super::*;

#[test]
fn the_stages_are_a_closed_set_of_distinct_names() {
    let names: Vec<&str> = ConflictStage::ALL
        .iter()
        .map(|stage| stage.as_str())
        .collect();
    assert_eq!(names, ["claim", "reserve", "publish_rebase"]);
}

#[cfg(feature = "otel")]
mod metric {
    use super::*;
    use crate::commit::tests::conflict_metrics::{attached, conflicts};

    #[test]
    fn a_conflict_counts_by_pipeline_and_stage() {
        let (exporter, provider, _guard) = attached();
        note("orders", ConflictStage::Claim);
        note("orders", ConflictStage::Claim);
        note("orders", ConflictStage::Reserve);
        note("payments", ConflictStage::PublishRebase);
        assert_eq!(
            conflicts(&exporter, &provider),
            [
                ("orders".to_owned(), "claim".to_owned(), 2),
                ("orders".to_owned(), "reserve".to_owned(), 1),
                ("payments".to_owned(), "publish_rebase".to_owned(), 1),
            ]
        );
    }

    #[test]
    fn a_stage_outside_the_closed_set_counts_nothing() {
        let (exporter, provider, _guard) = attached();
        crate::telemetry::commit_conflict("orders", "an arbitrary stage");
        assert!(conflicts(&exporter, &provider).is_empty());
    }

    #[test]
    fn without_feature_metrics_a_conflict_is_a_no_op() {
        note("orders", ConflictStage::Claim);
    }
}
