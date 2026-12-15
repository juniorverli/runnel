//! The count of secret reads by closed class, read back from an in-memory exporter.
use super::*;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};
use runnel_core::telemetry::{FeatureMetrics, with_feature_metrics};

fn local(value: &serde_json::Value) -> LocalSecrets {
    // The reference rules are process-wide; a read of a pinned reference is refused without them.
    super::tests::register_rules();
    let path = std::env::temp_dir().join(format!("runnel-secret-fetch-{}", uuid::Uuid::new_v4()));
    std::fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
    let result = LocalSecrets::read(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    result
}

#[test]
fn each_read_counts_once_under_ok_or_the_class_of_its_failure() {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = FeatureMetrics::new(&provider.meter("runnel"));
    let _guard =
        with_feature_metrics(opentelemetry::Context::new(), std::sync::Arc::new(metrics)).attach();

    let reference = "projects/local/secrets/token/versions/latest";
    let mut secrets = Secrets::new(Backend::Local(local(&serde_json::json!({
        reference: {"version": "projects/local/secrets/token/versions/3", "value": "fixture-only"}
    }))));
    assert!(secrets.access(reference, Duration::from_secs(1)).is_ok());
    assert!(
        secrets
            .access("absent-reference", Duration::from_secs(1))
            .is_err()
    );
    assert!(
        secrets
            .access(
                "env:RUNNEL_ABSENT_VARIABLE_FOR_TESTS",
                Duration::from_secs(1)
            )
            .is_err()
    );
    assert!(secrets.access(reference, Duration::ZERO).is_err());

    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let metric = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "runnel.secret.fetches")
        .expect("the counter is exported");
    let AggregatedMetrics::U64(MetricData::Sum(data)) = metric.data() else {
        panic!("counter")
    };
    let mut series = data
        .data_points()
        .map(|point| {
            let labels = point.attributes().count();
            let class = point
                .attributes()
                .find(|attribute| attribute.key.as_str() == "class")
                .map(|attribute| attribute.value.to_string())
                .unwrap();
            (class, point.value(), labels)
        })
        .collect::<Vec<_>>();
    series.sort();
    // One label only, so no reference or name is in the series.
    assert_eq!(
        series,
        vec![
            ("deadline".to_owned(), 1, 1),
            ("not_found".to_owned(), 2, 1),
            ("ok".to_owned(), 1, 1),
        ]
    );
    let debug = format!("{series:?} {metric:?}");
    assert!(!debug.contains("absent-reference") && !debug.contains("fixture-only"));
}

#[test]
fn a_deadline_and_a_local_miss_keep_their_class_through_the_port() {
    let secrets = Secrets::new(Backend::Local(local(&serde_json::json!({}))));
    assert_eq!(
        secrets.failure_class(&ExecutionError::Deadline),
        SecretClass::Deadline
    );
    assert_eq!(
        secrets.failure_class(&ExecutionError::Secret),
        SecretClass::NotFound
    );
}
