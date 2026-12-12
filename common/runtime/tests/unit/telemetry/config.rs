use super::*;

#[test]
fn nothing_configured_means_no_endpoint_for_any_signal() {
    for signal in ["traces", "metrics", "logs"] {
        assert_eq!(signal_endpoint(None, None, signal), None);
        assert_eq!(signal_endpoint(Some(""), Some("  "), signal), None);
    }
}

#[test]
fn a_signal_endpoint_wins_over_the_base_and_the_base_gets_the_signal_path() {
    assert_eq!(
        signal_endpoint(Some("http://collector:4318/"), None, "logs").as_deref(),
        Some("http://collector:4318/v1/logs")
    );
    assert_eq!(
        signal_endpoint(
            Some("http://collector:4318"),
            Some("http://logs.example/v1/logs"),
            "logs"
        )
        .as_deref(),
        Some("http://logs.example/v1/logs")
    );
}

#[test]
fn the_fixed_warning_carries_no_endpoint_header_or_sdk_text() {
    assert_eq!(
        exporter_failed_warning(),
        serde_json::json!({"severity": "WARNING", "message": "runnel_telemetry_exporter_failed"})
    );
}

fn environment(pairs: &[(&str, &str)]) -> EndpointConfig {
    EndpointConfig::from_reader(|key| {
        pairs
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| (*value).to_owned())
    })
}

#[test]
fn an_absent_blank_or_disabled_endpoint_names_no_signal() {
    let cases: [&[(&str, &str)]; 6] = [
        &[],
        &[("OTEL_EXPORTER_OTLP_ENDPOINT", "")],
        &[("OTEL_EXPORTER_OTLP_ENDPOINT", "   ")],
        &[
            ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", " "),
            ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", ""),
            ("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "  "),
        ],
        &[
            ("OTEL_SDK_DISABLED", "true"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318"),
        ],
        &[
            ("OTEL_SDK_DISABLED", " TRUE "),
            (
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "http://collector/v1/traces",
            ),
            (
                "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
                "http://collector/v1/metrics",
            ),
            (
                "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
                "http://collector/v1/logs",
            ),
        ],
    ];
    for case in cases {
        assert!(
            Signals::from_config(&environment(case)).is_empty(),
            "{case:?}"
        );
    }
}

#[test]
fn a_configured_endpoint_names_its_signals() {
    let signals = Signals::from_config(&environment(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318"),
        (
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
            "http://logs.example/v1/logs",
        ),
    ]));
    assert!(!signals.is_empty());
    assert_eq!(
        signals.traces.as_deref(),
        Some("http://collector:4318/v1/traces")
    );
    assert_eq!(signals.logs.as_deref(), Some("http://logs.example/v1/logs"));
}
