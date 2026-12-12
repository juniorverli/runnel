//! How the CLI shows data-quality checks (see `runnel_core::quality`): the configured checks, the
//! results a run reports, and the structured event a run writes.
use runnel_core::ValidatedConfiguration;
use runnel_core::quality::{CheckStatus, QualityReport};
use runnel_runtime::result::Console;
use serde_json::{Value, json};

/// The results the run of `loaded` evaluated, unless the outcome was a stored one answered again,
/// which did no new work.
pub(crate) fn last_report(loaded: &ValidatedConfiguration, reused: bool) -> Option<QualityReport> {
    if reused {
        return None;
    }
    loaded.plan.quality().last_report()
}

/// The structured event of a run's quality results. It holds counts, field paths and timestamps
/// the checks read, never a record or a value of one.
pub(crate) fn event(run_id: &str, connection_id: &str, report: &QualityReport) -> Value {
    let failed = report.failed();
    let warnings = report
        .results
        .iter()
        .filter(|result| result.status == CheckStatus::Warn)
        .count();
    json!({
        "severity": if failed { "ERROR" } else if warnings > 0 { "WARNING" } else { "INFO" },
        "message": "runnel_quality_checks",
        "run_id": run_id,
        "connection_id": connection_id,
        "failed": failed,
        "warnings": warnings,
        "quality": report,
    })
}

/// Add the results to a run result as `quality`.
pub(crate) fn mark_result(value: &mut Value, report: Option<&QualityReport>) {
    if let Some(report) = report {
        value["quality"] = json!(report);
    }
}

/// One line per check that did not pass, then the count of the ones that did.
pub(crate) fn print_lines(console: &mut dyn Console, report: &QualityReport) {
    let passed = report
        .results
        .iter()
        .filter(|result| result.status == CheckStatus::Pass)
        .count();
    for result in report.problems() {
        let line = format!(
            "Quality {}: {} {} (unit {}): {} (expected {})",
            match result.status {
                CheckStatus::Warn => "warning",
                _ => "failure",
            },
            runnel_core::commit::stream_label(&result.stream),
            result.check,
            result.unit,
            result.observed,
            result.expected,
        );
        if result.status == CheckStatus::Warn {
            console.out(&line);
        } else {
            console.err(&line);
        }
    }
    console.out(&format!("Quality checks passed: {passed}"));
}

/// The checks a Connection declares, by stream key, as `inspect` and `status` show them.
pub(crate) fn configured(loaded: &ValidatedConfiguration) -> Value {
    loaded.plan.quality().describe()
}

/// Add `quality` to a run's status: the checks the Connection configures now, and what the
/// attempt that ended the run recorded (absent when it recorded none).
pub(crate) fn add_to_status(
    control: &mut (impl runnel_core::commit::CommitControlPort + ?Sized),
    loaded: &ValidatedConfiguration,
    status: &mut Value,
) {
    let configured = configured(loaded);
    let result = status
        .get("run_id")
        .and_then(Value::as_str)
        .zip(status.get("attempt_id").and_then(Value::as_str))
        .and_then(|(run_id, attempt_id)| {
            runnel_core::quality::QualityRecord::read(
                control,
                &loaded.connection_id,
                run_id,
                attempt_id,
                std::time::Duration::from_secs(10),
            )
        });
    if configured
        .as_object()
        .is_some_and(|checks| !checks.is_empty())
        || result.is_some()
    {
        status["quality"] = json!({"configured": configured, "result": result});
    }
}

/// The human lines of the `quality` block of a status.
pub(crate) fn status_lines(status: &Value) -> Vec<String> {
    let Some(quality) = status.get("quality") else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    if let Some(configured) = quality["configured"].as_object() {
        for (stream, checks) in configured {
            lines.push(format!(
                "Quality checks configured for {}: {}",
                runnel_core::commit::stream_label(stream),
                checks
            ));
        }
    }
    if let Ok(record) =
        serde_json::from_value::<runnel_core::quality::QualityRecord>(quality["result"].clone())
    {
        lines.push(format!(
            "Quality result ({}): {} passed, {} warned, {} failed",
            record.outcome,
            count(&record.report, CheckStatus::Pass),
            count(&record.report, CheckStatus::Warn),
            count(&record.report, CheckStatus::Fail),
        ));
        for result in record.report.problems() {
            lines.push(format!(
                "  {} {} (unit {}): {} {}",
                runnel_core::commit::stream_label(&result.stream),
                result.check,
                result.unit,
                match result.status {
                    CheckStatus::Warn => "warning",
                    _ => "failure",
                },
                result.observed,
            ));
        }
    }
    lines
}

fn count(report: &QualityReport, status: CheckStatus) -> usize {
    report
        .results
        .iter()
        .filter(|result| result.status == status)
        .count()
}
