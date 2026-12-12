use super::*;
use serde_json::json;

fn parse(block: Value) -> Result<Option<MaintenanceConfig>, Diagnostic> {
    parse_maintenance_config(&json!({ "maintenance": block }), 600)
}

#[test]
fn absent_block_is_off() {
    assert_eq!(parse_maintenance_config(&json!({}), 600).unwrap(), None);
}

#[test]
fn empty_block_takes_the_defaults() {
    let config = parse(json!({})).unwrap().unwrap();
    assert_eq!(config.interval, Duration::from_secs(3600));
    assert_eq!(config.time_budget, Duration::from_secs(300));
    assert_eq!(config.min_age, Duration::from_secs(1800));
}

#[test]
fn the_floor_follows_the_run_deadline_and_never_drops_below_thirty_minutes() {
    assert_eq!(min_age_floor(20), Duration::from_secs(1800));
    assert_eq!(min_age_floor(600), Duration::from_secs(1800));
    assert_eq!(min_age_floor(3600), Duration::from_secs(2 * (90 + 3600)));
    let connection = json!({"maintenance": {}, "limits": {"deadline_seconds": 3600}});
    let config = parse_maintenance_config(&connection, 3600)
        .unwrap()
        .unwrap();
    assert_eq!(config.min_age, Duration::from_secs(7380));
}

#[test]
fn disabled_block_is_off() {
    assert_eq!(parse(json!({"enabled": false})).unwrap(), None);
}

#[test]
fn disabled_block_still_rejects_an_invalid_budget() {
    let error = parse(json!({
        "enabled": false,
        "interval_seconds": 300,
        "time_budget_seconds": 300
    }))
    .unwrap_err();
    assert_eq!(error.code, INVALID_MAINTENANCE_CODE);
    assert_eq!(
        error.message,
        "maintenance.time_budget_seconds must be shorter than maintenance.interval_seconds."
    );
}

#[test]
fn values_outside_their_ranges_are_refused() {
    for block in [
        json!({"interval_seconds": 299}),
        json!({"interval_seconds": 86401}),
        json!({"interval_seconds": "3600"}),
        json!({"time_budget_seconds": 9}),
        json!({"time_budget_seconds": 3601}),
        json!({"interval_seconds": 300, "time_budget_seconds": 300}),
        json!({"min_age_seconds": 1799}),
        json!({"enabled": "yes"}),
        json!({"unknown": 1}),
    ] {
        let error = parse(block.clone()).unwrap_err();
        assert_eq!(error.code, INVALID_MAINTENANCE_CODE, "{block}");
    }
    assert!(parse(json!(true)).is_err());
}

#[test]
fn min_age_below_the_floor_of_a_long_deadline_is_refused() {
    let connection = json!({"maintenance": {"min_age_seconds": 3600}});
    assert!(parse_maintenance_config(&connection, 3600).is_err());
    assert!(parse_maintenance_config(&connection, 600).is_ok());
}
