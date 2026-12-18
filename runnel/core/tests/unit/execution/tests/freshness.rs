use super::*;
use crate::commit::{
    CURSOR_STATE_SCHEMA_VERSION, CursorCheckpoint, CursorIdentity, CursorStateKind,
};

#[derive(Default)]
pub(super) struct Freshness(pub(super) Mutex<Vec<(String, String, Duration)>>);
impl FreshnessObserver for Freshness {
    fn freshness_lag(&self, pipeline_id: &str, stream: &str, lag: Duration) {
        self.0
            .lock()
            .unwrap()
            .push((pipeline_id.into(), stream.into(), lag));
    }
}

fn fixture(
    mode: &str,
    kind: CursorStateKind,
    value: Value,
) -> (
    ExecutionPlan,
    BTreeMap<usize, CursorCheckpoint>,
    Arc<Freshness>,
) {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor", "cursor_field":"date", "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01"
    });
    pipeline["streams"][0]["sync_mode"] = json!(mode);
    let mut plan = compile(&source, &pipeline).unwrap();
    let observer = Arc::new(Freshness::default());
    plan.set_freshness_observer(Some(observer.clone()));
    let checkpoint = CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        kind,
        identity: CursorIdentity {
            manifest_version: "test".into(),
            manifest_sha256: "test".into(),
            cursor_definition_sha256: "test".into(),
            cursor_meaning: None,
            accepts: None,
        },
        sync_mode: SyncMode::Incremental,
        value,
        previous: None,
    };
    (plan, BTreeMap::from([(0, checkpoint)]), observer)
}

#[test]
fn freshness_uses_injected_clock_and_datetime_cursor_format() {
    let (plan, checkpoints, observer) = fixture(
        "incremental",
        CursorStateKind::Datetime,
        json!("2026-09-26"),
    );
    plan.record_freshness("example-pipeline", &checkpoints, &Time::default());
    assert_eq!(
        *observer.0.lock().unwrap(),
        vec![(
            "example-pipeline".into(),
            "items".into(),
            Duration::from_secs(86400)
        )]
    );
}

#[test]
fn freshness_full_refresh_has_no_sample() {
    let (plan, checkpoints, observer) = fixture(
        "full_refresh",
        CursorStateKind::Datetime,
        json!("2026-09-26"),
    );
    plan.record_freshness("example-pipeline", &checkpoints, &Time::default());
    assert!(observer.0.lock().unwrap().is_empty());
}

#[test]
fn freshness_non_datetime_has_no_sample() {
    for kind in [CursorStateKind::Incrementing, CursorStateKind::SyncToken] {
        let (plan, checkpoints, observer) = fixture("incremental", kind, json!(123));
        plan.record_freshness("example-pipeline", &checkpoints, &Time::default());
        assert!(observer.0.lock().unwrap().is_empty());
    }
}

#[test]
fn freshness_uses_newest_partition_and_clamps_future_cursor() {
    let (plan, mut checkpoints, observer) = fixture(
        "incremental",
        CursorStateKind::Datetime,
        json!({"a":"2026-09-25", "b":"2026-09-26"}),
    );
    checkpoints.get_mut(&0).unwrap().schema_version =
        crate::commit::PARTITIONED_CURSOR_STATE_SCHEMA_VERSION;
    plan.record_freshness("example-pipeline", &checkpoints, &Time::default());
    assert_eq!(observer.0.lock().unwrap()[0].2, Duration::from_secs(86400));
    checkpoints.get_mut(&0).unwrap().value = json!({"a":"2026-09-28"});
    plan.record_freshness("example-pipeline", &checkpoints, &Time::default());
    assert_eq!(observer.0.lock().unwrap()[1].2, Duration::ZERO);
}
