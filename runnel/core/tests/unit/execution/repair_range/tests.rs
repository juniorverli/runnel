//! A repair resolves offline: the range, its windows and every refusal before the first request.
//! `resolve_repair` takes no HTTP port and no store, so a refusal makes no request and writes
//! nothing by construction; the tests assert the code and the pointer left as it was.
use super::super::compile::compile_with_mapper;
use super::super::tests::documents;
use super::super::{Compression, DestinationConfig, DestinationFormat};
use super::*;
use crate::commit::{
    CURSOR_STATE_SCHEMA_VERSION, CursorCheckpoint, CursorStateKind, RepairCounts, RepairEntry,
    Repairs, SourceSyncMode, StreamView, repair_id, stream_key,
};
use serde_json::json;

fn at(text: &str) -> DateTime<Utc> {
    parse_instant(text).unwrap()
}

fn cursor(format: &str, step: &str, granularity: &str) -> Value {
    json!({
        "type":"DatetimeCursor",
        "cursor_field":"date",
        "datetime_format":format,
        "start_datetime":"2026-01-01",
        "end_datetime":"{{ today_utc() }}",
        "step":step,
        "cursor_granularity":granularity,
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    })
}

fn day_cursor() -> Value {
    cursor("%Y-%m-%d", "P4D", "P1D")
}

fn hour_cursor() -> Value {
    cursor("%Y-%m-%dT%H:%M:%SZ", "P1D", "PT1S")
}

fn with_cursor(cursor: Value) -> (Value, Value) {
    let (mut source, mut pipeline) = documents();
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["cursor_sync"] = cursor;
    source["streams"][0]["primary_key"] = json!("id");
    (source, pipeline)
}

fn destination(format: DestinationFormat, write_mode: WriteMode) -> DestinationConfig {
    DestinationConfig {
        date_partitioning: None,
        bucket: "bucket".into(),
        prefix: "data".into(),
        format,
        write_mode,
        schema: json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        stream_schemas: Default::default(),
        stream_overrides: Default::default(),
        stream_dirs: Default::default(),
        compact_every_runs: 1,
        incremental_merge: false,
        compression: Compression::Default,
        reject_empty_overwrite: false,
    }
}

fn plan_for(source: &Value, pipeline: &Value, destination: DestinationConfig) -> ExecutionPlan {
    let mapper = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        match destination.format {
            DestinationFormat::Avro => "avro",
            DestinationFormat::Parquet => "parquet",
            DestinationFormat::Csv => "csv",
            DestinationFormat::Orc => "orc",
            DestinationFormat::Jsonl => "jsonl",
        },
    )
    .unwrap();
    let mut plan = compile_with_mapper(source, pipeline, Some(mapper), Some(destination)).unwrap();
    plan.set_cursor_identity(CursorIdentity {
        manifest_version: "0.1.0".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
    });
    plan
}

fn plan(cursor: Value) -> ExecutionPlan {
    let (source, pipeline) = with_cursor(cursor);
    plan_for(
        &source,
        &pipeline,
        destination(DestinationFormat::Parquet, WriteMode::Append),
    )
}

fn pointer(plan: &ExecutionPlan, live: &str) -> CommitPointer {
    pointer_named(plan, "items", json!(live))
}

/// The pointer a live run of the stream `name` left: its cursor state is `value` (a text for one
/// cursor, an object keyed by partition digest for a cursor kept per partition).
fn pointer_named(plan: &ExecutionPlan, name: &str, value: Value) -> CommitPointer {
    let key = stream_key(None, name);
    let mut pointer = CommitPointer::empty();
    pointer.cursor_states.insert(
        key.clone(),
        CursorCheckpoint {
            schema_version: CURSOR_STATE_SCHEMA_VERSION,
            kind: CursorStateKind::Datetime,
            identity: plan.cursor_identity_of(0).unwrap().clone(),
            sync_mode: SourceSyncMode::Incremental,
            value,
            boundary_records: Default::default(),
            http_validators: None,
            previous: None,
        },
    );
    pointer.streams.insert(
        key,
        StreamView {
            identity: plan.output_identity_of(0).unwrap().clone(),
            objects: vec![],
            segments: vec![],
            identity_reset: false,
            previous_identities: vec![],
        },
    );
    pointer
}

fn request<'a>(from: &'a str, to: &'a str, step: &'a str) -> RepairRequest<'a> {
    RepairRequest {
        pipeline_id: "conn",
        stream: "items",
        from,
        to,
        step,
        dedup: RepairDedup::Replace,
        allow_before_start_date: false,
        destination_supported: true,
        now: at("2026-06-01"),
    }
}

fn day_plan_and_pointer() -> (ExecutionPlan, CommitPointer) {
    let plan = plan(day_cursor());
    let pointer = pointer(&plan, "2026-05-01");
    (plan, pointer)
}

fn code_of(result: Refusal<RepairResolution>) -> RepairRefusalCode {
    result.err().expect("the repair is refused").code
}

fn entry_of(resolution: &RepairResolution, sequence: u64) -> RepairEntry {
    RepairEntry {
        schema_version: crate::commit::REPAIR_ENTRY_SCHEMA_VERSION,
        id: repair_id(sequence),
        key: resolution.key.clone(),
        stream: resolution.stream.clone(),
        from: resolution.from,
        to: resolution.to,
        dedup: resolution.dedup,
        cursor_identity: resolution.cursor_identity.clone(),
        output_identity: resolution.output_identity.clone(),
        live_cursor_at_creation: resolution.live_cursor_text.clone(),
        status: RepairStatus::Open,
        done_through: resolution.from,
        windows_committed: 0,
        last_step: resolution.step.clone(),
        counts: RepairCounts::default(),
        runs: 1,
        created_at: at("2026-05-02T00:00:00Z"),
        updated_at: at("2026-05-02T00:00:00Z"),
        completed_at: None,
    }
}

fn with_entries(mut pointer: CommitPointer, entries: Vec<RepairEntry>) -> CommitPointer {
    let next_sequence = entries.len() as u64 + 1;
    pointer.repairs = Some(Repairs {
        next_sequence,
        entries: entries
            .into_iter()
            .map(|entry| (entry.id.clone(), entry))
            .collect(),
    });
    pointer
}

#[test]
fn instants_are_rfc_3339_or_a_date_at_midnight_utc() {
    assert_eq!(
        parse_instant("2026-03-01"),
        parse_instant("2026-03-01T00:00:00Z")
    );
    assert_eq!(
        parse_instant("2026-03-01T02:00:00+02:00"),
        parse_instant("2026-03-01T00:00:00Z")
    );
    for text in [
        "",
        "yesterday",
        "2026-13-01",
        "2026-03-01T25:00:00Z",
        "03/01/2026",
    ] {
        assert_eq!(parse_instant(text), None, "{text}");
    }
}

#[test]
fn a_range_that_does_not_parse_or_does_not_run_forward_is_invalid() {
    let (plan, pointer) = day_plan_and_pointer();
    for (from, to) in [
        ("yesterday", "2026-03-04"),
        ("2026-03-01", "soon"),
        ("2026-03-04", "2026-03-04"),
        ("2026-03-05", "2026-03-04"),
    ] {
        let refusal = plan
            .resolve_repair(&request(from, to, "P1D"), Some(&pointer))
            .err()
            .unwrap();
        assert_eq!(
            refusal.code,
            RepairRefusalCode::WindowInvalid,
            "{from} {to}"
        );
        assert!(refusal.to_string().starts_with("RNL-REPAIR-WINDOW-INVALID"));
    }
}

#[test]
fn windows_are_half_open_and_the_last_one_is_partial() {
    let (plan, pointer) = day_plan_and_pointer();
    let resolved = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P2D"), Some(&pointer))
        .unwrap();
    assert_eq!(resolved.disposition, RepairDisposition::New);
    let windows = resolved.windows_from(resolved.from).unwrap();
    let shown: Vec<_> = windows
        .iter()
        .map(|w| {
            (
                w.begin,
                w.end,
                w.request_start.as_str(),
                w.request_end.as_str(),
            )
        })
        .collect();
    assert_eq!(
        shown,
        [
            (
                at("2026-03-01"),
                at("2026-03-03"),
                "2026-03-01",
                "2026-03-02"
            ),
            (
                at("2026-03-03"),
                at("2026-03-04"),
                "2026-03-03",
                "2026-03-03"
            ),
        ]
    );
    // No instant is requested twice: each window ends one granularity before the next begins.
    assert_eq!(windows[0].end, windows[1].begin);
    assert_eq!(resolved.window_from(at("2026-03-04")).unwrap(), None);
}

#[test]
fn an_hourly_cursor_cuts_windows_one_second_short_of_the_next() {
    let plan = plan(hour_cursor());
    let pointer = pointer(&plan, "2026-05-01T00:00:00Z");
    let resolved = plan
        .resolve_repair(
            &request("2026-03-01T00:00:00Z", "2026-03-01T12:00:00Z", "PT6H"),
            Some(&pointer),
        )
        .unwrap();
    let windows = resolved.windows_from(resolved.from).unwrap();
    let shown: Vec<_> = windows
        .iter()
        .map(|w| (w.request_start.as_str(), w.request_end.as_str()))
        .collect();
    assert_eq!(
        shown,
        [
            ("2026-03-01T00:00:00Z", "2026-03-01T05:59:59Z"),
            ("2026-03-01T06:00:00Z", "2026-03-01T11:59:59Z"),
        ]
    );
}

#[test]
fn a_range_the_format_cannot_write_is_refused_naming_the_nearest_exact_instants() {
    let (plan, pointer) = day_plan_and_pointer();
    let refusal = plan
        .resolve_repair(
            &request("2026-03-01T12:00:00Z", "2026-03-04", "P1D"),
            Some(&pointer),
        )
        .err()
        .unwrap();
    assert_eq!(refusal.code, RepairRefusalCode::WindowUnaligned);
    assert!(
        refusal.detail.contains("2026-03-01T00:00:00Z")
            && refusal.detail.contains("2026-03-02T00:00:00Z"),
        "{refusal}"
    );
    let refusal = plan
        .resolve_repair(
            &request("2026-03-01", "2026-03-04T06:00:00Z", "P1D"),
            Some(&pointer),
        )
        .err()
        .unwrap();
    assert_eq!(refusal.code, RepairRefusalCode::WindowUnaligned);
    assert!(refusal.detail.starts_with("--to"), "{refusal}");
}

#[test]
fn a_step_longer_than_the_manifests_is_refused_and_a_shorter_one_accepted() {
    let (plan, pointer) = day_plan_and_pointer();
    let resolve =
        |step| plan.resolve_repair(&request("2026-03-01", "2026-03-09", step), Some(&pointer));
    // The manifest steps by four days.
    for step in ["P4D", "P2D", "P1D"] {
        assert!(resolve(step).is_ok(), "{step}");
    }
    for step in ["P5D", "P1M", "P1W"] {
        assert_eq!(
            code_of(resolve(step)),
            RepairRefusalCode::StepInvalid,
            "{step}"
        );
    }
    // Not a duration, zero, negative, a fraction of the granularity, months beside days.
    for step in ["", "four days", "P0D", "PT0S", "-P1D", "PT12H", "P1M1D"] {
        assert_eq!(
            code_of(resolve(step)),
            RepairRefusalCode::StepInvalid,
            "{step}"
        );
    }
}

#[test]
fn without_a_manifest_step_any_whole_step_is_accepted() {
    let mut open = day_cursor();
    open.as_object_mut().unwrap().remove("step");
    open.as_object_mut().unwrap().remove("cursor_granularity");
    let plan = plan(open);
    let pointer = pointer(&plan, "2026-05-01");
    // The granularity is the default second, so a day is a whole number of it.
    let resolved = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    assert_eq!(resolved.windows_from(resolved.from).unwrap().len(), 3);
    // A boundary the date format cannot write is refused as a step, not as a range.
    let refusal = plan
        .resolve_repair(
            &request("2026-03-01", "2026-03-04", "PT12H"),
            Some(&pointer),
        )
        .err()
        .unwrap();
    assert_eq!(refusal.code, RepairRefusalCode::StepInvalid);
    assert!(refusal.detail.contains("cannot write exactly"), "{refusal}");
}

#[test]
fn a_range_of_too_many_windows_is_refused() {
    let plan = plan(hour_cursor());
    let pointer = pointer(&plan, "2026-05-01T00:00:00Z");
    let mut manifest = hour_cursor();
    manifest["step"] = json!("PT1S");
    let plan_short = self::plan(manifest);
    let refusal = plan_short
        .resolve_repair(
            &request("2026-03-01T00:00:00Z", "2026-03-03T00:00:00Z", "PT1S"),
            Some(&self::pointer(&plan_short, "2026-05-01T00:00:00Z")),
        )
        .err()
        .unwrap();
    assert_eq!(refusal.code, RepairRefusalCode::StepInvalid);
    assert!(
        refusal.detail.contains("more than 100000 windows"),
        "{refusal}"
    );
    // The same range in minutes fits.
    assert!(
        plan.resolve_repair(
            &request("2026-03-01T00:00:00Z", "2026-03-03T00:00:00Z", "PT1H"),
            Some(&pointer)
        )
        .is_ok()
    );
}

#[test]
fn a_changed_step_continues_the_same_repair_at_its_last_boundary() {
    let (plan, pointer) = day_plan_and_pointer();
    let first = plan
        .resolve_repair(&request("2026-03-01", "2026-03-09", "P2D"), Some(&pointer))
        .unwrap();
    let mut entry = entry_of(&first, 1);
    entry.done_through = at("2026-03-03");
    entry.windows_committed = 1;
    let pointer = with_entries(pointer, vec![entry]);
    let again = plan
        .resolve_repair(&request("2026-03-01", "2026-03-09", "P1D"), Some(&pointer))
        .unwrap();
    assert_eq!(again.key, first.key, "the step is not part of the key");
    let RepairDisposition::Continue { id, done_through } = &again.disposition else {
        panic!("{:?}", again.disposition)
    };
    assert_eq!((id.as_str(), *done_through), ("r1", at("2026-03-03")));
    let windows = again.windows_from(*done_through).unwrap();
    assert_eq!(windows.len(), 6);
    assert_eq!(windows[0].request_start, "2026-03-03");
    assert_eq!(windows[5].end, at("2026-03-09"));
}

#[test]
fn the_key_changes_with_the_range_the_dedup_and_the_identities() {
    let (plan, pointer) = day_plan_and_pointer();
    let key = |from, to, dedup| {
        let mut asked = request(from, to, "P1D");
        asked.dedup = dedup;
        plan.resolve_repair(&asked, Some(&pointer)).unwrap().key
    };
    let base = key("2026-03-01", "2026-03-04", RepairDedup::Replace);
    assert_eq!(
        base,
        key("2026-03-01", "2026-03-04T00:00:00Z", RepairDedup::Replace)
    );
    assert_ne!(base, key("2026-03-02", "2026-03-04", RepairDedup::Replace));
    assert_ne!(base, key("2026-03-01", "2026-03-05", RepairDedup::Replace));
    assert_ne!(
        base,
        key("2026-03-01", "2026-03-04", RepairDedup::SkipExisting)
    );
}

#[test]
fn a_complete_repair_answers_complete_whatever_the_cursor_has_done_since() {
    let (plan, pointer) = day_plan_and_pointer();
    let first = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    let mut entry = entry_of(&first, 1);
    entry.status = RepairStatus::Complete;
    entry.done_through = entry.to;
    entry.windows_committed = 3;
    entry.completed_at = Some(at("2026-05-03T00:00:00Z"));
    let mut pointer = with_entries(pointer, vec![entry]);
    let done = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    assert_eq!(
        done.disposition,
        RepairDisposition::Complete { id: "r1".into() }
    );
    // A state reset removed the live cursor: the answer stays.
    pointer.cursor_states.clear();
    let done = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    assert_eq!(
        done.disposition,
        RepairDisposition::Complete { id: "r1".into() }
    );
}

#[test]
fn records_are_placed_against_the_half_open_range() {
    let (plan, pointer) = day_plan_and_pointer();
    let resolved = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    let place = |date: &str| resolved.locate(&json!(date));
    assert_eq!(place("2026-02-28"), Some(RangePosition::Before));
    assert_eq!(place("2026-03-01"), Some(RangePosition::Inside));
    assert_eq!(place("2026-03-03"), Some(RangePosition::Inside));
    assert_eq!(place("2026-03-04"), Some(RangePosition::After));
    assert_eq!(place("not a date"), None);
    assert_eq!(resolved.locate(&Value::Null), None);
}

#[test]
fn a_client_side_incremental_stream_that_sends_both_bounds_is_allowed() {
    let mut client_side = day_cursor();
    client_side["is_client_side_incremental"] = json!(true);
    let plan = plan(client_side);
    let pointer = pointer(&plan, "2026-05-01");
    assert!(
        plan.resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
            .is_ok()
    );
}

#[test]
fn the_start_date_and_the_live_cursor_come_from_the_configuration_and_the_pointer() {
    let (plan, pointer) = day_plan_and_pointer();
    let resolved = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    assert_eq!(resolved.start_date, at("2026-01-01"));
    assert_eq!(resolved.live_cursor, at("2026-05-01"));
    assert_eq!(resolved.live_cursor_text, "2026-05-01");
    assert_eq!(resolved.stream, stream_key(None, "items"));
    assert_eq!(resolved.stream_index, 0);
}

#[test]
fn an_append_deduped_stream_resolves_with_the_merge_rule_and_keeps_its_write_mode() {
    let (source, pipeline) = with_cursor(day_cursor());
    let plan = plan_for(
        &source,
        &pipeline,
        destination(DestinationFormat::Parquet, WriteMode::AppendDeduped),
    );
    let pointer = pointer(&plan, "2026-05-01");
    let mut asked = request("2026-03-01", "2026-03-04", "P1D");
    asked.dedup = RepairDedup::Merge;
    let resolved = plan.resolve_repair(&asked, Some(&pointer)).unwrap();
    assert_eq!(resolved.write_mode, WriteMode::AppendDeduped);
    assert_eq!(resolved.dedup, RepairDedup::Merge);
    assert_eq!(resolved.live_cursor, at("2026-05-01"));
    let appended = day_plan_and_pointer();
    let resolved = appended
        .0
        .resolve_repair(
            &request("2026-03-01", "2026-03-04", "P1D"),
            Some(&appended.1),
        )
        .unwrap();
    assert_eq!(resolved.write_mode, WriteMode::Append);
}

#[test]
fn the_reads_of_a_partition_end_one_granularity_after_its_cursor_or_at_the_ranges_end() {
    let (plan, pointer) = day_plan_and_pointer();
    let resolved = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    // The rows dated at the cursor are read again, so a window that replaces its period replaces
    // them with the rest.
    assert_eq!(resolved.read_limit(at("2026-03-02")), at("2026-03-03"));
    assert_eq!(resolved.read_limit(at("2026-03-03")), at("2026-03-04"));
    assert_eq!(resolved.read_limit(at("2026-03-04")), at("2026-03-04"));
    assert_eq!(resolved.read_limit(at("2026-05-01")), at("2026-03-04"));
    let hourly = plan_with_hour_cursor();
    let resolved = hourly
        .resolve_repair(
            &request("2026-03-01", "2026-03-04", "P1D"),
            Some(&pointer_of_hour(&hourly)),
        )
        .unwrap();
    assert_eq!(
        resolved.read_limit(at("2026-03-02T10:00:05Z")),
        at("2026-03-02T10:00:06Z")
    );
}

fn plan_with_hour_cursor() -> ExecutionPlan {
    plan(hour_cursor())
}

fn pointer_of_hour(plan: &ExecutionPlan) -> CommitPointer {
    pointer(plan, "2026-05-01T00:00:00Z")
}

fn tenant_digest(tenant: &str) -> String {
    super::super::cursor::partition_state_key(json!({"tenant":tenant}).as_object().unwrap())
        .unwrap()
}

fn partitioned_source(global: bool) -> (Value, Value) {
    let (mut source, pipeline) = with_cursor(day_cursor());
    source["streams"][0]["reader"]["partition_by"] = json!({
        "type":"ListPartitions","values":["a","b"],"cursor_field":"tenant",
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"tenant"}
    });
    if global {
        source["streams"][0]["cursor_sync"]["global_substream_cursor"] = json!(true);
    }
    (source, pipeline)
}

fn plan_of(source: &Value, pipeline: &Value) -> ExecutionPlan {
    plan_for(
        source,
        pipeline,
        destination(DestinationFormat::Parquet, WriteMode::Append),
    )
}

#[test]
fn a_stream_with_a_cursor_per_partition_resolves_against_the_greatest_of_them() {
    let (source, pipeline) = partitioned_source(false);
    let plan = plan_of(&source, &pipeline);
    let state = json!({
        tenant_digest("a"): "2026-05-01",
        tenant_digest("b"): "2026-04-01",
        // A key that is no partition's digest is not a cursor.
        "not-a-partition": "2027-01-01",
    });
    let pointer = pointer_named(&plan, "items", state);
    let resolved = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    assert!(resolved.partitioned);
    assert!(!resolved.whole_range);
    assert_eq!(resolved.live_cursor, at("2026-05-01"));
    // The claim carries a digest of the whole map, not one partition's value.
    assert_eq!(resolved.live_cursor_text.len(), 64);
    let ahead = plan
        .resolve_repair(&request("2026-04-01", "2026-05-02", "P1D"), Some(&pointer))
        .err()
        .expect("--to is after every partition's cursor");
    assert_eq!(ahead.code, RepairRefusalCode::ToAheadOfCursor);
    assert!(ahead.detail.contains("the greatest of the partitions"));
}

#[test]
fn a_stream_with_a_cursor_per_partition_and_no_value_that_reads_has_no_live_cursor() {
    let (source, pipeline) = partitioned_source(false);
    let plan = plan_of(&source, &pipeline);
    for state in [
        json!("2026-05-01"),
        json!({"not-a-partition": "2026-05-01"}),
    ] {
        let pointer = pointer_named(&plan, "items", state);
        let refused = plan
            .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
            .err()
            .unwrap();
        assert_eq!(refused.code, RepairRefusalCode::NoLiveCursor);
    }
}

#[test]
fn a_stream_with_one_cursor_for_every_partition_resolves_like_a_plain_stream() {
    let (source, pipeline) = partitioned_source(true);
    let plan = plan_of(&source, &pipeline);
    let pointer = pointer_named(&plan, "items", json!("2026-05-01"));
    let resolved = plan
        .resolve_repair(&request("2026-03-01", "2026-03-04", "P1D"), Some(&pointer))
        .unwrap();
    // Partitioned for the runner (it reads each partition), one cursor for the claim.
    assert!(resolved.partitioned);
    assert_eq!(resolved.live_cursor, at("2026-05-01"));
    assert_eq!(resolved.live_cursor_text, "2026-05-01");
}

fn async_source(body: Value) -> (Value, Value) {
    let (mut source, mut pipeline) = super::super::tests::async_documents();
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["cursor_sync"] = day_cursor();
    source["streams"][0]["primary_key"] = json!("id");
    source["streams"][0]["reader"]["creation_request"]["request_body_json"] = body;
    (source, pipeline)
}

fn async_request() -> RepairRequest<'static> {
    let mut asked = day_request();
    asked.stream = "exports";
    asked
}

#[test]
fn an_asynchronous_job_stream_whose_creation_request_sends_the_window_resolves() {
    let (source, pipeline) = async_source(json!({
        "since":"{{ stream_interval.start_time }}","until":"{{ stream_interval.end_time }}"
    }));
    let plan = plan_of(&source, &pipeline);
    let pointer = pointer_named(&plan, "exports", json!("2026-05-01"));
    let resolved = plan
        .resolve_repair(&async_request(), Some(&pointer))
        .unwrap();
    assert!(!resolved.partitioned && !resolved.whole_range);
    assert_eq!(resolved.live_cursor, at("2026-05-01"));
}

#[test]
fn an_asynchronous_job_stream_whose_creation_request_sends_no_window_is_refused() {
    // The cursor's own window options belong to no request of the job: the body decides.
    let (source, pipeline) = async_source(json!({"kind":"daily"}));
    let plan = plan_of(&source, &pipeline);
    let pointer = pointer_named(&plan, "exports", json!("2026-05-01"));
    let refused = plan
        .resolve_repair(&async_request(), Some(&pointer))
        .err()
        .unwrap();
    assert_eq!(refused.code, RepairRefusalCode::NoEndBound);
    let (source, pipeline) = async_source(json!({"until":"{{ stream_interval.end_time }}"}));
    let plan = plan_of(&source, &pipeline);
    let pointer = pointer_named(&plan, "exports", json!("2026-05-01"));
    let refused = plan
        .resolve_repair(&async_request(), Some(&pointer))
        .err()
        .unwrap();
    assert_eq!(refused.code, RepairRefusalCode::NoStartBound);
}

#[test]
fn a_stream_with_no_window_bounds_is_read_whole_only_when_the_flag_says_so() {
    let mut open = day_cursor();
    let fields = open.as_object_mut().unwrap();
    fields.remove("start_time_option");
    fields.remove("end_time_option");
    let plan = plan(open);
    let pointer = pointer(&plan, "2026-05-01");
    let asked = request("2026-03-01", "2026-03-04", "P1D");
    let refused = plan.resolve_repair(&asked, Some(&pointer)).err().unwrap();
    assert_eq!(refused.code, RepairRefusalCode::NoEndBound);
    assert!(refused.detail.contains("--client-side-range"));
    let resolved = plan
        .resolve_repair_with(
            &asked,
            Some(&pointer),
            RepairOptions {
                client_side_range: true,
            },
        )
        .unwrap();
    assert!(resolved.whole_range);
    // One window for the whole range, whatever the step asked for.
    let windows = resolved.windows_from(resolved.from).unwrap();
    assert_eq!(windows.len(), 1);
    assert_eq!(
        (windows[0].begin, windows[0].end),
        (resolved.from, resolved.to)
    );
}

/// One row of design D and E, or of the pointer rules: what the repair is asked of and the code it is
/// refused with. Each row is checked before any request: the resolver has no port to send one.
struct Row {
    name: &'static str,
    code: RepairRefusalCode,
    build: fn() -> (ExecutionPlan, CommitPointer, RepairRequest<'static>),
}

fn day_request() -> RepairRequest<'static> {
    request("2026-03-01", "2026-03-04", "P1D")
}

fn built(source: Value, pipeline: Value, live: Option<&str>) -> (ExecutionPlan, CommitPointer) {
    let plan = plan_for(
        &source,
        &pipeline,
        destination(DestinationFormat::Parquet, WriteMode::Append),
    );
    let mut pointer = pointer(&plan, live.unwrap_or("2026-05-01"));
    if live.is_none() {
        pointer.cursor_states.clear();
    }
    (plan, pointer)
}

fn rows() -> Vec<Row> {
    use RepairRefusalCode as Code;
    vec![
        Row {
            name: "a stream the pipeline does not select",
            code: Code::StreamNotSelected,
            build: || {
                let (plan, pointer) = day_plan_and_pointer();
                let mut asked = day_request();
                asked.stream = "other";
                (plan, pointer, asked)
            },
        },
        Row {
            name: "a full refresh stream",
            code: Code::CursorUnsupported,
            build: || {
                let (source, mut pipeline) = with_cursor(day_cursor());
                pipeline["streams"][0]["sync_mode"] = json!("full_refresh");
                let (plan, pointer) = built(source, pipeline, Some("2026-05-01"));
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "a stream without a cursor",
            code: Code::CursorUnsupported,
            build: || {
                let (mut source, pipeline) = with_cursor(day_cursor());
                source["streams"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("cursor_sync");
                let (plan, pointer) = built(source, pipeline, Some("2026-05-01"));
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "a start bound only",
            code: Code::NoEndBound,
            build: || {
                let mut start_only = day_cursor();
                start_only
                    .as_object_mut()
                    .unwrap()
                    .remove("end_time_option");
                let (source, pipeline) = with_cursor(start_only);
                let (plan, pointer) = built(source, pipeline, Some("2026-05-01"));
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "an end bound only",
            code: Code::NoStartBound,
            build: || {
                let mut end_only = day_cursor();
                end_only
                    .as_object_mut()
                    .unwrap()
                    .remove("start_time_option");
                let (source, pipeline) = with_cursor(end_only);
                let (plan, pointer) = built(source, pipeline, Some("2026-05-01"));
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "a request that reads the configuration key the cursor's start reads",
            code: Code::BoundFromConfig,
            build: || {
                let mut configured = day_cursor();
                configured["start_datetime"] = json!("{{ config['start_date'] }}");
                let (mut source, mut pipeline) = with_cursor(configured);
                pipeline["config"] = json!({"start_date":"2026-01-01"});
                source["streams"][0]["reader"]["request"]["request_parameters"] =
                    json!({"since":"{{ config['start_date'] }}"});
                let (plan, pointer) = built(source, pipeline, Some("2026-05-01"));
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "overwrite",
            code: Code::WriteModeUnsupported,
            build: || {
                let (source, pipeline) = with_cursor(day_cursor());
                let plan = plan_for(
                    &source,
                    &pipeline,
                    destination(DestinationFormat::Parquet, WriteMode::Overwrite),
                );
                let pointer = pointer(&plan, "2026-05-01");
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "overwrite_deduped",
            code: Code::WriteModeUnsupported,
            build: || {
                let (source, pipeline) = with_cursor(day_cursor());
                let plan = plan_for(
                    &source,
                    &pipeline,
                    destination(DestinationFormat::Parquet, WriteMode::OverwriteDeduped),
                );
                let pointer = pointer(&plan, "2026-05-01");
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "append with no --dedup value",
            code: Code::DedupRequired,
            build: || {
                let (plan, pointer) = day_plan_and_pointer();
                let mut asked = day_request();
                asked.dedup = RepairDedup::Merge;
                (plan, pointer, asked)
            },
        },
        Row {
            name: "append_deduped with replace",
            code: Code::DedupNotApplicable,
            build: || {
                let (source, pipeline) = with_cursor(day_cursor());
                let plan = plan_for(
                    &source,
                    &pipeline,
                    destination(DestinationFormat::Parquet, WriteMode::AppendDeduped),
                );
                let pointer = pointer(&plan, "2026-05-01");
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "append_deduped with skip_existing",
            code: Code::DedupNotApplicable,
            build: || {
                let (source, pipeline) = with_cursor(day_cursor());
                let plan = plan_for(
                    &source,
                    &pipeline,
                    destination(DestinationFormat::Parquet, WriteMode::AppendDeduped),
                );
                let pointer = pointer(&plan, "2026-05-01");
                let mut asked = day_request();
                asked.dedup = RepairDedup::SkipExisting;
                (plan, pointer, asked)
            },
        },
        Row {
            name: "append_deduped without a primary key",
            code: Code::DedupRequiresKey,
            build: || {
                let (mut source, pipeline) = with_cursor(day_cursor());
                source["streams"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("primary_key");
                let plan = plan_for(
                    &source,
                    &pipeline,
                    destination(DestinationFormat::Parquet, WriteMode::AppendDeduped),
                );
                let pointer = pointer(&plan, "2026-05-01");
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "a destination that cannot take part",
            code: Code::DestinationUnsupported,
            build: || {
                let (plan, pointer) = day_plan_and_pointer();
                let mut asked = day_request();
                asked.destination_supported = false;
                (plan, pointer, asked)
            },
        },
        Row {
            name: "skip_existing without a primary key",
            code: Code::DedupRequiresKey,
            build: || {
                let (mut source, pipeline) = with_cursor(day_cursor());
                source["streams"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("primary_key");
                let (plan, pointer) = built(source, pipeline, Some("2026-05-01"));
                let mut asked = day_request();
                asked.dedup = RepairDedup::SkipExisting;
                (plan, pointer, asked)
            },
        },
        Row {
            name: "when_changed on Avro output",
            code: Code::DedupFormatUnsupported,
            build: || {
                let (source, pipeline) = with_cursor(day_cursor());
                let plan = plan_for(
                    &source,
                    &pipeline,
                    destination(DestinationFormat::Avro, WriteMode::Append),
                );
                let pointer = pointer(&plan, "2026-05-01");
                let mut asked = day_request();
                asked.dedup = RepairDedup::WhenChanged;
                (plan, pointer, asked)
            },
        },
        Row {
            name: "a range before the start date",
            code: Code::BeforeStartDate,
            build: || {
                let (plan, pointer) = day_plan_and_pointer();
                (plan, pointer, request("2025-12-30", "2026-03-04", "P1D"))
            },
        },
        Row {
            name: "a stream with no committed cursor",
            code: Code::NoLiveCursor,
            build: || {
                let (source, pipeline) = with_cursor(day_cursor());
                let (plan, pointer) = built(source, pipeline, None);
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "a range after the live cursor",
            code: Code::ToAheadOfCursor,
            build: || {
                let (plan, pointer) = day_plan_and_pointer();
                (plan, pointer, request("2026-04-30", "2026-05-03", "P1D"))
            },
        },
        Row {
            name: "documents that give another output identity",
            code: Code::IdentityMismatch,
            build: || {
                let (plan, mut pointer) = day_plan_and_pointer();
                pointer
                    .streams
                    .get_mut(&stream_key(None, "items"))
                    .unwrap()
                    .identity
                    .schema = "another-schema".into();
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "documents that give another cursor identity",
            code: Code::IdentityMismatch,
            build: || {
                let (plan, mut pointer) = day_plan_and_pointer();
                pointer
                    .cursor_states
                    .get_mut(&stream_key(None, "items"))
                    .unwrap()
                    .identity
                    .cursor_definition_sha256 = "c".repeat(64);
                (plan, pointer, day_request())
            },
        },
        Row {
            name: "a range that overlaps an open repair",
            code: Code::Overlap,
            build: || {
                let (plan, pointer) = day_plan_and_pointer();
                let other = plan
                    .resolve_repair(&request("2026-03-02", "2026-03-06", "P1D"), Some(&pointer))
                    .unwrap();
                let pointer = with_entries(pointer, vec![entry_of(&other, 1)]);
                (plan, pointer, day_request())
            },
        },
    ]
}

#[test]
fn every_refusal_of_the_user_page_has_its_code_and_leaves_the_pointer_unchanged() {
    for row in rows() {
        let (plan, pointer, asked) = (row.build)();
        let before = serde_json::to_vec(&pointer).unwrap();
        let refusal = plan
            .resolve_repair(&asked, Some(&pointer))
            .err()
            .unwrap_or_else(|| panic!("{} is allowed", row.name));
        assert_eq!(refusal.code, row.code, "{}: {refusal}", row.name);
        assert!(
            refusal.to_string().starts_with(row.code.code()),
            "{}: {refusal}",
            row.name
        );
        assert_eq!(
            serde_json::to_vec(&pointer).unwrap(),
            before,
            "{}",
            row.name
        );
    }
}

#[test]
fn a_pointer_that_does_not_exist_yet_has_no_live_cursor() {
    let (plan, _) = day_plan_and_pointer();
    let refusal = plan.resolve_repair(&day_request(), None).err().unwrap();
    assert_eq!(refusal.code, RepairRefusalCode::NoLiveCursor);
}

#[test]
fn touching_ranges_and_other_streams_do_not_overlap() {
    let (plan, pointer) = day_plan_and_pointer();
    let neighbour = plan
        .resolve_repair(&request("2026-03-04", "2026-03-06", "P1D"), Some(&pointer))
        .unwrap();
    let mut elsewhere = entry_of(&neighbour, 2);
    elsewhere.stream = stream_key(None, "other");
    elsewhere.from = at("2026-03-01");
    elsewhere.to = at("2026-03-04");
    let pointer = with_entries(pointer, vec![entry_of(&neighbour, 1), elsewhere]);
    let resolved = plan.resolve_repair(&day_request(), Some(&pointer)).unwrap();
    assert_eq!(resolved.disposition, RepairDisposition::New);
}

#[test]
fn every_refusal_code_is_a_registered_diagnostic() {
    use RepairRefusalCode as Code;
    for code in [
        Code::WindowInvalid,
        Code::WindowUnaligned,
        Code::StepInvalid,
        Code::StreamNotSelected,
        Code::StreamUnsupported,
        Code::CursorUnsupported,
        Code::NoEndBound,
        Code::NoStartBound,
        Code::BoundFromConfig,
        Code::WriteModeUnsupported,
        Code::DestinationUnsupported,
        Code::DedupRequiresKey,
        Code::DedupNotApplicable,
        Code::DedupRequired,
        Code::DedupFormatUnsupported,
        Code::NoLiveCursor,
        Code::ToAheadOfCursor,
        Code::BeforeStartDate,
        Code::IdentityMismatch,
        Code::Overlap,
        Code::BoundUnrepresentable,
        Code::CursorFormatCoarser,
    ] {
        assert!(
            crate::diagnostic_registry::lookup(code.code()).is_some(),
            "{} is not registered",
            code.code()
        );
    }
}

#[test]
fn a_window_keeps_its_records_leaves_the_range_ones_to_other_windows_and_counts_the_rest() {
    let (plan, pointer) = day_plan_and_pointer();
    let resolution = plan
        .resolve_repair(&request("2026-03-05", "2026-03-13", "P4D"), Some(&pointer))
        .unwrap();
    let (begin, end) = (at("2026-03-05"), at("2026-03-09"));
    let judge = |value: &str| resolution.judge(&json!(value), begin, end);
    assert_eq!(judge("2026-03-05"), Some(RecordVerdict::Keep));
    assert_eq!(judge("2026-03-08"), Some(RecordVerdict::Keep));
    // The end is excluded: the next window's first day belongs to the next window.
    assert_eq!(judge("2026-03-09"), Some(RecordVerdict::Elsewhere));
    assert_eq!(judge("2026-03-12"), Some(RecordVerdict::Elsewhere));
    // Outside the whole range, on either side.
    assert_eq!(judge("2026-03-04"), Some(RecordVerdict::Outside));
    assert_eq!(judge("2026-03-13"), Some(RecordVerdict::Outside));
    // A value the cursor's format cannot read has no place.
    assert_eq!(judge("not a date"), None);
    assert_eq!(resolution.judge(&json!(20260305), begin, end), None);
}

fn fractional_read_cursor() -> Value {
    let mut cursor = hour_cursor();
    cursor["cursor_datetime_formats"] = json!(["%Y-%m-%dT%H:%M:%S.%fZ"]);
    cursor
}

#[test]
fn a_request_format_coarser_than_a_format_the_stream_reads_leaves_a_tail_nobody_requests() {
    // The window `[00:00:00Z, 00:01:00Z)` is sent with the end `00:00:59Z`. A record at
    // `00:00:59.500Z` lies inside the window and the half-open filter would keep it, but a source
    // that compares the instants exactly never returns it.
    let plan = plan(fractional_read_cursor());
    let cursor = plan.streams[0].cursor.clone().unwrap();
    let window = cut(
        &cursor,
        CursorStep::Fixed(Duration::minutes(1)),
        at("2026-03-01T00:00:00Z"),
        at("2026-03-01T00:01:00Z"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(window.request_end, "2026-03-01T00:00:59Z");
    let tail = parse_cursor_datetime(&cursor, &json!("2026-03-01T00:00:59.500Z")).unwrap();
    assert!(at(&window.request_end) < tail && tail < window.end);

    let pointer = pointer(&plan, "2026-05-01T00:00:00Z");
    let refusal = plan
        .resolve_repair(
            &request("2026-03-01T00:00:00Z", "2026-03-01T00:01:00Z", "PT1M"),
            Some(&pointer),
        )
        .err()
        .expect("the repair would mark a tail it never requested as done");
    assert_eq!(refusal.code, RepairRefusalCode::CursorFormatCoarser);
    assert!(
        refusal.detail.contains("%Y-%m-%dT%H:%M:%S.%fZ")
            && refusal.detail.contains("%Y-%m-%dT%H:%M:%SZ"),
        "{refusal}"
    );
}

#[test]
fn a_stream_that_reads_nothing_finer_than_it_requests_is_not_refused_for_its_tail() {
    // Whole seconds read and written, and a day granularity read as days: no instant can lie
    // between the sent end and the logical end.
    for (cursor, live, from, to) in [
        (
            hour_cursor(),
            "2026-05-01T00:00:00Z",
            "2026-03-01T00:00:00Z",
            "2026-03-02T00:00:00Z",
        ),
        (day_cursor(), "2026-05-01", "2026-03-01", "2026-03-03"),
    ] {
        let plan = plan(cursor);
        let pointer = pointer(&plan, live);
        let resolved = plan.resolve_repair(&request(from, to, "P1D"), Some(&pointer));
        assert!(resolved.is_ok(), "{from} to {to}: {:?}", resolved.err());
    }
}

#[test]
fn a_window_bound_the_cursor_column_cannot_hold_is_refused_naming_the_type_and_the_bound() {
    let plan = plan(hour_cursor());
    let pointer = pointer(&plan, "2026-05-01T00:00:00Z");
    let resolution = plan
        .resolve_repair(
            &request("2026-03-01T12:00:00Z", "2026-03-02T12:00:00Z", "P1D"),
            Some(&pointer),
        )
        .unwrap();
    // A DATE column holds days: noon is not a bound it can hold.
    let date = crate::destinations::RepairCursorColumn::new("DATE", 86_400_000_000);
    let refusal = resolution
        .check_bounds_representable(&date)
        .expect_err("noon cannot be a DATE bound");
    assert_eq!(refusal.code, RepairRefusalCode::BoundUnrepresentable);
    assert!(
        refusal.detail.contains("DATE") && refusal.detail.contains("2026-03-01T12:00:00Z"),
        "{refusal}"
    );
    // A timestamp of microseconds holds every bound the format can write.
    let micros = crate::destinations::RepairCursorColumn::new("TIMESTAMPTZ", 1);
    assert!(resolution.check_bounds_representable(&micros).is_ok());
    // A column that holds whole hours refuses a half hour.
    let hours = crate::destinations::RepairCursorColumn::new("HOUR", 3_600_000_000);
    assert!(resolution.check_bounds_representable(&hours).is_ok());
    let half = plan
        .resolve_repair(
            &request("2026-03-01T00:30:00Z", "2026-03-02T00:30:00Z", "P1D"),
            Some(&pointer),
        )
        .unwrap();
    let refusal = half.check_bounds_representable(&hours).unwrap_err();
    assert!(refusal.detail.contains("2026-03-01T00:30:00Z"), "{refusal}");
    // The bound that is only the end of the last window counts too.
    let end_only = plan
        .resolve_repair(
            &request("2026-03-01T00:00:00Z", "2026-03-02T12:00:00Z", "P1D"),
            Some(&pointer),
        )
        .unwrap();
    let refusal = end_only.check_bounds_representable(&date).unwrap_err();
    assert!(refusal.detail.contains("2026-03-02T12:00:00Z"), "{refusal}");
}
