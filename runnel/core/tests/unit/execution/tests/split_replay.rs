//! A request window the source splits after one of its pages was delivered: the halves read the
//! window again from its first page, so a record of the delivered page reaches the sink a second
//! time. No write mode makes that repeat safe, so the run fails before the halves are read.
use super::*;
use crate::commit::WriteMode;

/// A one-stream plan whose window is split on a later page, writing `mode` to the destination.
fn plan_with(mode: WriteMode, mutate: impl FnOnce(&mut Value, &mut Value)) -> ExecutionPlan {
    let (mut source, mut connection) = documents();
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"date",
        "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "end_datetime":"2026-09-04",
        "step":"P4D",
        "cursor_granularity":"P1D",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    source["streams"][0]["schema_loader"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["retriever"]["paginator"] = paginator("PageIncrement");
    source["streams"][0]["retriever"]["request_window_splitting"] =
        json!({"type":"RequestWindowSplitting"});
    source["streams"][0]["retriever"]["requester"]["error_handler"] = json!({
        "type":"DefaultErrorHandler",
        "max_retries":0,
        "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"SPLIT_REQUEST_WINDOW"}]
    });
    mutate(&mut source, &mut connection);
    let schema = json!({
        "type":"object",
        "required":["id"],
        "properties":{"id":{"type":"integer"},"date":{"type":"string"}}
    });
    let mapper = crate::mapping::Mapper::compile(&schema, "avro").unwrap();
    compile_with_mapper(
        &source,
        &connection,
        Some(mapper),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: String::new(),
            format: DestinationFormat::Avro,
            write_mode: mode,
            schema,
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap()
}

/// Page one of the whole window, the source's refusal of page two, then the two halves.
fn replies() -> Vec<(u16, Value)> {
    vec![
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-01"},{"id":2,"date":"2026-09-02"}]}),
        ),
        (400, json!({"error":"window too large"})),
        (
            200,
            json!({"items":[{"id":1,"date":"2026-09-01"},{"id":2,"date":"2026-09-02"}]}),
        ),
        (200, json!({"items":[]})),
        (200, json!({"items":[{"id":3,"date":"2026-09-03"}]})),
    ]
}

fn ids(sink: &Sink) -> Vec<i64> {
    let mut ids: Vec<i64> = sink
        .pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|record| record["id"].as_i64().unwrap()))
        .collect();
    ids.sort_unstable();
    ids
}

fn assert_refused_before_the_replay(
    result: Result<ExecutionOutcome>,
    sink: &Sink,
    http: &Http,
    mode: WriteMode,
) {
    assert_eq!(
        ids(sink),
        [1, 2],
        "{mode:?}: a record reached the sink twice"
    );
    let error = result
        .err()
        .unwrap_or_else(|| panic!("{mode:?}: the split after a delivered page must fail"));
    assert!(
        matches!(
            error.primary_error(),
            ExecutionError::RequestWindowSplitAfterDelivery
        ),
        "{mode:?}: {error:?}"
    );
    assert_eq!(
        http.requests.len(),
        2,
        "{mode:?}: the halves were read before the refusal"
    );
}

const EVERY_MODE: [WriteMode; 4] = [
    WriteMode::Append,
    WriteMode::Overwrite,
    WriteMode::AppendDeduped,
    WriteMode::OverwriteDeduped,
];

/// The permission to replay used to come from the configured write mode. The sink may not reduce
/// by key at all, and a key derived from the request interval can differ between the request and
/// its halves, so no write mode makes the replay safe.
#[test]
fn a_run_level_window_split_after_a_delivered_page_is_refused_for_every_write_mode() {
    for mode in EVERY_MODE {
        let plan = plan_with(mode, |_, _| {});
        let mut http = Http::new(replies());
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_refused_before_the_replay(result, &sink, &http, mode);
    }
}

/// `runnel read` hands rows on without keyed reduction, whatever write mode the destination
/// document names.
#[test]
fn a_window_split_after_a_delivered_page_is_refused_in_a_read_for_every_write_mode() {
    for mode in EVERY_MODE {
        let plan = plan_with(mode, |_, _| {});
        let mut http = Http::new(replies());
        let (result, sink) = run(&plan, &mut http, Mode::Read, &Limits::default());
        assert_refused_before_the_replay(result, &sink, &http, mode);
    }
}

#[test]
fn a_run_level_window_split_before_any_page_was_delivered_reads_each_record_once() {
    for mode in [WriteMode::Append, WriteMode::Overwrite] {
        let plan = plan_with(mode, |_, _| {});
        let mut http = Http::new(vec![
            (400, json!({"error":"window too large"})),
            (200, json!({"items":[{"id":1,"date":"2026-09-01"}]})),
            (200, json!({"items":[{"id":2,"date":"2026-09-03"}]})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        result.unwrap();
        assert_eq!(ids(&sink), [1, 2], "{mode:?}");
    }
}

/// A hidden parent whose window is split on its second page, read by a full-refresh child.
fn parent_split_plan(mode: WriteMode) -> ExecutionPlan {
    plan_with(mode, |source, connection| {
        let mut parent = source["streams"][0].clone();
        parent["name"] = json!("parents");
        parent["retriever"]["requester"]["path"] = json!("parents");
        let mut child = stream("child");
        child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition['item_id'] }}");
        child["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[{
                "type":"ParentStreamConfig",
                "stream":parent,
                "parent_key":"id",
                "partition_field":"item_id"
            }]
        });
        source["streams"] = json!([source["streams"][0].clone(), child]);
        connection["streams"] = json!([{"name":"child","sync_mode":"full_refresh"}]);
    })
}

#[test]
fn a_parent_window_split_after_a_delivered_page_gives_each_parent_one_child_read() {
    for mode in [WriteMode::Append, WriteMode::Overwrite] {
        let plan = parent_split_plan(mode);
        let mut replies = replies();
        // The split halves of the parent, then one answer for every child read that follows.
        replies.truncate(5);
        replies.extend((0..8).map(|n| (200, json!({"items":[{"id": 100 + n}]}))));
        let mut http = Http::new(replies);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let children = http
            .requests
            .iter()
            .filter(|request| request.url.contains("/child/"))
            .map(|request| request.url.rsplit('/').next().unwrap().to_owned())
            .collect::<Vec<_>>();
        let mut once = children.clone();
        once.sort();
        once.dedup();
        assert_eq!(
            children.len(),
            once.len(),
            "{mode:?}: a parent was read twice: {children:?}, result {:?}",
            result.as_ref().err()
        );
        assert_eq!(
            sink.pages.iter().map(|(_, rows)| rows.len()).sum::<usize>(),
            children.len(),
            "{mode:?}"
        );
    }
}

/// A sink that takes checkpoints and keeps the ids of what reaches it.
#[derive(Default)]
struct Checkpointing {
    ids: Vec<u64>,
}
impl RecordSink for Checkpointing {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.ids
            .extend(records.iter().map(|record| record["id"].as_u64().unwrap()));
        Ok(())
    }
    fn wants_checkpoints(&self) -> bool {
        true
    }
    fn checkpoint(
        &mut self,
        _: usize,
        _: &crate::commit::CursorCheckpoint,
        _: Option<u64>,
    ) -> Result<Option<u64>> {
        Ok(None)
    }
}

#[test]
fn a_checkpointed_childs_parent_window_split_after_a_delivered_page_gives_each_parent_one_child_read()
 {
    let mut plan = plan_with(WriteMode::Append, |source, connection| {
        let mut parent = source["streams"][0].clone();
        parent["name"] = json!("parents");
        parent["retriever"]["requester"]["path"] = json!("parents");
        let mut child = stream("child");
        child["retriever"]["requester"]["path"] = json!("child/{{ stream_partition['item_id'] }}");
        child["schema_loader"]["schema"]["properties"]["date"] = json!({"type":"string"});
        child["incremental_sync"] = parent["incremental_sync"].clone();
        child["retriever"]["partition_router"] = json!({
            "type":"SubstreamPartitionRouter",
            "parent_stream_configs":[{
                "type":"ParentStreamConfig",
                "stream":parent,
                "parent_key":"id",
                "partition_field":"item_id",
                "incremental_dependency":true
            }]
        });
        source["streams"] = json!([source["streams"][0].clone(), child]);
        connection["streams"] = json!([{"name":"child","sync_mode":"incremental"}]);
    });
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
    });
    let mut replies = replies();
    replies.truncate(5);
    replies.extend((0..8).map(|n| (200, json!({"items":[{"id": 100 + n, "date":"2026-09-01"}]}))));
    let mut http = Http::new(replies);
    let mut sink = Checkpointing::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    let children = http
        .requests
        .iter()
        .filter(|request| request.url.contains("/child/"))
        .map(|request| {
            request
                .url
                .split('?')
                .next()
                .unwrap()
                .rsplit('/')
                .next()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    assert!(
        !children.is_empty(),
        "no child was read: {:?} {:?}",
        result.as_ref().err(),
        http.requests
            .iter()
            .map(|r| r.url.clone())
            .collect::<Vec<_>>()
    );
    let mut once = children.clone();
    once.sort();
    once.dedup();
    assert_eq!(
        children.len(),
        once.len(),
        "a parent was read twice: {children:?}"
    );
}
