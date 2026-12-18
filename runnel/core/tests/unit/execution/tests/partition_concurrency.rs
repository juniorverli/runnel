use super::*;

/// One record per requested `item=` value (the record of `a` has id 1, of `b` id 2, and so on,
/// dated the day of its id); each send stays in flight a moment so concurrent partitions overlap.
/// The item `fail_on` answers 400.
#[derive(Clone)]
struct FanOut {
    active: Arc<AtomicUsize>,
    maximum: Arc<AtomicUsize>,
    fail_on: Option<&'static str>,
}

impl FanOut {
    fn new(fail_on: Option<&'static str>) -> Self {
        Self {
            active: Arc::new(AtomicUsize::new(0)),
            maximum: Arc::new(AtomicUsize::new(0)),
            fail_on,
        }
    }
}

impl HttpPort for FanOut {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.maximum.fetch_max(active, Ordering::AcqRel);
        std::thread::sleep(Duration::from_millis(50));
        self.active.fetch_sub(1, Ordering::AcqRel);
        let item = request
            .url
            .split("item=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .unwrap()
            .to_owned();
        let id = u32::from(item.as_bytes()[0] - b'a') + 1;
        Ok(HttpResponse {
            status: if self.fail_on == Some(item.as_str()) {
                400
            } else {
                200
            },
            headers: BTreeMap::new(),
            body: serde_json::to_vec(
                &json!({"items":[{"id":id,"date":format!("2026-09-{id:02}")}]}),
            )
            .unwrap(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

/// Six partitions of one stream (`a` to `f`), read by up to `pool` at once; incremental, with a
/// cursor of each partition, when `incremental`.
fn fan_out(
    pool: u64,
    incremental: bool,
    fail_on: Option<&'static str>,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, Sink, FanOut) {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["retriever"]["requester"]["path"] = json!("items");
    source["streams"][0]["schema_loader"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["retriever"]["partition_router"] =
        list_router("item", json!(["a", "b", "c", "d", "e", "f"]));
    source["streams"][0]["retriever"]["partition_concurrency"] = json!(pool);
    if incremental {
        source["streams"][0]["incremental_sync"] = json!({
            "type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
            "cursor_granularity":"P1D","start_datetime":"2026-08-01",
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        });
        pipeline["streams"][0]["sync_mode"] = json!("incremental");
    }
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = FanOut::new(fail_on);
    let mut sink = Sink::default();
    let result = plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut SharedTime(Arc::new(Mutex::new(Duration::ZERO))),
        &mut sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    (result, sink, http)
}

fn ids(sink: &Sink) -> Vec<u64> {
    sink.pages
        .iter()
        .flat_map(|(_, records)| records.iter().map(|record| record["id"].as_u64().unwrap()))
        .collect()
}

#[test]
fn partitions_are_read_at_once_and_reach_the_sink_in_partition_order() {
    let (serial, serial_sink, serial_http) = fan_out(1, false, None, &Limits::default());
    let (pooled, pooled_sink, pooled_http) = fan_out(3, false, None, &Limits::default());
    assert_eq!(serial_http.maximum.load(Ordering::Acquire), 1);
    assert!(pooled_http.maximum.load(Ordering::Acquire) > 1);
    assert_eq!(ids(&pooled_sink), [1, 2, 3, 4, 5, 6]);
    assert_eq!(ids(&pooled_sink), ids(&serial_sink));
    let (serial, pooled) = (serial.unwrap(), pooled.unwrap());
    assert_eq!(pooled.report.partitions, serial.report.partitions);
    assert_eq!(pooled.report.requests, serial.report.requests);
    assert_eq!(pooled.report.records, serial.report.records);
}

#[test]
fn the_cursor_of_partitions_read_at_once_is_the_one_a_serial_read_leaves() {
    let (serial, _, _) = fan_out(1, true, None, &Limits::default());
    let (pooled, pooled_sink, pooled_http) = fan_out(4, true, None, &Limits::default());
    assert!(pooled_http.maximum.load(Ordering::Acquire) > 1);
    assert_eq!(ids(&pooled_sink), [1, 2, 3, 4, 5, 6]);
    let (serial, pooled) = (serial.unwrap(), pooled.unwrap());
    assert!(!serial.next_cursor_states.is_empty());
    assert_eq!(pooled.next_cursor_states, serial.next_cursor_states);
}

#[test]
fn a_failed_partition_ends_the_run_after_the_partitions_before_it() {
    let (result, sink, _) = fan_out(3, false, Some("e"), &Limits::default());
    assert!(result.is_err());
    // `a` to `c` were the first batch; `d` was read with `e`, and nothing after the failure is kept.
    assert_eq!(ids(&sink), [1, 2, 3, 4]);
}

#[test]
fn partitions_past_the_ceiling_are_refused_before_the_first_is_read_and_say_so() {
    let limits = Limits {
        partitions: 4,
        ..Limits::default()
    };
    let (result, sink, http) = fan_out(1, false, None, &limits);
    assert!(result.is_err());
    assert_eq!(http.maximum.load(Ordering::Acquire), 0);
    assert_eq!(sink.refusals.len(), 1);
    assert_eq!(
        sink.refusals[0].limit,
        crate::execution::BudgetLimit::Partitions
    );
}

#[test]
fn concurrency_needs_a_partition_router_and_a_level_the_run_can_give() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["partition_concurrency"] = json!(2);
    assert!(compile(&source, &pipeline).is_err(), "no partitions");
    source["streams"][0]["retriever"]["partition_router"] = list_router("item", json!(["a", "b"]));
    assert_eq!(
        compile(&source, &pipeline).unwrap().streams[0].partition_concurrency,
        2
    );
    for level in [json!(0), json!(33), json!("2"), json!(1.5)] {
        source["streams"][0]["retriever"]["partition_concurrency"] = level;
        assert!(compile(&source, &pipeline).is_err());
    }
    source["streams"][0]["retriever"]
        .as_object_mut()
        .unwrap()
        .remove("partition_concurrency");
    assert_eq!(
        compile(&source, &pipeline).unwrap().streams[0].partition_concurrency,
        1
    );
}
