use super::*;

// Both IDs exceed 2^53 and round to the same IEEE-754 value under RFC 8785.
const FIRST_ID: u64 = 9_007_199_254_740_995;
const SECOND_ID: u64 = FIRST_ID + 1;

#[test]
fn a_reset_keeps_a_new_large_id_before_suppressing_its_adjacent_replayed_id() {
    let (mut source, connection) =
        split_reset_source(json!({"type":"PaginationReset","action":"SPLIT_USING_CURSOR"}));
    source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["page_size"] = json!(1);
    let plan = compile(&source, &connection).unwrap();
    let first = json!({"id":FIRST_ID,"date":"2026-09-26"});
    let second = json!({"id":SECOND_ID,"date":"2026-09-26"});
    let mut http = Http::new(vec![
        (200, json!({"items":[first.clone()]})),
        (400, json!({"error":"reset required"})),
        // The new record precedes the replay. A rounded fingerprint would
        // discard the new ID and then emit the replay as if it were new.
        (200, json!({"items":[second.clone(), first.clone()]})),
        (200, json!({"items":[]})),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = outcome.unwrap().report;
    let records = sink
        .pages
        .into_iter()
        .flat_map(|(_, records)| records)
        .collect::<Vec<_>>();
    assert_eq!(records, [first, second]);
    assert_eq!((report.requests, report.records), (4, 2));
    assert!(http.requests[2].url.contains("start=2026-09-26"));
    assert!(
        http.replies.is_empty(),
        "the raw response count must still request the terminal page"
    );
}

#[test]
fn property_chunks_merge_matching_composite_keys_without_rounding_large_ids() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["requester"]["request_parameters"] = json!({
        "fields":{
            "type":"QueryProperties","property_list":["first","second"],
            "always_include_properties":["id","scope"],
            "property_chunking":{
                "type":"PropertyChunking","property_limit_type":"property_count","property_limit":1,
                "record_merge_strategy":{"type":"GroupByKeyMergeStrategy","key":["id","scope"]}
            }
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (
            200,
            json!({"items":[
                {"id":FIRST_ID,"scope":"shared","first":"a"},
                {"id":SECOND_ID,"scope":"shared","first":"b"}
            ]}),
        ),
        (
            200,
            json!({"items":[
                {"id":SECOND_ID,"scope":"shared","second":"B"},
                {"id":FIRST_ID,"scope":"shared","second":"A"}
            ]}),
        ),
    ]);
    let (outcome, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = outcome.unwrap().report;
    assert_eq!(
        sink.pages,
        [(
            0,
            vec![
                json!({"id":FIRST_ID,"scope":"shared","first":"a","second":"A"}),
                json!({"id":SECOND_ID,"scope":"shared","first":"b","second":"B"}),
            ]
        )]
    );
    assert_eq!((report.requests, report.pages, report.records), (2, 2, 2));
    assert!(http.replies.is_empty());
}

#[test]
fn grouping_deduplicates_exact_repeats_without_dropping_an_adjacent_large_id() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"ids":[FIRST_ID, FIRST_ID, SECOND_ID]});
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"GroupingPartitionRouter","group_size":3,
        "underlying_partition_router":{
            "type":"ListPartitionRouter","values":"{{ config.ids }}","cursor_field":"id",
            "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"id"}
        }
    });
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[]}))]);
    let (outcome, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    assert_eq!(outcome.unwrap().report.partitions, 1);
    let request = url::Url::parse(&http.requests[0].url).unwrap();
    assert_eq!(
        request
            .query_pairs()
            .map(|(_, value)| value.into_owned())
            .collect::<Vec<_>>(),
        [FIRST_ID.to_string(), SECOND_ID.to_string()]
    );
    assert!(http.replies.is_empty());
}
