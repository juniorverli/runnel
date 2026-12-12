use super::*;
use crate::expression::{Context, Page, Template};
use chrono::DateTime;
use serde_json::json;

#[test]
fn sync_token_retains_inherited_and_local_parameters_for_its_expression_contexts() {
    let source = json!({
        "type":"DeclarativeStream",
        "$parameters":{"inherited":"yes"},
        "incremental_sync":{
            "type":"SyncTokenCursor",
            "$parameters":{"local":"ready"},
            "token_path":["{{ config.path }}"],
            "token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"sync"},
            "initial_token":"prefix-{{ parameters.inherited }}",
            "completion_condition":"{{ response.get('status') == parameters.local }}"
        }
    });
    let resolved = super::super::resolve(&source).unwrap();
    let cursor = &resolved["incremental_sync"];
    assert_eq!(
        cursor["$parameters"],
        json!({"inherited":"yes", "local":"ready"})
    );
    let config = json!({"path":"token"}).as_object().unwrap().clone();
    super::super::audit(&resolved, "", &config, &BTreeSet::new()).unwrap();
}

#[test]
fn sync_token_audit_rejects_unavailable_context_and_secret_reads() {
    let source = json!({
        "type":"SyncTokenCursor",
        "token_path":["token"],
        "token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"sync"},
        "completion_condition":"{{ record.ok }}"
    });
    let config = Map::new();
    assert!(super::super::audit(&source, "", &config, &BTreeSet::new()).is_err());
    let mut source = source;
    source["completion_condition"] = json!("{{ response.ok }}");
    source["initial_token"] = json!("{{ config.secret }}");
    assert!(super::super::audit(&source, "", &config, &BTreeSet::from(["secret".into()])).is_err());
    source["initial_token"] = json!("{{ stream_slice.token }}");
    assert!(super::super::audit(&source, "", &config, &BTreeSet::new()).is_err());
}

#[test]
fn response_wait_keeps_inherited_and_local_bags_for_aliased_and_dynamic_reads() {
    for expression in [
        "{% set p = parameters %}{{ p.delay }}",
        "{{ parameters[config['delay_key']] }}",
    ] {
        let source = json!({
            "type":"DefaultErrorHandler", "$parameters":{"delay":3, "inherited":8},
            "backoff_strategies": [{"type":"WaitTimeFromResponse", "wait_time_in_seconds":expression,
                      "$parameters":{"delay":7, "local":9}}]
        });
        let resolved = super::super::resolve(&source).unwrap();
        let bag = &resolved["backoff_strategies"][0]["$parameters"];
        assert_eq!(bag, &json!({"delay":7, "inherited":8, "local":9}));
        let template = Template::parse_response_backoff(expression).unwrap();
        let config = Map::from_iter([("delay_key".into(), json!("delay"))]);
        let empty = Map::new();
        let null = Value::Null;
        let context = Context {
            config: &config,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: DateTime::UNIX_EPOCH,
        };
        let page = Page {
            response: &null,
            headers: &null,
            last_record: &null,
            record: &null,
            last_page_size: 0,
            last_page_token_value: None,
            page_size: None,
            parameters: bag,
        };
        let result = template.page_value(&context, &page).unwrap();
        assert!(
            result == json!(7) || result == json!("7"),
            "{expression}: {result}"
        );
    }
}

/// openai-ads: `fields[]: '{{ parameters["fields"] }}'` under a stream whose bag holds the
/// list. The CDK renders the list and `requests` repeats the key, so the entry takes the list
/// as a list template instead of leaving the key unapplied.
#[test]
fn triage_openai_ads_list_bag_fills_a_request_parameter() {
    let stream = |request_parameters: Value| {
        json!({
            "type":"DeclarativeStream",
            "name":"insights",
            "$parameters":{"fields":["metadata.readable_time","ad_account.id"]},
            "retriever":{
                "type":"SimpleRetriever",
                "requester":{
                    "type":"HttpRequester",
                    "url_base":"https://api.example.com",
                    "path":"/insights",
                    "request_parameters": request_parameters
                }
            }
        })
    };
    let resolved =
        super::super::resolve(&stream(json!({"fields[]":"{{ parameters[\"fields\"] }}"}))).unwrap();
    let entry = resolved["retriever"]["requester"]["request_parameters"]["fields[]"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(!entry.contains("parameters"), "{entry}");
    {
        let empty = Map::new();
        let context = Context {
            config: &empty,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: DateTime::UNIX_EPOCH,
        };
        assert_eq!(
            Template::parse(&entry)
                .unwrap()
                .option_values(&context)
                .unwrap(),
            ["metadata.readable_time", "ad_account.id"]
        );
    }
}

/// openai-ads, second hop: `'segments[]': '{{ parameters.get("segments", []) }}'` is shared by
/// streams whose bags do and do not hold `segments`. The bag's list fills it; no bag key
/// sends nothing, as the CDK's empty-list default does.
#[test]
fn triage_openai_ads_get_with_empty_list_default() {
    let stream = |bag: Value| {
        json!({
            "type":"DeclarativeStream",
            "name":"insights",
            "$parameters": bag,
            "retriever":{
                "type":"SimpleRetriever",
                "requester":{
                    "type":"HttpRequester",
                    "url_base":"https://api.example.com",
                    "path":"/insights",
                    "request_parameters":{"segments[]":"{{ parameters.get(\"segments\", []) }}"}
                }
            }
        })
    };
    let entry = |bag: Value| {
        let resolved = super::super::resolve(&stream(bag)).unwrap();
        resolved["retriever"]["requester"]["request_parameters"]["segments[]"].clone()
    };
    assert_eq!(
        entry(json!({"segments":["platform"],"level":"campaign"})),
        json!("{{ ['platform'] }}")
    );
    assert_eq!(entry(json!({"level":"ad_account"})), json!(""));
}
