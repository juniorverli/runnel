//! Follow-up requests use the real CLI, shared worker budgets and HTTPS adapter.
use super::*;

fn parallel_read(fixture: &Fixture, authenticator: Option<Value>, args: &[&str]) -> Output {
    let streams: Vec<Value> = ["first", "second"]
        .into_iter()
        .map(|name| {
            let mut requester = json!({"type":"HttpRequester", "url":fixture.url});
            if let Some(authenticator) = &authenticator {
                requester["authenticator"] = authenticator.clone();
            }
            json!({
                "type":"DeclarativeStream", "name":name,
                "retriever":{
                    "type":"SimpleRetriever", "requester":requester,
                    "record_selector":{"type":"RecordSelector", "extractor":{"type":"DpathExtractor", "field_path":["items"]}}
                }
            })
        })
        .collect();
    let mut limits = serde_json::Map::new();
    limits.insert("deadline_seconds".into(), json!(20));
    limits.insert("max_retries".into(), json!(0));
    let mut idx = 0;
    while idx < args.len() {
        let key = match args[idx] {
            "--max-requests" => Some("max_requests"),
            "--max-response-bytes" => Some("max_response_bytes"),
            "--max-total-bytes" => Some("max_total_bytes"),
            _ => None,
        };
        if let Some(key) = key
            && let Some(val) = args.get(idx + 1)
        {
            limits.insert(key.into(), json!(val.parse::<u64>().unwrap()));
            idx += 2;
        } else {
            idx += 1;
        }
    }
    for (name, document) in [
        (
            "parallel-source.json",
            json!({
                "type":"DeclarativeSource", "version":"7.32.0",
                "check":{"type":"CheckStream", "stream_names":["first"]},
                "concurrency_level":{"type":"ConcurrencyLevel", "default_concurrency":2},
                "streams":streams
            }),
        ),
        (
            "parallel-connection.json",
            json!({"id":"postman-followup", "limits": Value::Object(limits), "streams":[
                {"name":"first", "sync_mode":"full_refresh"},
                {"name":"second", "sync_mode":"full_refresh"}
            ]}),
        ),
    ] {
        std::fs::write(
            fixture.dir.join(name),
            serde_json::to_vec(&super::native::native_value(document)).unwrap(),
        )
        .unwrap();
    }
    bounded_output(
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(super::legacy_args::expand(&[
                "read".to_owned(),
                "--source".to_owned(),
                fixture
                    .dir
                    .join("parallel-source.json")
                    .to_string_lossy()
                    .into_owned(),
                "--connection".to_owned(),
                fixture
                    .dir
                    .join("parallel-connection.json")
                    .to_string_lossy()
                    .into_owned(),
            ]))
            .env("RUNNEL_TEST_CA_CERT", fixture.dir.join("ca.pem")),
    )
}

#[cfg(feature = "airbyte-import")]
#[test]
#[ignore = "requires the local Postman light-hardening simulation"]
fn postman_followup_parallel_https_cli() {
    let address: SocketAddr = std::env::var("RUNNEL_POSTMAN_ADDRESS")
        .expect("set RUNNEL_POSTMAN_ADDRESS from the Postman listening event")
        .parse()
        .unwrap();
    let mut evidence = Vec::new();

    let fixture = Fixture::postman(address, "parallel-bytes");
    let output = parallel_read(
        &fixture,
        None,
        &[
            "--max-requests",
            "2",
            "--max-response-bytes",
            "64",
            "--max-total-bytes",
            "96",
        ],
    );
    success(&output, vec![json!({"id":7}), json!({"id":7})]);
    assert_eq!(fixture.attempts(), 2);
    evidence.push(json!({
        "case":"parallel-bytes", "requests":2, "response_bytes_each":48,
        "response_cap":64, "total_cap":96, "records":2
    }));

    let fixture = Fixture::postman(address, "parallel-session");
    let output = parallel_read(
        &fixture,
        Some(fixture.session_authenticator()),
        &["--max-requests", "3"],
    );
    success(&output, vec![json!({"id":7}), json!({"id":7})]);
    assert_eq!(
        fixture.observed_requests(),
        [
            "POST /login HTTP/1.1",
            "GET /items HTTP/1.1",
            "GET /items HTTP/1.1"
        ],
        "two worker streams must reuse one session login within three requests"
    );
    evidence.push(json!({
        "case":"parallel-session", "requests":3, "login_requests":1,
        "data_requests":2, "records":2
    }));

    let report = json!({"passed":true, "cases":evidence});
    if let Some(path) = std::env::var_os("RUNNEL_POSTMAN_FOLLOWUP_EVIDENCE") {
        std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
