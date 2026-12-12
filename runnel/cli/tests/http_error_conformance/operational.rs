//! Real CLI requests exercise header tokens and declared requester transport settings.
use super::*;

fn paginated_read(fixture: &Fixture, kind: &str, header: &str, collision: bool) -> Output {
    let mut requester = json!({"type":"HttpRequester", "url":fixture.url,
        "connect_timeout_in_seconds":5,"read_timeout_in_seconds":10,"use_tcp_keepalive":false});
    if collision {
        requester["request_headers"] = json!({(header.to_ascii_lowercase()):"conflicting"});
    }
    let mut strategy = json!({"type":kind,"page_size":2,"inject_on_first_request":true});
    if kind == "PageIncrement" {
        strategy["start_from_page"] = json!(1);
    }
    let source = json!({
        "type":"DeclarativeSource", "version":"7.45.0",
        "check":{"type":"CheckStream", "stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream", "name":"items", "retriever":{
            "type":"SimpleRetriever", "requester":requester,
            "record_selector":{"type":"RecordSelector", "extractor":{"type":"DpathExtractor", "field_path":["items"]}},
            "paginator":{"type":"DefaultPaginator",
                "pagination_strategy":strategy,
                "page_token_option":{"type":"RequestOption","inject_into":"header","field_name":header},
                "page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"limit"}
            }
        }}]
    });
    std::fs::write(
        fixture.dir.join("source.json"),
        serde_json::to_vec(&super::native::native_value(source)).unwrap(),
    )
    .unwrap();
    std::fs::write(
        fixture.dir.join("connection.json"),
        serde_json::to_vec(&json!({
            "id":"operational-headers", "streams":[{"name":"items","sync_mode":"full_refresh"}],
            "limits":{"deadline_seconds":20,"max_retries":0,"max_requests":2}
        }))
        .unwrap(),
    )
    .unwrap();
    bounded_output(
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(super::legacy_args::expand(&[
                "read".to_owned(),
                "--source".to_owned(),
                fixture
                    .dir
                    .join("source.json")
                    .to_string_lossy()
                    .into_owned(),
                "--connection".to_owned(),
                fixture
                    .dir
                    .join("connection.json")
                    .to_string_lossy()
                    .into_owned(),
            ]))
            .env("RUNNEL_TEST_CA_CERT", fixture.dir.join("ca.pem")),
    )
}

#[cfg(feature = "airbyte-import")]
#[test]
#[ignore = "requires the local Postman light-hardening simulation"]
fn postman_operational_header_pagination_https_cli() {
    let address: SocketAddr = std::env::var("RUNNEL_POSTMAN_ADDRESS")
        .expect("set local Postman address")
        .parse()
        .unwrap();
    let mut evidence = Vec::new();
    for (scenario, kind, header) in [
        ("page-header", "PageIncrement", "X-Page"),
        ("offset-header", "OffsetIncrement", "X-Offset"),
    ] {
        let fixture = Fixture::postman(address, scenario);
        let output = paginated_read(&fixture, kind, header, false);
        success(
            &output,
            vec![json!({"id":1}), json!({"id":2}), json!({"id":3})],
        );
        assert_eq!(
            fixture.observed_requests(),
            ["GET /items?limit=2 HTTP/1.1", "GET /items?limit=2 HTTP/1.1"]
        );
        evidence.push(json!({"case":scenario,"requests":2,"records":3}));

        let fixture = Fixture::postman(address, scenario);
        let output = paginated_read(&fixture, kind, header, true);
        let stderr = failure(&output);
        assert!(
            stderr.contains("collide"),
            "missing collision diagnostic: {stderr}"
        );
        assert!(
            fixture.observed_requests().is_empty(),
            "collision must fail before HTTP"
        );
        evidence.push(json!({"case":format!("{scenario}-collision"),"requests":0,"refused":true}));
    }
    let report = json!({"passed":true,"cases":evidence});
    if let Some(path) = std::env::var_os("RUNNEL_POSTMAN_OPERATIONAL_EVIDENCE") {
        std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    }
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
