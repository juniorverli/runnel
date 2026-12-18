//! Real CLI requests exercise header tokens and declared requester transport settings.
use super::*;

fn paginated_read(fixture: &Fixture, kind: &str, header: &str, collision: bool) -> Output {
    let mut pagination = if kind == "PageNumberPaging" {
        json!({"type": "page_number", "page_param": header, "start_page": 1})
    } else {
        json!({"type": "offset", "offset_param": header})
    };
    pagination["page_size"] = json!(2);
    pagination["limit_param"] = json!("limit");
    pagination["inject_into"] = json!("header");
    pagination["inject_on_first_request"] = json!(true);
    let mut source = fixture.plain_source(json!(["items"]), None);
    source["streams"][0]["pagination"] = pagination;
    if collision {
        source["streams"][0]["headers"] = json!({(header.to_ascii_lowercase()): "conflicting"});
    }
    std::fs::write(
        fixture.dir.join("source.json"),
        serde_json::to_vec(&source).unwrap(),
    )
    .unwrap();
    std::fs::write(
        fixture.dir.join("pipeline.json"),
        serde_json::to_vec(&json!({
            "id":"operational-headers", "streams":[{"name":"items","sync_mode":"full_refresh"}],
            "limits":{"deadline_seconds":20,"max_retries":0,"max_requests":2}
        }))
        .unwrap(),
    )
    .unwrap();
    bounded_output(
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(super::document_args::expand(&[
                "read".to_owned(),
                "--source".to_owned(),
                fixture
                    .dir
                    .join("source.json")
                    .to_string_lossy()
                    .into_owned(),
                "--pipeline".to_owned(),
                fixture
                    .dir
                    .join("pipeline.json")
                    .to_string_lossy()
                    .into_owned(),
            ]))
            .env("RUNNEL_TEST_CA_CERT", fixture.dir.join("ca.pem")),
    )
}

#[test]
#[ignore = "requires the local Postman light-hardening simulation"]
fn postman_operational_header_pagination_https_cli() {
    let address: SocketAddr = std::env::var("RUNNEL_POSTMAN_ADDRESS")
        .expect("set local Postman address")
        .parse()
        .unwrap();
    let mut evidence = Vec::new();
    for (scenario, kind, header) in [
        ("page-header", "PageNumberPaging", "X-Page"),
        ("offset-header", "OffsetPaging", "X-Offset"),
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
