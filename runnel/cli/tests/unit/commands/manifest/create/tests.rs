//! The manifest `manifest create` writes for each authentication choice, and each refusal.
use super::*;
use clap::Parser;

#[derive(Parser)]
struct Wrapper {
    #[command(flatten)]
    args: CreateArgs,
}

fn parse(extra: &[&str]) -> CreateArgs {
    let mut argv = vec![
        "create",
        "--id",
        "orders-api",
        "--base-url",
        "https://api.example.test/v1",
    ];
    argv.extend_from_slice(extra);
    Wrapper::try_parse_from(argv).expect("the flags parse").args
}

fn made(extra: &[&str]) -> Value {
    build(&parse(extra)).unwrap_or_else(|problems| {
        panic!(
            "refused: {}",
            problems
                .iter()
                .map(Problem::text)
                .collect::<Vec<_>>()
                .join("; ")
        )
    })
}

fn refused(extra: &[&str]) -> Vec<Problem> {
    match build(&parse(extra)) {
        Ok(manifest) => panic!("accepted: {manifest}"),
        Err(problems) => problems,
    }
}

/// The manifest is accepted by the schema and the loader's lowering, which is what `validate` runs
/// on it, and holds only keys of the native manifest.
fn assert_native(manifest: &Value) {
    runnel_core::native_manifest::lower(manifest).expect("the native manifest lowers");
    assert!(manifest.get("pagination").is_none());
    assert!(
        manifest["streams"]
            .as_array()
            .unwrap()
            .iter()
            .all(|stream| stream.get("pagination").is_none())
    );
    assert!(manifest.get("type").is_none() && manifest.get("version").is_some());
}

#[test]
fn no_authentication_writes_a_minimal_manifest() {
    let manifest = made(&["--stream", "orders=orders"]);
    assert_native(&manifest);
    assert_eq!(manifest["api_version"], "runnel/v1");
    assert_eq!(manifest["kind"], "manifest");
    assert_eq!(manifest["id"], "orders-api");
    assert_eq!(manifest["base_url"], "https://api.example.test/v1/");
    assert_eq!(manifest["auth"], json!({"type": "none"}));
    assert!(manifest.get("config_schema").is_none());
    assert_eq!(manifest["check"], json!({"stream_names": ["orders"]}));
    assert_eq!(
        manifest["streams"],
        json!([{"name": "orders", "path": "orders", "method": "GET", "schema": {"type": "object"}}])
    );
}

#[test]
fn bearer_makes_one_secret_entry() {
    let manifest = made(&["--stream", "orders=orders", "--auth", "bearer"]);
    assert_native(&manifest);
    assert_eq!(
        manifest["auth"],
        json!({"type": "bearer", "token": "{{ config.api_token }}"})
    );
    assert_eq!(secret_names(&manifest), ["api_token"]);
    assert_eq!(manifest["config_schema"]["required"], json!(["api_token"]));
}

#[test]
fn api_key_in_a_header_makes_one_secret_entry() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-header",
        "X-Api-Key",
    ]);
    assert_native(&manifest);
    assert_eq!(
        manifest["auth"],
        json!({"type": "api_key", "header": "X-Api-Key", "token": "{{ config.api_key }}"})
    );
    assert_eq!(secret_names(&manifest), ["api_key"]);
}

#[test]
fn api_key_in_a_query_parameter_makes_one_secret_entry() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-param",
        "key",
    ]);
    assert_native(&manifest);
    assert_eq!(
        manifest["auth"],
        json!({"type": "api_key", "param": "key", "token": "{{ config.api_key }}"})
    );
    assert_eq!(secret_names(&manifest), ["api_key"]);
}

#[test]
fn basic_keeps_the_password_secret_and_the_user_name_plain() {
    let manifest = made(&["--stream", "orders=orders", "--auth", "basic"]);
    assert_native(&manifest);
    assert_eq!(manifest["auth"]["type"], "basic");
    assert_eq!(secret_names(&manifest), ["password"]);
    assert_eq!(
        manifest["config_schema"]["required"],
        json!(["username", "password"])
    );
    assert!(
        manifest["config_schema"]["properties"]["username"]
            .get("secret")
            .is_none()
    );
}

#[test]
fn streams_carry_their_records_path_and_primary_key() {
    let manifest = made(&[
        "--stream",
        "orders=/orders/open",
        "--stream",
        "refunds=refunds",
        "--records-path",
        "orders=data.items",
        "--primary-key",
        "orders=id",
        "--primary-key",
        "refunds=order_id,line",
    ]);
    assert_native(&manifest);
    let streams = &manifest["streams"];
    assert_eq!(streams[0]["path"], "orders/open");
    assert_eq!(streams[0]["records_path"], json!(["data", "items"]));
    assert_eq!(streams[0]["primary_key"], json!(["id"]));
    assert!(streams[1].get("records_path").is_none());
    assert_eq!(streams[1]["primary_key"], json!(["order_id", "line"]));
}

#[test]
fn the_yaml_round_trips_and_holds_no_credential_value() {
    let manifest = made(&["--stream", "orders=orders", "--auth", "bearer"]);
    let yaml = crate::commands::manifest::serialize_yaml_clean(&manifest).unwrap();
    assert_eq!(
        runnel_core::parse_config_yaml(yaml.as_bytes()).unwrap(),
        manifest
    );
    assert!(yaml.contains("secret: true"));
}

#[test]
fn a_bad_id_is_refused_with_its_pointer() {
    for id in ["Orders", "1orders", "", "orders api", &"a".repeat(65)] {
        let args = Wrapper::try_parse_from([
            "create",
            "--id",
            id,
            "--base-url",
            "https://api.example.test/",
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let problems = build(&args).unwrap_err();
        assert_eq!(problems.len(), 1, "{id}");
        assert_eq!(problems[0].code, "RNL-MANIFEST-CREATE-ID-INVALID");
        assert_eq!(problems[0].document, "manifest");
        assert_eq!(problems[0].path, "/id");
    }
}

#[test]
fn a_base_url_that_is_not_plain_https_is_refused() {
    for url in [
        "http://api.example.test/",
        "ftp://api.example.test/",
        "api.example.test",
        "https://",
        "https://user:pass@api.example.test/",
        "https://api.example.test/?key=1",
        "https://api.example.test/#top",
        "https://api.example.test:0/",
        "https://api.example.test:port/",
        "https://api example.test/",
        "https://{{ config.host }}/",
    ] {
        let args = Wrapper::try_parse_from([
            "create",
            "--id",
            "orders-api",
            "--base-url",
            url,
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let problems = build(&args).unwrap_err();
        assert_eq!(
            problems[0].code, "RNL-MANIFEST-CREATE-BASE-URL-INVALID",
            "{url}"
        );
        assert_eq!(problems[0].path, "/base_url");
    }
}

#[test]
fn a_base_url_with_a_port_a_path_or_an_address_is_accepted() {
    for url in [
        "https://api.example.test:8443/v2/",
        "https://api.example.test",
        "https://[::1]:8443/",
    ] {
        let args = Wrapper::try_parse_from([
            "create",
            "--id",
            "orders-api",
            "--base-url",
            url,
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let manifest = build(&args).unwrap();
        assert!(manifest["base_url"].as_str().unwrap().ends_with('/'));
        assert_native(&manifest);
    }
}

#[test]
fn a_duplicate_stream_name_is_refused() {
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--stream",
        "orders=orders/open",
    ]);
    assert_eq!(problems.len(), 1);
    assert_eq!(problems[0].code, "RNL-MANIFEST-CREATE-STREAM-INVALID");
    assert_eq!(problems[0].path, "/streams/1/name");
}

#[test]
fn an_empty_or_unsafe_path_is_refused() {
    for path in [
        "",
        "/",
        "https://other.example.test/x",
        "orders?limit=1",
        "../orders",
        "orders/{{ id }}",
    ] {
        let spec = format!("orders={path}");
        let problems = refused(&["--stream", &spec]);
        assert_eq!(
            problems[0].code, "RNL-MANIFEST-CREATE-STREAM-INVALID",
            "{path}"
        );
        assert_eq!(problems[0].path, "/streams/0/path", "{path}");
    }
}

#[test]
fn a_stream_flag_without_a_name_and_path_is_refused() {
    let problems = refused(&["--stream", "orders"]);
    assert_eq!(problems[0].code, "RNL-MANIFEST-CREATE-STREAM-INVALID");
    assert_eq!(problems[0].path, "/streams/0");
    let problems = refused(&["--stream", "=orders"]);
    assert_eq!(problems[0].path, "/streams/0/name");
}

#[test]
fn a_records_path_or_key_for_an_unknown_stream_is_refused() {
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--records-path",
        "refunds=data",
    ]);
    assert_eq!(problems[0].code, "RNL-MANIFEST-CREATE-STREAM-INVALID");
    let problems = refused(&["--stream", "orders=orders", "--primary-key", "refunds=id"]);
    assert_eq!(problems[0].code, "RNL-MANIFEST-CREATE-STREAM-INVALID");
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--records-path",
        "orders=data..items",
    ]);
    assert_eq!(problems[0].path, "/streams/0/records_path");
}

#[test]
fn an_api_key_without_a_place_is_refused() {
    let problems = refused(&["--stream", "orders=orders", "--auth", "api_key"]);
    assert_eq!(problems[0].code, "RNL-MANIFEST-CREATE-AUTH-INVALID");
    assert_eq!(problems[0].path, "/auth/header");
}

#[test]
fn an_api_key_in_two_places_or_a_bad_name_is_refused() {
    let both = refused(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-header",
        "X-Key",
        "--auth-param",
        "key",
    ]);
    assert_eq!(both[0].code, "RNL-MANIFEST-CREATE-AUTH-INVALID");
    for header in ["Bad Header", "Host", "Content-Type", "x:y"] {
        let problems = refused(&[
            "--stream",
            "orders=orders",
            "--auth",
            "api_key",
            "--auth-header",
            header,
        ]);
        assert_eq!(problems[0].path, "/auth/header", "{header}");
    }
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--auth",
        "api_key",
        "--auth-param",
        "a b",
    ]);
    assert_eq!(problems[0].path, "/auth/param");
}

#[test]
fn a_header_or_parameter_without_an_api_key_is_refused() {
    let problems = refused(&[
        "--stream",
        "orders=orders",
        "--auth",
        "bearer",
        "--auth-header",
        "X-Key",
    ]);
    assert_eq!(problems[0].code, "RNL-MANIFEST-CREATE-AUTH-INVALID");
}

#[test]
fn documentation_is_recorded_in_the_description() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--documentation",
        "https://docs.example.test/orders-api/openapi.yaml",
        "--documentation",
        "docs/orders-notes.md",
        "--documentation",
        "docs/orders-notes.md",
    ]);
    assert_native(&manifest);
    assert_eq!(
        manifest["description"],
        "Documentation: https://docs.example.test/orders-api/openapi.yaml\nDocumentation: docs/orders-notes.md"
    );
    assert!(
        made(&["--stream", "orders=orders"])
            .get("description")
            .is_none()
    );
}

#[test]
fn documentation_in_other_forms_is_refused() {
    for reference in [
        "http://docs.example.test/api",
        "https://user:pass@docs.example.test/api",
        "https://",
        "ftp://docs.example.test/api",
        "file:///etc/passwd",
        "/etc/passwd",
        "../outside.yaml",
        "docs/../../outside.yaml",
        "~/notes.md",
        "C:\\notes.md",
        "docs/my notes.md",
        "docs/{{ config.x }}.md",
        "",
    ] {
        let problems = refused(&["--stream", "orders=orders", "--documentation", reference]);
        assert_eq!(
            problems[0].code, "RNL-MANIFEST-CREATE-DOCUMENTATION-INVALID",
            "{reference}"
        );
        assert_eq!(problems[0].path, "/description/0");
    }
}

#[test]
fn every_refusal_is_reported_together() {
    let args = Wrapper::try_parse_from([
        "create",
        "--id",
        "Bad",
        "--base-url",
        "http://api.example.test",
        "--stream",
        "orders=",
        "--auth",
        "api_key",
    ])
    .unwrap()
    .args;
    let problems = build(&args).unwrap_err();
    let codes: Vec<&str> = problems.iter().map(|problem| problem.code).collect();
    assert_eq!(
        codes,
        [
            "RNL-MANIFEST-CREATE-ID-INVALID",
            "RNL-MANIFEST-CREATE-BASE-URL-INVALID",
            "RNL-MANIFEST-CREATE-STREAM-INVALID",
            "RNL-MANIFEST-CREATE-AUTH-INVALID",
        ]
    );
}

const CANARY: &str = "secret-canary-91";

fn shown(problems: &[Problem]) -> String {
    problems
        .iter()
        .map(|problem| format!("{} {}", problem.text(), problem.to_json()))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn documentation_with_a_query_a_fragment_or_user_information_is_refused_unrepeated() {
    for reference in [
        "https://docs.example.test/a?token=secret-canary-91",
        "https://docs.example.test/a#access_token=secret-canary-91",
        "https://docs.example.test/a?",
        "https://docs.example.test/a#",
        "https://docs.example.test?sig=secret-canary-91",
        "https://secret-canary-91@docs.example.test/a",
        "https://user:secret-canary-91@docs.example.test/a",
        "docs/a.md?token=secret-canary-91",
        "docs/a.md#secret-canary-91",
    ] {
        let problems = refused(&["--stream", "orders=orders", "--documentation", reference]);
        assert_eq!(
            problems[0].code, "RNL-MANIFEST-CREATE-DOCUMENTATION-INVALID",
            "{reference}"
        );
        assert_eq!(problems[0].path, "/description/0");
        assert!(!shown(&problems).contains(CANARY), "{reference}");
    }
}

#[test]
fn a_documentation_url_with_a_port_and_a_path_is_still_recorded() {
    let manifest = made(&[
        "--stream",
        "orders=orders",
        "--documentation",
        "https://docs.example.test:8443/orders/openapi.yaml",
    ]);
    assert_eq!(
        manifest["description"],
        "Documentation: https://docs.example.test:8443/orders/openapi.yaml"
    );
}

#[test]
fn a_stream_path_that_leaves_the_base_path_or_the_origin_is_refused() {
    for path in [
        "%2e%2e/orders",
        "%2E%2E/orders",
        ".%2e/orders",
        "a/%2e%2e/%2e%2e/orders",
        "a/%2e/b",
        "./orders",
        "orders:archive",
        "mailto:ops",
        "orders/..",
    ] {
        let spec = format!("orders={path}");
        let problems = refused(&["--stream", &spec]);
        assert_eq!(
            problems[0].code, "RNL-MANIFEST-CREATE-STREAM-INVALID",
            "{path}"
        );
        assert_eq!(problems[0].path, "/streams/0/path", "{path}");
    }
}

#[test]
fn ordinary_stream_paths_still_join_below_the_base_path() {
    for path in [
        "orders/open",
        "/orders",
        "orders.json",
        "v2/items-2024_01",
        "a%20b/c",
    ] {
        let spec = format!("orders={path}");
        let manifest = made(&["--stream", &spec]);
        assert_native(&manifest);
    }
}

#[test]
fn a_malformed_bracketed_authority_is_refused() {
    for url in [
        "https://[a]/",
        "https://[abcd]/",
        "https://[::1]x/",
        "https://[:]/",
    ] {
        let args = Wrapper::try_parse_from([
            "create",
            "--id",
            "orders-api",
            "--base-url",
            url,
            "--stream",
            "orders=orders",
        ])
        .unwrap()
        .args;
        let problems = build(&args).unwrap_err();
        assert_eq!(
            problems[0].code, "RNL-MANIFEST-CREATE-BASE-URL-INVALID",
            "{url}"
        );
    }
}

#[test]
fn a_primary_key_that_names_a_field_twice_is_refused() {
    for key in ["orders=id,id", "orders=a,b,a"] {
        let problems = refused(&["--stream", "orders=orders", "--primary-key", key]);
        assert_eq!(
            problems[0].code, "RNL-MANIFEST-CREATE-STREAM-INVALID",
            "{key}"
        );
        assert_eq!(problems[0].path, "/streams/0/primary_key", "{key}");
    }
}

#[test]
fn the_most_streams_are_declared_and_one_more_is_refused() {
    let many = |count: usize| -> Vec<String> {
        (0..count)
            .flat_map(|n| ["--stream".to_owned(), format!("s{n}=items/{n}")])
            .collect()
    };
    let flags = many(256);
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    assert_eq!(made(&flags)["streams"].as_array().unwrap().len(), 256);
    let flags = many(257);
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    assert_eq!(refused(&flags)[0].path, "/streams");
}

/// Several creations race for one output path without `--force`: one publishes, every other is
/// refused with the documented diagnostic, and the file holds the winner's bytes.
#[test]
fn concurrent_creates_to_one_path_publish_exactly_one_manifest() {
    use std::sync::{Arc, Barrier};
    let dir = std::env::temp_dir().join(format!(
        "runnel-create-race-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    const CALLERS: usize = 8;
    for round in 0..40 {
        let out = dir.join(format!("manifest-{round}.yaml"));
        let barrier = Arc::new(Barrier::new(CALLERS));
        let handles: Vec<_> = (0..CALLERS)
            .map(|caller| {
                let out = out.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let id = format!("api-{caller}");
                    let args = Wrapper::try_parse_from([
                        "create",
                        "--id",
                        id.as_str(),
                        "--base-url",
                        "https://api.example.test/",
                        "--stream",
                        "orders=orders",
                        "--out",
                        out.to_str().unwrap(),
                    ])
                    .unwrap()
                    .args;
                    barrier.wait();
                    (caller, run(args))
                })
            })
            .collect();
        let results: Vec<(usize, Result<(), String>)> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        let winners: Vec<usize> = results
            .iter()
            .filter(|(_, result)| result.is_ok())
            .map(|(caller, _)| *caller)
            .collect();
        assert_eq!(winners.len(), 1, "round {round}: {results:?}");
        for (_, result) in &results {
            if let Err(message) = result {
                assert!(
                    message.contains("RNL-MANIFEST-CREATE-FILE-EXISTS"),
                    "{message}"
                );
            }
        }
        let written = std::fs::read_to_string(&out).unwrap();
        assert!(
            written.contains(&format!("id: api-{}\n", winners[0])),
            "round {round}: {written}"
        );
    }
    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
