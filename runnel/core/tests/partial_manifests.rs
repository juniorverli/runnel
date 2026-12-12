//! A manifest with a raw `custom` authenticator runs the streams that do not depend on it, and
//! refuses only the streams that do; so does a stream that fails a validation pass or does not
//! compile. Every manifest here is a hand-written Runnel manifest; the API is a scripted
//! `HttpPort`.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::{
    SourceExecutionConfiguration, ValidationFailure,
    execution::{
        Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, Mode, RecordSink,
        SecretPort, SecretValue,
    },
    load_source_execution_with_ports,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

struct Api {
    /// The path of every request, in order.
    seen: Vec<String>,
}

impl HttpPort for Api {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = url::Url::parse(&request.url).unwrap();
        self.seen.push(url.path().to_owned());
        let body = match url.path() {
            "/clean" | "/other" => json!({"items": [{"id": 1}, {"id": 2}]}),
            path => panic!("unexpected request {path}"),
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("these manifests read no secret")
    }
}

#[derive(Default)]
struct Step(Duration);
impl Clock for Step {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, duration: Duration) {
        self.0 += duration;
    }
}

#[derive(Default)]
struct Records(BTreeMap<usize, Vec<Value>>);
impl RecordSink for Records {
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.0
            .entry(stream_index)
            .or_default()
            .extend_from_slice(records);
        Ok(())
    }
}

fn stream(name: &str, path: &str) -> Value {
    json!({"name":name,"path":path.trim_start_matches('/'),"method":"GET","records_path":["items"],
        "schema":{"type":"object","properties":{"id":{"type":"integer"}}}})
}

/// The raw authenticator no engine implements: a stream that reaches it is not supported.
fn custom_authenticator() -> Value {
    json!({"type":"custom",
        "raw":{"type":"CustomAuthenticator","class_name":"source_x.components.Auth"}})
}

/// A stream that reaches a component Runnel cannot run.
fn custom_auth(name: &str, path: &str) -> Value {
    let mut custom = stream(name, path);
    custom["auth"] = custom_authenticator();
    custom
}

fn manifest(streams: Vec<Value>, extra: Value) -> Value {
    let names: Vec<Value> = streams.iter().map(|s| s["name"].clone()).collect();
    let mut manifest = json!({"api_version":"runnel/v1","kind":"manifest","id":"partial",
        "version":"0.1.0","base_url":"https://api.example.invalid/",
        "check":{"stream_names":names},"streams":streams});
    for (key, value) in extra.as_object().cloned().unwrap_or_default() {
        manifest[key] = value;
    }
    manifest
}

struct Fixture {
    dir: PathBuf,
    config: Value,
}

impl Fixture {
    fn new(manifest: &Value) -> Self {
        common::register_objects();
        let dir = std::env::temp_dir().join(format!("runnel-partial-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("source.json"),
            serde_json::to_vec(manifest).unwrap(),
        )
        .unwrap();
        std::fs::write(
            dir.join("destination.json"),
            serde_json::to_vec(
                &json!({"type":"gcs","bucket":"bucket","prefix":"p","format":"avro",
                "write_mode":"append","schema":{"type":"object","additionalProperties":true}}),
            )
            .unwrap(),
        )
        .unwrap();
        Self {
            dir,
            config: json!({}),
        }
    }

    /// The connection's `config`.
    fn with_config(mut self, config: Value) -> Self {
        self.config = config;
        self
    }

    fn connection(&self, selected: &[&str]) -> Value {
        let streams: Vec<Value> = selected
            .iter()
            .map(|name| json!({"name":name,"sync_mode":"full_refresh"}))
            .collect();
        let mut connection = json!({"id":"partial","config":self.config});
        if !streams.is_empty() {
            connection["streams"] = Value::Array(streams);
        }
        connection
    }

    /// The source-only loader, as the smoke and the protocol commands use it.
    fn source_only(
        &self,
        selected: &[&str],
    ) -> Result<SourceExecutionConfiguration, ValidationFailure> {
        load_source_execution_with_ports(
            &self.dir.join("source.json"),
            self.connection(selected),
            &mut Api { seen: Vec::new() },
            &mut NoSecrets,
            &mut Step::default(),
            &Limits::default(),
        )
    }

    /// `runnel validate`'s loader.
    fn validate(
        &self,
        selected: &[&str],
    ) -> Result<runnel_core::ValidationReport, ValidationFailure> {
        std::fs::write(
            self.dir.join("connection.json"),
            serde_json::to_vec(&self.connection(selected)).unwrap(),
        )
        .unwrap();
        fixture_connection::load(
            &self.dir.join("source.json"),
            &self.dir.join("connection.json"),
            &self.dir.join("destination.json"),
        )
        .map(|loaded| loaded.report)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.dir).ok();
    }
}

fn run(configuration: &SourceExecutionConfiguration) -> (Vec<String>, BTreeMap<usize, Vec<Value>>) {
    let mut api = Api { seen: Vec::new() };
    let mut sink = Records::default();
    configuration
        .plan
        .execute(
            &mut api,
            &mut NoSecrets,
            &mut Step::default(),
            &mut sink,
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .expect("the scripted API answers every request");
    (api.seen, sink.0)
}

fn codes(failure: &ValidationFailure) -> Vec<&'static str> {
    failure.0.iter().map(|d| d.code).collect()
}

// A stream that fails for any cause is refused alone.

/// A stream whose bearer token is written into the manifest, which Runnel refuses.
fn leaky(name: &str, path: &str) -> Value {
    let mut leaky = stream(name, path);
    leaky["auth"] = json!({"type":"bearer","token":"abcdef0123456789"});
    leaky
}

/// A stream that passes every validation pass and does not compile: its page parameter and a
/// request parameter of its own are one query field.
fn colliding(name: &str, path: &str) -> Value {
    let mut colliding = stream(name, path);
    colliding["params"] = json!({"page": "1"});
    colliding["pagination"] =
        json!({"type":"page_number","page_param":"page","page_size":10,"start_page":1});
    colliding
}

/// A stream whose request body holds a date sliced with `[:-3]`, a form the compiler does not
/// read. Only the request rendering at the end of the compile finds it.
fn slicing(name: &str, path: &str) -> Value {
    let mut slicing = stream(name, path);
    slicing["method"] = json!("POST");
    slicing["body"] =
        json!({"since": "{{ stream_interval.start_time.strftime('%d/%m/%Y')[:-2] }}"});
    slicing["incremental"] = json!({"type":"datetime","cursor_field":"updated_at",
        "format":"%Y-%m-%dT%H:%M:%SZ","start":"2026-01-01T00:00:00Z"});
    slicing
}

fn dynamic(template: Value) -> Value {
    json!({"name":"dyn","instances":{"values":[{"name":"dyn_a"}]},"template":template})
}

#[test]
fn the_clean_stream_validates_and_runs_while_the_custom_paginator_stream_is_refused() {
    let fixture = Fixture::new(&manifest(
        vec![
            stream("clean", "/clean"),
            custom_auth("custom_paged", "/other"),
        ],
        json!({}),
    ));

    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the clean stream is accepted: {failure}"));
    let (seen, records) = run(&configuration);
    assert_eq!(
        seen,
        ["/clean"],
        "only the selected clean stream is requested"
    );
    assert_eq!(records.values().map(Vec::len).sum::<usize>(), 2);
    fixture
        .validate(&["clean"])
        .unwrap_or_else(|failure| panic!("validate accepts the clean stream: {failure}"));

    for failure in [
        fixture
            .source_only(&["custom_paged"])
            .err()
            .expect("refused"),
        fixture.validate(&["custom_paged"]).expect_err("refused"),
    ] {
        assert_eq!(
            codes(&failure),
            ["RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED"],
            "{failure}"
        );
        let diagnostic = &failure.0[0];
        assert!(
            diagnostic.path.contains("custom_paged"),
            "{}",
            diagnostic.path
        );
        assert!(
            diagnostic.path.contains("CustomAuthenticator")
                && diagnostic.path.contains("source_x.components.Auth"),
            "{}",
            diagnostic.path
        );
    }
}

#[test]
fn a_substream_whose_parent_is_custom_is_refused_with_its_parent_and_the_clean_stream_runs() {
    let parent = custom_auth("parents", "/other");
    let mut child = stream("children", "/other/{{ stream_partition.parent_id }}");
    child["partitions"] = json!({"resolve":{"parent_stream":"parents","parent_key":"id",
        "param":"parent_id","inject_into":"path"}});
    let fixture = Fixture::new(&manifest(
        vec![stream("clean", "/clean"), parent, child],
        json!({}),
    ));

    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the clean stream is accepted: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    for name in ["parents", "children"] {
        let failure = fixture.source_only(&[name]).err().expect("refused");
        assert_eq!(
            codes(&failure),
            ["RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED"],
            "{name}: {failure}"
        );
        assert!(
            failure.0[0].path.contains("CustomAuthenticator"),
            "{}",
            failure.0[0].path
        );
    }
}

#[test]
fn a_manifest_whose_every_stream_is_custom_is_still_refused_as_a_whole() {
    let fixture = Fixture::new(&manifest(
        vec![custom_auth("one", "/other"), custom_auth("two", "/other")],
        json!({}),
    ));
    for failure in [
        fixture.source_only(&["one"]).err().expect("refused"),
        fixture.validate(&["one"]).expect_err("refused"),
    ] {
        assert!(
            codes(&failure).contains(&"RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
            "{failure}"
        );
    }
}

#[test]
fn a_custom_authenticator_every_stream_shares_leaves_no_stream_supported() {
    // The manifest's own `auth` is the one every stream inherits.
    let fixture = Fixture::new(&manifest(
        vec![stream("one", "/clean"), stream("two", "/other")],
        json!({"auth": custom_authenticator()}),
    ));
    for failure in [
        fixture.source_only(&["one"]).err().expect("refused"),
        fixture.validate(&["two"]).expect_err("refused"),
    ] {
        assert!(
            codes(&failure).contains(&"RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
            "{failure}"
        );
        assert!(
            !codes(&failure).contains(&"RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED"),
            "no single stream is singled out: {failure}"
        );
    }
}

#[test]
fn a_dynamic_stream_declaration_with_a_custom_component_is_dropped() {
    let mut custom = stream("dyn_{{ instance.name }}", "/other");
    custom["auth"] = custom_authenticator();
    let fixture = Fixture::new(&manifest(
        vec![stream("clean", "/clean")],
        json!({"dynamic_streams":[dynamic(custom)]}),
    ));
    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the clean stream is accepted: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    fixture
        .validate(&["clean"])
        .unwrap_or_else(|failure| panic!("validate accepts the clean stream: {failure}"));
    // The same declaration without the Custom authenticator is expanded, so the drop is the cause.
    let fixture = Fixture::new(&manifest(
        vec![stream("clean", "/clean")],
        json!({"dynamic_streams":[dynamic(stream("dyn_{{ instance.name }}", "/other"))]}),
    ));
    fixture
        .source_only(&["dyn_dyn_a"])
        .unwrap_or_else(|failure| panic!("the dynamic stream expands: {failure}"));
}

#[test]
fn the_report_counts_and_names_the_ignored_streams() {
    let mut other = custom_auth("custom_extracted", "/other");
    other["auth"]["raw"]["class_name"] = json!("source_x.components.Rows");
    let fixture = Fixture::new(&manifest(
        vec![
            stream("clean", "/clean"),
            custom_auth("custom_paged", "/other"),
            other,
        ],
        json!({}),
    ));

    let report = fixture.validate(&["clean"]).expect("validates");
    assert_eq!(report.ignored_streams.count, 2);
    let names: Vec<&str> = report
        .ignored_streams
        .streams
        .iter()
        .map(|stream| stream.name.as_str())
        .collect();
    assert_eq!(names, ["custom_paged", "custom_extracted"]);
    assert_eq!(
        report.ignored_streams.streams[0].custom_component,
        "CustomAuthenticator (source_x.components.Auth)"
    );
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["ignored_streams"]["count"], 2);

    // The default selection of the source-only loader (no `streams:`) has the clean stream only.
    let configuration = fixture
        .source_only(&[])
        .expect("the default selection loads");
    assert_eq!(configuration.ignored_streams.count, 2);
    assert_eq!(run(&configuration).0, ["/clean"]);

    // A manifest with nothing ignored reports an empty list.
    let all_clean = Fixture::new(&manifest(vec![stream("clean", "/clean")], json!({})));
    assert_eq!(
        all_clean
            .validate(&["clean"])
            .unwrap()
            .ignored_streams
            .count,
        0
    );
}

#[test]
fn a_definition_shared_with_a_custom_component_ignores_each_stream_that_uses_it() {
    // The manifest's `auth` holds a Custom authenticator and two streams inherit it; the clean
    // stream states an `auth` of its own, so it does not reach the shared one.
    let mut clean = stream("clean", "/clean");
    clean["auth"] = json!({"type":"none"});
    let fixture = Fixture::new(&manifest(
        vec![
            clean,
            stream("paged_one", "/other"),
            stream("paged_two", "/other"),
        ],
        json!({"auth": custom_authenticator()}),
    ));

    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the clean stream is accepted: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    fixture
        .validate(&["clean"])
        .unwrap_or_else(|failure| panic!("validate accepts the clean stream: {failure}"));
    for name in ["paged_one", "paged_two"] {
        let failure = fixture.source_only(&[name]).err().expect("refused");
        assert_eq!(
            codes(&failure),
            ["RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED"],
            "{name}: {failure}"
        );
        assert!(
            failure.0[0].path.contains("CustomAuthenticator"),
            "{}",
            failure.0[0].path
        );
    }
}

#[test]
fn a_stream_with_a_blocked_secret_is_refused_alone_and_the_clean_stream_runs() {
    let fixture = Fixture::new(&manifest(
        vec![stream("clean", "/clean"), leaky("leaky", "/other")],
        json!({}),
    ));

    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the clean stream is accepted: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    let report = fixture
        .validate(&["clean"])
        .unwrap_or_else(|failure| panic!("validate accepts the clean stream: {failure}"));
    assert_eq!(report.ignored_streams.count, 1);
    assert_eq!(report.ignored_streams.streams[0].name, "leaky");

    for failure in [
        fixture.source_only(&["leaky"]).err().expect("refused"),
        fixture.validate(&["leaky"]).expect_err("refused"),
    ] {
        assert_eq!(
            codes(&failure),
            ["RNL-MANIFEST-STREAM-UNSUPPORTED"],
            "{failure}"
        );
        let path = &failure.0[0].path;
        assert!(
            path.contains("leaky") && path.contains("RNL-INLINE-SECRET"),
            "{path}"
        );
    }
}

#[test]
fn a_stream_that_does_not_compile_is_refused_alone_and_the_clean_stream_runs() {
    let fixture = Fixture::new(&manifest(
        vec![stream("clean", "/clean"), colliding("collides", "/other")],
        json!({}),
    ));
    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the clean stream is accepted: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    let report = fixture
        .validate(&["clean"])
        .unwrap_or_else(|failure| panic!("validate accepts the clean stream: {failure}"));
    assert_eq!(report.ignored_streams.count, 1);
    let ignored = &report.ignored_streams.streams[0];
    assert_eq!(ignored.name, "collides");
    assert_eq!(ignored.cause.as_str(), "compile_collision");
    assert_eq!(ignored.path, "/streams/1");
    for failure in [
        fixture.source_only(&["collides"]).err().expect("refused"),
        fixture.validate(&["collides"]).expect_err("refused"),
    ] {
        assert_eq!(
            codes(&failure),
            ["RNL-MANIFEST-STREAM-UNSUPPORTED"],
            "{failure}"
        );
        assert!(
            failure.0[0].path.contains("collides"),
            "{}",
            failure.0[0].path
        );
    }
}

#[test]
fn a_stream_whose_request_template_does_not_compile_is_refused_alone() {
    let fixture = Fixture::new(&manifest(
        vec![stream("clean", "/clean"), slicing("slices", "/other")],
        json!({}),
    ));
    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the clean stream is accepted: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    let report = fixture
        .validate(&["clean"])
        .unwrap_or_else(|failure| panic!("validate accepts the clean stream: {failure}"));
    assert_eq!(report.ignored_streams.count, 1);
    assert_eq!(report.ignored_streams.streams[0].name, "slices");
    assert_eq!(
        report.ignored_streams.streams[0].cause.as_str(),
        "interpolation"
    );
}

#[test]
fn the_report_names_the_cause_and_the_code_of_every_ignored_stream() {
    let fixture = Fixture::new(&manifest(
        vec![
            stream("clean", "/clean"),
            custom_auth("custom_paged", "/other"),
            leaky("leaky", "/other"),
            slicing("interpolated", "/other"),
        ],
        json!({}),
    ));
    let report = fixture.validate(&["clean"]).expect("the clean stream runs");
    assert_eq!(report.ignored_streams.count, 3);
    let json = serde_json::to_value(&report).unwrap();
    let ignored: BTreeMap<&str, (&str, &str)> = json["ignored_streams"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|stream| {
            (
                stream["name"].as_str().unwrap(),
                (
                    stream["cause"].as_str().unwrap(),
                    stream["code"].as_str().unwrap(),
                ),
            )
        })
        .collect();
    assert_eq!(
        ignored,
        BTreeMap::from([
            (
                "custom_paged",
                ("custom", "RNL-MANIFEST-COMPONENT-UNSUPPORTED")
            ),
            ("leaky", ("secret_placement", "RNL-INLINE-SECRET")),
            (
                "interpolated",
                ("interpolation", "RNL-MANIFEST-COMPONENT-UNSUPPORTED")
            ),
        ])
    );
    // The path is where the cause is, in the manifest once the Custom streams are out of it.
    let leaky_path = report
        .ignored_streams
        .streams
        .iter()
        .find(|stream| stream.name == "leaky")
        .unwrap()
        .path
        .clone();
    assert_eq!(
        leaky_path,
        "/streams/1/retriever/requester/authenticator/api_token"
    );
}

#[test]
fn a_manifest_whose_every_stream_fails_is_refused_whole_with_every_error() {
    let fixture = Fixture::new(&manifest(
        vec![leaky("one", "/other"), leaky("two", "/other")],
        json!({}),
    ));
    for failure in [
        fixture.source_only(&["one"]).err().expect("refused"),
        fixture.validate(&["one"]).expect_err("refused"),
    ] {
        assert!(codes(&failure).contains(&"RNL-INLINE-SECRET"), "{failure}");
        assert!(
            !codes(&failure).contains(&"RNL-MANIFEST-STREAM-UNSUPPORTED"),
            "no single stream is singled out: {failure}"
        );
    }
}

#[test]
fn a_defect_in_a_shared_part_refuses_the_manifest_even_when_a_stream_is_clean() {
    // Without the defect the same manifest loads, so the refusal below has that one cause.
    let control = Fixture::new(&manifest(vec![stream("clean", "/clean")], json!({})));
    assert!(control.source_only(&["clean"]).is_ok());
    assert!(control.validate(&["clean"]).is_ok());
    // The check names a stream that is not declared: every stream inherits that.
    let mut shared = manifest(vec![stream("clean", "/clean")], json!({}));
    shared["check"]["stream_names"] = json!(["clean", "not_declared"]);
    let fixture = Fixture::new(&shared);
    assert!(fixture.source_only(&["clean"]).is_err());
    assert!(fixture.validate(&["clean"]).is_err());
    // A leaky stream beside it does not change that.
    let mut shared = manifest(
        vec![stream("clean", "/clean"), leaky("leaky", "/other")],
        json!({}),
    );
    shared["check"]["stream_names"] = json!(["clean", "not_declared"]);
    let fixture = Fixture::new(&shared);
    assert!(fixture.source_only(&["clean"]).is_err());
    assert!(fixture.validate(&["clean"]).is_err());
}

// The config picks the branch of a selective `auth` before streams are judged.

/// Every stream shares one manifest `auth` that is selective: `none` is supported, `oauth` is a
/// raw `custom` authenticator.
fn selective_manifest() -> Value {
    manifest(
        vec![stream("clean", "/clean"), stream("other", "/other")],
        json!({
            "auth":{"type":"selective","selection_path":["auth_type"],
                "authenticators":{"none":{"type":"none"},"oauth":custom_authenticator()}},
            "config_schema":{"type":"object","additionalProperties":false,
                "properties":{"auth_type":{"type":"string"}}}
        }),
    )
}

#[test]
fn a_custom_branch_the_config_does_not_select_does_not_make_the_streams_unsupported() {
    let fixture = Fixture::new(&selective_manifest()).with_config(json!({"auth_type":"none"}));
    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the selected branch is supported: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    let report = fixture
        .validate(&["clean", "other"])
        .unwrap_or_else(|failure| panic!("validate accepts both streams: {failure}"));
    assert_eq!(report.ignored_streams.count, 0);

    // The branch that is Custom, selected: every stream reaches it.
    let fixture = Fixture::new(&selective_manifest()).with_config(json!({"auth_type":"oauth"}));
    for failure in [
        fixture.source_only(&["clean"]).err().expect("refused"),
        fixture.validate(&["clean"]).expect_err("refused"),
    ] {
        assert!(
            codes(&failure).contains(&"RNL-MANIFEST-COMPONENT-UNSUPPORTED"),
            "{failure}"
        );
    }
    // No selection in the config: nothing says which branch runs, so the Custom one counts.
    let fixture = Fixture::new(&selective_manifest()).with_config(json!({}));
    assert!(fixture.source_only(&["clean"]).is_err());
}

#[test]
fn an_unsupported_branch_the_config_does_not_select_does_not_matter_either() {
    let mut selective = selective_manifest();
    let branches = &mut selective["auth"]["authenticators"];
    branches.as_object_mut().unwrap().remove("oauth");
    branches["weird"] = json!({"type":"custom","raw":{"type":"NotAnAuthenticator"}});
    let fixture = Fixture::new(&selective).with_config(json!({"auth_type":"none"}));
    let configuration = fixture
        .source_only(&["clean"])
        .unwrap_or_else(|failure| panic!("the selected branch is supported: {failure}"));
    assert_eq!(run(&configuration).0, ["/clean"]);
    fixture
        .validate(&["clean", "other"])
        .unwrap_or_else(|failure| panic!("validate accepts both streams: {failure}"));
    // Selecting the unsupported branch leaves every stream with it: the manifest is refused.
    let fixture = Fixture::new(&selective).with_config(json!({"auth_type":"weird"}));
    assert!(fixture.source_only(&["clean"]).is_err());
}
