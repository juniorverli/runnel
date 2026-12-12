//! The `taxonomy.proposed` event of a drift draft, through the shared events path to a Pub/Sub
//! service on the loopback address, offline. The connection's destination is a GCS destination with an
//! `events` block, validated offline; the stats live in a local store, which is where the check reads
//! them. The drift check acts once, so the topic receives one message.
#![cfg(feature = "events")]

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use fixture::{Memo, Ops, Settings, World};
use runnel_enrich::stats::{ClassificationStats, OperationRunStats, Suggestion};
use runnel_enrich_cli::stats;
use runnel_enrich_cli::store::ResultStore;
use runnel_enrich_cli::taxonomy::drift::{
    self, EVENT_TYPE, Event, Settings as DriftSettings, Status,
};
use runnel_enrich_cli::taxonomy::select;
use runnel_enrich_cli::validate::{ValidateArgs, check};
use runnel_gcp_auth::{BigQueryAccessToken, GoogleAuthError, GoogleTokenPort};
use runnel_local::LocalObjectStore;
use runnel_pubsub::PubSubPublisher;
use serde_json::{Value, json};
use tiny_http::{Response, Server, StatusCode};

const TOPIC: &str = "projects/example-project/topics/taxonomy-events";
const SOURCE: &str = "urn:runnel:example-org:connections:surveys-topic";
const APPROVED: &str = "api_version: enrich/v1
kind: taxonomy
name: growth-topic
version: 2
status: approved
approved:
  by: owner
  at: 2026-11-01T00:00:00Z
labels:
  - id: permit_card
    description: Permit card questions.
";

struct Token;

impl GoogleTokenPort for Token {
    fn access_token(&mut self, _: Duration) -> Result<BigQueryAccessToken, GoogleAuthError> {
        BigQueryAccessToken::from_value("loopback-token")
    }
}

/// One request the fake Pub/Sub service received.
#[derive(Clone, Debug)]
struct Seen {
    path: String,
    body: Value,
}

type Log = Arc<Mutex<Vec<Seen>>>;

/// A fake service that acknowledges every message of every request until it is dropped.
fn serve() -> (String, Log) {
    let server = Server::http("127.0.0.1:0").expect("bind a loopback listener");
    let endpoint = format!("http://{}", server.server_addr());
    let log: Log = Arc::default();
    let record = log.clone();
    thread::spawn(move || {
        while let Ok(mut request) = server.recv() {
            let mut bytes = Vec::new();
            request.as_reader().read_to_end(&mut bytes).expect("a body");
            let body: Value = serde_json::from_slice(&bytes).expect("a JSON body");
            let count = body["messages"].as_array().map_or(0, Vec::len);
            record.lock().expect("log").push(Seen {
                path: request.url().to_owned(),
                body,
            });
            let ids: Vec<String> = (0..count).map(|i| format!("id-{i}")).collect();
            let _ = request.respond(
                Response::from_string(json!({"messageIds": ids}).to_string())
                    .with_status_code(StatusCode(200)),
            );
        }
    });
    (endpoint, log)
}

fn drifted_stats(run: &str) -> OperationRunStats {
    OperationRunStats {
        table: "memo_enrichment".to_owned(),
        operation: "growth_topic".to_owned(),
        run_id: run.to_owned(),
        day: "2026-11-20".to_owned(),
        at: "2026-11-20T08:00:00Z".to_owned(),
        provider_calls: 10,
        cache_hits: 0,
        input_tokens: 10_000,
        output_tokens: 1_000,
        cost_usd: 0.01,
        items: 10,
        classification: Some(ClassificationStats {
            taxonomy_version: "growth-topic@2".to_owned(),
            classified: 10,
            labels: BTreeMap::from([("permit_card".to_owned(), 6), ("other".to_owned(), 4)]),
            other: 4,
            suggestions: vec![Suggestion {
                text: "Waiting fee".to_owned(),
                count: 4,
            }],
            suggestions_digest: "sha256:00".to_owned(),
        }),
    }
}

/// The documents of a connection whose destination is a GCS destination with an `events` block.
fn world(name: &str, with_events: bool) -> (World, std::path::PathBuf) {
    let world = World::new(name);
    world.publish_origin("origin-1", &[Memo::stored("r00")]);
    std::fs::create_dir_all(world.dir.join("taxonomies")).unwrap();
    std::fs::write(world.dir.join("taxonomies/growth-topic.yaml"), APPROVED).unwrap();
    let mut settings = Settings::new("surveys-topic", "http://127.0.0.1:9");
    settings.ops = Ops::Smart;
    let connection = world.write_connection(&settings);
    if with_events {
        let text = std::fs::read_to_string(&connection).unwrap();
        let events = format!(
            "  events:\n    topic: {TOPIC}\n    source: \"{SOURCE}\"\n    key: \"{{{{ record['survey_id'] }}}}\"\n"
        );
        let before = text.clone();
        let text = text.replace(
            "output:\n  write_mode: append_deduped\n",
            &format!("output:\n  write_mode: append_deduped\n{events}"),
        );
        assert_ne!(text, before, "the events block is added to the output");
        std::fs::write(&connection, text).unwrap();
    }
    // The connection writes to a GCS destination here; nothing opens it.
    let text = std::fs::read_to_string(&connection).unwrap();
    let local = format!(
        "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
        world.destination().display()
    );
    assert!(text.contains(&local), "{text}");
    std::fs::write(
        &connection,
        text.replace(
            &local,
            "destination:\n  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: parquet\n",
        ),
    )
    .unwrap();
    (world, connection)
}

fn store(world: &World) -> ResultStore<LocalObjectStore> {
    let dir = world.dir.join("store");
    ResultStore::new(LocalObjectStore::new(dir).expect("a store"), "")
}

#[test]
fn one_proposed_taxonomy_sends_one_event_through_the_shared_events_path() {
    let (world, connection) = world("drift-event", true);
    let valid = check(&ValidateArgs {
        connection: Some(connection),
        ..ValidateArgs::default()
    })
    .unwrap_or_else(|failure| panic!("{failure}"));
    let target = select(&valid.block, None, None).unwrap_or_else(|_| panic!("a target"));
    let approved = valid
        .files
        .taxonomies
        .get(&("memo_enrichment".to_owned(), "growth_topic".to_owned()))
        .expect("the approved taxonomy");
    let store = store(&world);
    stats::write_run(&store, "surveys-topic", &[drifted_stats("run-1")]).unwrap();
    let (endpoint, log) = serve();
    let announcer_endpoint = endpoint.clone();
    let mut announce = move |loaded: &runnel_core::ValidatedConfiguration,
                             key: &str,
                             version: &str,
                             data: &Value| {
        let mut publisher = PubSubPublisher::loopback(&announcer_endpoint, Token)
            .expect("a loopback endpoint")
            .with_backoff(Duration::from_millis(1));
        runnel_runtime::events::announce_with(
            loaded,
            EVENT_TYPE,
            key,
            version,
            data,
            &mut publisher,
        )
        .map(|sent| sent == runnel_runtime::events::Announced::Sent)
        .map_err(|error| error.code().to_owned())
    };
    let settings = DriftSettings {
        drift: runnel_enrich::Drift {
            other_threshold: 0.15,
            window_days: 7,
            min_items: 10,
        },
        max_labels: 20,
    };
    let now = Utc.with_ymd_and_hms(2026, 11, 21, 9, 0, 0).unwrap();

    let first = drift::check(
        &valid.loaded,
        &target,
        approved,
        &store,
        settings,
        now,
        &mut announce,
    )
    .unwrap_or_else(|d| panic!("{d}"));
    assert_eq!(first.status, Status::Proposed);
    assert_eq!(first.event, Event::Sent);
    assert_eq!(first.next_version, 3);

    let seen = log.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "one publish request");
    assert_eq!(
        seen[0].path,
        "/v1/projects/example-project/topics/taxonomy-events:publish"
    );
    let messages = seen[0].body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1, "one message");
    let attributes = &messages[0]["attributes"];
    assert_eq!(attributes["ce-type"], "taxonomy.proposed");
    assert_eq!(attributes["ce-source"], SOURCE);
    assert_eq!(attributes["ce-specversion"], "1.0");
    assert_eq!(attributes["content-type"], "application/json");
    assert_eq!(attributes["ce-id"].as_str().map(str::len), Some(64));
    use base64::Engine as _;
    let data: Value = serde_json::from_slice(
        &base64::engine::general_purpose::STANDARD
            .decode(messages[0]["data"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(data["event_type"], "taxonomy.proposed");
    assert_eq!(data["connection"], "surveys-topic");
    assert_eq!(data["taxonomy"], "growth-topic");
    assert_eq!(
        (data["version"].as_u64(), data["parent_version"].as_u64()),
        (Some(3), Some(2))
    );
    assert_eq!(data["reason"], "drift");
    assert!((data["other_rate"].as_f64().unwrap() - 0.4).abs() < 1e-9);
    assert_eq!(data["items"], 10);
    assert_eq!(
        data["draft"],
        "enrich/surveys-topic/taxonomies/growth-topic/v3.draft.yaml"
    );
    assert!(!data.to_string().contains("Waiting"), "no text of any item");

    // The draft is there once, and a second check neither writes nor sends.
    let again = drift::check(
        &valid.loaded,
        &target,
        approved,
        &store,
        settings,
        now,
        &mut announce,
    )
    .unwrap_or_else(|d| panic!("{d}"));
    assert_eq!((again.status, again.event), (Status::Exists, Event::NotDue));
    assert_eq!(log.lock().unwrap().len(), 1, "no second event");
}

#[test]
fn a_topic_that_refuses_the_event_is_reported_and_the_draft_stays() {
    let (world, connection) = world("drift-event-down", true);
    let valid = check(&ValidateArgs {
        connection: Some(connection),
        ..ValidateArgs::default()
    })
    .unwrap_or_else(|failure| panic!("{failure}"));
    let target = select(&valid.block, None, None).unwrap_or_else(|_| panic!("a target"));
    let approved = valid
        .files
        .taxonomies
        .get(&("memo_enrichment".to_owned(), "growth_topic".to_owned()))
        .unwrap();
    let store = store(&world);
    stats::write_run(&store, "surveys-topic", &[drifted_stats("run-1")]).unwrap();
    // Nothing listens on this port.
    let mut announce =
        |loaded: &runnel_core::ValidatedConfiguration, key: &str, version: &str, data: &Value| {
            let mut publisher = PubSubPublisher::loopback("http://127.0.0.1:9", Token)
                .expect("a loopback endpoint")
                .with_backoff(Duration::from_millis(1));
            runnel_runtime::events::announce_with(
                loaded,
                EVENT_TYPE,
                key,
                version,
                data,
                &mut publisher,
            )
            .map(|sent| sent == runnel_runtime::events::Announced::Sent)
            .map_err(|error| error.code().to_owned())
        };
    let settings = DriftSettings {
        drift: runnel_enrich::Drift {
            other_threshold: 0.15,
            window_days: 7,
            min_items: 10,
        },
        max_labels: 20,
    };
    let now = Utc.with_ymd_and_hms(2026, 11, 21, 9, 0, 0).unwrap();
    let checked = drift::check(
        &valid.loaded,
        &target,
        approved,
        &store,
        settings,
        now,
        &mut announce,
    )
    .unwrap_or_else(|d| panic!("{d}"));
    assert_eq!(checked.status, Status::Proposed);
    assert!(
        matches!(checked.event, Event::Failed(_)),
        "{:?}",
        checked.event
    );
    assert!(
        store.read_object(&checked.store_object).unwrap().is_some(),
        "the draft stays"
    );
}

#[test]
fn a_destination_without_an_events_block_sends_nothing() {
    let (world, connection) = world("drift-event-none", false);
    let valid = check(&ValidateArgs {
        connection: Some(connection),
        ..ValidateArgs::default()
    })
    .unwrap_or_else(|failure| panic!("{failure}"));
    let target = select(&valid.block, None, None).unwrap_or_else(|_| panic!("a target"));
    let approved = valid
        .files
        .taxonomies
        .get(&("memo_enrichment".to_owned(), "growth_topic".to_owned()))
        .unwrap();
    let store = store(&world);
    stats::write_run(&store, "surveys-topic", &[drifted_stats("run-1")]).unwrap();
    let (endpoint, log) = serve();
    let mut announce = move |loaded: &runnel_core::ValidatedConfiguration,
                             key: &str,
                             version: &str,
                             data: &Value| {
        let mut publisher = PubSubPublisher::loopback(&endpoint, Token).expect("loopback");
        runnel_runtime::events::announce_with(
            loaded,
            EVENT_TYPE,
            key,
            version,
            data,
            &mut publisher,
        )
        .map(|sent| sent == runnel_runtime::events::Announced::Sent)
        .map_err(|error| error.code().to_owned())
    };
    let settings = DriftSettings {
        drift: runnel_enrich::Drift {
            other_threshold: 0.15,
            window_days: 7,
            min_items: 10,
        },
        max_labels: 20,
    };
    let now = Utc.with_ymd_and_hms(2026, 11, 21, 9, 0, 0).unwrap();
    let checked = drift::check(
        &valid.loaded,
        &target,
        approved,
        &store,
        settings,
        now,
        &mut announce,
    )
    .unwrap_or_else(|d| panic!("{d}"));
    assert_eq!(
        (checked.status, checked.event),
        (Status::Proposed, Event::NotConfigured)
    );
    assert!(log.lock().unwrap().is_empty());
}
