//! The shape of a serve project, read without loading the documents it lists.
use super::*;

fn document(yaml: &str) -> Map<String, Value> {
    match serde_saphyr::from_str::<Value>(yaml).unwrap() {
        Value::Object(map) => map,
        other => panic!("not a mapping: {other}"),
    }
}

fn codes(failure: ValidationFailure) -> Vec<(&'static str, String)> {
    failure
        .0
        .into_iter()
        .map(|diagnostic| (diagnostic.code, diagnostic.path))
        .collect()
}

const MINIMAL: &str = "api_version: runnel/v1
kind: serve
limits: {max_concurrent_runs: 2}
connections:
  - connection: a/connection.yaml
";

#[test]
fn a_minimal_project_takes_the_defaults() {
    let (limits, classes, listed) = parse(&document(MINIMAL), Path::new("/srv")).unwrap();
    assert_eq!(
        limits,
        ProcessLimits {
            max_concurrent_runs: 2,
            memory_bytes: None,
            shutdown: Duration::from_secs(DEFAULT_SHUTDOWN_SECONDS),
        }
    );
    assert_eq!(classes, BTreeMap::from([(DEFAULT_CLASS.to_owned(), 2)]));
    assert_eq!(
        listed,
        [ListedEntry {
            connection: PathBuf::from("/srv/a/connection.yaml"),
            class: DEFAULT_CLASS.to_owned(),
            sha256: None,
            after: None,
            stage: None,
        }]
    );
}

#[test]
fn classes_limits_and_pins_are_read() {
    let pin = "AB".repeat(32);
    let yaml = format!(
        "api_version: runnel/v1
kind: serve
limits: {{max_concurrent_runs: 4, memory_bytes: 1073741824, shutdown_seconds: 60}}
classes: {{backfill: {{max_concurrent_runs: 1}}}}
connections:
  - connection: a.yaml
  - connection: b.yaml
    class: backfill
    sha256: {pin}
"
    );
    let (limits, classes, listed) = parse(&document(&yaml), Path::new("")).unwrap();
    assert_eq!(limits.memory_bytes, Some(1 << 30));
    assert_eq!(limits.shutdown, Duration::from_secs(60));
    assert_eq!(classes["backfill"], 1);
    assert_eq!(classes[DEFAULT_CLASS], 4);
    assert_eq!(listed[1].class, "backfill");
    assert_eq!(
        listed[1].sha256.as_deref(),
        Some(pin.to_ascii_lowercase().as_str())
    );
}

#[test]
fn a_wrong_shape_is_refused_at_its_path() {
    let cases = [
        (MINIMAL.replace("kind: serve", "kind: connection"), "/kind"),
        (
            MINIMAL.replace("api_version: runnel/v1", "api_version: runnel/v2"),
            "/api_version",
        ),
        (format!("{MINIMAL}schedule: '* * * * *'\n"), "/schedule"),
        (
            MINIMAL.replace("{max_concurrent_runs: 2}", "{max_concurrent_runs: 0}"),
            "/limits/max_concurrent_runs",
        ),
        (
            MINIMAL.replace("{max_concurrent_runs: 2}", "{max_concurrent_runs: 65}"),
            "/limits/max_concurrent_runs",
        ),
        (
            MINIMAL.replace(
                "{max_concurrent_runs: 2}",
                "{max_concurrent_runs: 2, shutdown_seconds: 3601}",
            ),
            "/limits/shutdown_seconds",
        ),
        (
            MINIMAL.replace("{max_concurrent_runs: 2}", "{runs: 2}"),
            "/limits/runs",
        ),
        (
            MINIMAL.replace("  - connection: a/connection.yaml\n", ""),
            "/connections",
        ),
        (
            MINIMAL.replace(
                "connection: a/connection.yaml",
                "{connection: a.yaml, every: 30}",
            ),
            "/connections/0/every",
        ),
        (
            MINIMAL.replace(
                "connection: a/connection.yaml",
                "{connection: a.yaml, sha256: abc}",
            ),
            "/connections/0/sha256",
        ),
        (
            MINIMAL.replace(
                "connection: a/connection.yaml",
                "{connection: a.yaml, after: ''}",
            ),
            "/connections/0/after",
        ),
        (
            MINIMAL.replace(
                "connection: a/connection.yaml",
                "{connection: a.yaml, after: [b]}",
            ),
            "/connections/0/after",
        ),
    ];
    for (yaml, path) in cases {
        let failure = parse(&document(&yaml), Path::new("")).err().unwrap();
        assert_eq!(codes(failure), [(SHAPE, path.to_owned())], "{yaml}");
    }
}

#[test]
fn a_class_above_the_process_cap_or_an_unknown_class_is_refused() {
    let over = MINIMAL.replace(
        "connections:",
        "classes: {backfill: {max_concurrent_runs: 3}}\nconnections:",
    );
    let failure = parse(&document(&over), Path::new("")).err().unwrap();
    assert_eq!(
        codes(failure),
        [("RNL-SERVE-CLASS-INVALID", "/classes/backfill".to_owned())]
    );
    let badly_named = MINIMAL.replace(
        "connections:",
        "classes: {Backfill: {max_concurrent_runs: 1}}\nconnections:",
    );
    let failure = parse(&document(&badly_named), Path::new("")).err().unwrap();
    assert_eq!(failure.0[0].code, "RNL-SERVE-CLASS-INVALID");
    let unknown = MINIMAL.replace(
        "connection: a/connection.yaml",
        "{connection: a.yaml, class: backfill}",
    );
    let failure = parse(&document(&unknown), Path::new("")).err().unwrap();
    assert_eq!(
        codes(failure),
        [("RNL-SERVE-CLASS-UNKNOWN", "/connections/0/class".to_owned())]
    );
}

#[test]
fn a_missing_or_unreadable_file_is_refused_as_a_shape_error() {
    let load: &Loader = &|_| unreachable!("nothing is listed");
    let failure = read(
        Path::new("/nonexistent/serve.yaml"),
        load,
        &ResourceArgs::default(),
    )
    .err()
    .unwrap();
    assert_eq!(failure.0[0].code, SHAPE);
}

#[test]
fn after_is_read_from_its_entry() {
    let yaml = MINIMAL.replace(
        "connection: a/connection.yaml",
        "{connection: derived.yaml, after: raw}",
    );
    let (_, _, listed) = parse(&document(&yaml), Path::new("")).unwrap();
    assert_eq!(listed[0].after.as_deref(), Some("raw"));
}

/// A Sluice entry, which needs no loaded configuration, on its own timer or after `after`.
fn sluice_entry(id: &str, after: Option<&str>) -> ProjectEntry {
    ProjectEntry {
        connection: PathBuf::from(format!("{id}.yaml")),
        class: DEFAULT_CLASS.to_owned(),
        sha256: None,
        runner: EntryRunner::Sluice(TransformEntry {
            connection_id: id.to_owned(),
            stage: None,
            connection_sha256: "00".repeat(32),
        }),
        trigger: after.map_or(
            Trigger::Every {
                cadence: Duration::from_secs(60),
                phase: Duration::ZERO,
            },
            |after| Trigger::After(after.to_owned()),
        ),
    }
}

fn chain_codes(entries: Vec<ProjectEntry>) -> Vec<(&'static str, String)> {
    let project = ServeProject {
        limits: ProcessLimits {
            max_concurrent_runs: 2,
            memory_bytes: None,
            shutdown: Duration::from_secs(DEFAULT_SHUTDOWN_SECONDS),
        },
        classes: BTreeMap::from([(DEFAULT_CLASS.to_owned(), 2)]),
        entries,
    };
    let mut errors = Vec::new();
    check_entries(&project, &mut errors);
    codes(ValidationFailure(errors))
}

#[test]
fn a_chain_of_three_after_links_is_accepted() {
    let found = chain_codes(vec![
        sluice_entry("raw", None),
        sluice_entry("derived", Some("raw")),
        sluice_entry("enriched", Some("derived")),
        sluice_entry("report", Some("enriched")),
        sluice_entry("other-derived", Some("raw")),
    ]);
    assert_eq!(found, []);
}

#[test]
fn an_unknown_a_looping_or_a_too_long_chain_is_refused() {
    assert_eq!(
        chain_codes(vec![sluice_entry("derived", Some("raw"))]),
        [("RNL-SERVE-AFTER-UNKNOWN", "/connections/0/after".to_owned())]
    );
    assert_eq!(
        chain_codes(vec![sluice_entry("derived", Some("derived"))]),
        [("RNL-SERVE-AFTER-CYCLE", "/connections/0/after".to_owned())]
    );
    assert_eq!(
        chain_codes(vec![
            sluice_entry("a", Some("b")),
            sluice_entry("b", Some("a")),
        ]),
        [
            ("RNL-SERVE-AFTER-CYCLE", "/connections/0/after".to_owned()),
            ("RNL-SERVE-AFTER-CYCLE", "/connections/1/after".to_owned()),
        ]
    );
    assert_eq!(
        chain_codes(vec![
            sluice_entry("raw", None),
            sluice_entry("one", Some("raw")),
            sluice_entry("two", Some("one")),
            sluice_entry("three", Some("two")),
            sluice_entry("four", Some("three")),
        ]),
        [(
            "RNL-SERVE-AFTER-DEPTH-EXCEEDED",
            "/connections/4/after".to_owned()
        )]
    );
}

#[test]
fn chain_depth_counts_the_links_to_a_timed_connection() {
    let upstream = BTreeMap::from([("b", "a"), ("c", "b")]);
    assert_eq!(chain_depth("a", &upstream), Some(0));
    assert_eq!(chain_depth("c", &upstream), Some(2));
    assert_eq!(chain_depth("x", &BTreeMap::from([("x", "x")])), None);
}

/// A Connection document with a `sluice` block is read, not loaded: the loader is never called,
/// and its ID, digest and cadence come from the document itself.
#[test]
fn a_transform_connection_is_read_without_the_loader() {
    let dir = std::env::temp_dir().join(format!("runnel-serve-project-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let connection = dir.join("derived.yaml");
    let text = "api_version: runnel/v1\nkind: connection\nid: example-derived\nschedule: \"* * * * *\"\ninterval_seconds: 30\nsource:\n  manifest: origin\ndestination:\n  manifest: local\n  config:\n    path: out\n    format: parquet\nstreams:\n  - name: items\n    sync_mode: incremental\nsluice:\n  outputs:\n    items_clean: {sql: items.sql, primary_key: [id]}\n";
    std::fs::write(&connection, text).unwrap();
    let load: &Loader = &|_| unreachable!("a transform connection is not loaded");
    let (runner, trigger) = load_entry(0, &connection, None, None, load).unwrap();
    let EntryRunner::Sluice(transform) = runner else {
        panic!("a transform connection runs in Sluice");
    };
    assert_eq!(transform.connection_id, "example-derived");
    assert_eq!(
        transform.connection_sha256,
        runnel_core::digest::sha256_hex(text.as_bytes())
    );
    assert_eq!(
        trigger,
        Trigger::Every {
            cadence: Duration::from_secs(30),
            phase: Duration::ZERO
        }
    );
    let (_, trigger) = load_entry(0, &connection, Some("raw".into()), None, load).unwrap();
    assert_eq!(trigger, Trigger::After("raw".into()));
    assert_eq!(
        transform_connection_id(&connection).as_deref(),
        Some("example-derived")
    );
    std::fs::write(&connection, text.replace("example-derived", "Not An Id")).unwrap();
    let failure = load_entry(3, &connection, None, None, load).err().unwrap();
    assert_eq!(
        codes(failure),
        [(TRANSFORM_INVALID, "/connections/3".to_owned())]
    );
    std::fs::write(
        &connection,
        text.replace("interval_seconds: 30", "interval_seconds: 7"),
    )
    .unwrap();
    let failure = load_entry(1, &connection, None, None, load).err().unwrap();
    assert_eq!(
        codes(failure),
        [(
            "RNL-INTERVAL-SECONDS-INVALID",
            "/connections/1/interval_seconds".to_owned()
        )]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_entry_that_names_a_stage_runs_that_stage_of_an_extraction() {
    let dir = std::env::temp_dir().join(format!("runnel-serve-stage-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let connection = dir.join("pokemon.yaml");
    let text = "api_version: runnel/v1\nkind: connection\nid: pokemon\ninterval_seconds: 60\nsource: source.yaml\ndestination: destination.yaml\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\nsluice:\n  pokemon-sluice:\n    inputs: [{stream: pokemon}]\n";
    std::fs::write(&connection, text).unwrap();
    let load: &Loader = &|_| unreachable!("a stage is not loaded by the process");
    let (runner, trigger) = load_entry(
        0,
        &connection,
        Some("pokemon".into()),
        Some("pokemon-sluice".into()),
        load,
    )
    .unwrap();
    let EntryRunner::Sluice(transform) = runner else {
        panic!("a stage runs in Sluice");
    };
    assert_eq!(transform.connection_id, "pokemon-sluice");
    assert_eq!(transform.stage.as_deref(), Some("pokemon-sluice"));
    assert_eq!(trigger, Trigger::After("pokemon".into()));
    assert_eq!(
        transform_stage_id(&connection, "pokemon-sluice").as_deref(),
        Some("pokemon-sluice")
    );
    // A stage the Connection does not hold is refused at the entry's stage.
    let failure = load_entry(2, &connection, None, Some("nope".into()), load)
        .err()
        .unwrap();
    assert_eq!(
        codes(failure),
        [("RNL-STAGE-NOT-FOUND", "/connections/2/stage".to_owned())]
    );
}

#[test]
fn a_stage_key_is_read_from_its_entry() {
    let listed = parse(
        &document(
            "api_version: runnel/v1\nkind: serve\nlimits: {max_concurrent_runs: 2}\nconnections:\n  - {connection: a.yaml, stage: a-sluice, after: a}\n",
        ),
        Path::new("/srv"),
    )
    .unwrap()
    .2;
    assert_eq!(listed[0].stage.as_deref(), Some("a-sluice"));
}
