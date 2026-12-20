use super::*;
use runnel_core::commit::{CasResult, VersionedObject, pointer_path, view_segment_path};
use runnel_core::digest::sha256_hex;
use runnel_core::mapping::schema_document_identity;
use std::collections::BTreeMap;

const ORIGIN: &str = "origin";
/// An origin control store: one pointer that each test republishes, and the immutable objects the
/// pointer names (view segments and output objects). `read_output` verifies a reference the way
/// the store adapter does, and fails with `InvalidPreparedOutput` on a mismatch.
#[derive(Default)]
struct Origin {
    pointer: Option<Vec<u8>>,
    generation: u64,
    objects: BTreeMap<String, VersionedObject>,
    /// Output reads the origin served, so a test can show a refusal came before any read.
    output_reads: usize,
}

impl CommitControlPort for Origin {
    fn read(
        &mut self,
        path: &str,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if path == pointer_path(ORIGIN) {
            return Ok(self.pointer.clone().map(|bytes| VersionedObject {
                bytes,
                generation: self.generation,
            }));
        }
        Ok(self.objects.get(path).cloned())
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.output_reads += 1;
        let stored = self
            .objects
            .get(&object.path)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if stored.generation != object.generation
            || stored.bytes.len() as u64 != object.bytes
            || sha256_hex(&stored.bytes) != object.sha256
            || stored.bytes.len() > max_bytes
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(stored.bytes.clone())
    }

    fn create_immutable(
        &mut self,
        _path: &str,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _path: &str,
        _expected_generation: Option<u64>,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

/// Publish the origin's `surveys` view as `objects`, oldest first, under a new pointer generation.
/// Identities are digests, as the commit protocol writes them.
fn publish(origin: &mut Origin, objects: &[ObjectRef]) {
    let identity = json!({"schema": "c".repeat(64), "format": "d".repeat(64)});
    let pointer = json!({
        "schema_version": 1,
        "streams": {r#"[null,"surveys"]"#: {"identity": identity, "objects": objects}},
    });
    origin.pointer = Some(serde_json::to_vec(&pointer).unwrap());
    origin.generation += 1;
}

/// An origin object for `run` with the given digest, holding the rows `ids` once each.
fn object(run: &str, digest: u64, ids: &[u64], rows: &mut BTreeMap<String, Vec<u64>>) -> ObjectRef {
    let path = format!("staging/{ORIGIN}/{run}/attempt/part.avro");
    rows.insert(path.clone(), ids.to_vec());
    ObjectRef {
        path,
        generation: digest,
        sha256: format!("{digest:064x}"),
        bytes: 1,
        records: ids.len() as u64,
    }
}

/// The rows the origin's object holds. They keep the origin's `_runnel_*` columns.
fn rows_of(
    rows: &BTreeMap<String, Vec<u64>>,
    object: &ObjectRef,
) -> Result<Vec<Value>, ExecutionError> {
    Ok(rows[&object.path]
        .iter()
        .map(|id| {
            json!({
                "_runnel_raw_id": id,
                "_runnel_origin_path": object.path,
                "value": id * 10,
            })
        })
        .collect())
}

fn raw_ids(page: &[Value]) -> Vec<u64> {
    page.iter()
        .map(|row| row["_runnel_raw_id"].as_u64().unwrap())
        .collect()
}

/// One run: read what `cursor` has not consumed. Returns the rows it emitted and the cursor it
/// would commit with them.
fn run(
    origin: &mut Origin,
    rows: &BTreeMap<String, Vec<u64>>,
    cursor: Option<&ViewCursor>,
    decoded: &mut Vec<String>,
) -> (Vec<Value>, ViewCursor) {
    let mut emitted = Vec::new();
    let next = read_new_records(
        origin,
        ORIGIN,
        "surveys",
        cursor,
        |_, _, object| {
            decoded.push(object.path.clone());
            rows_of(rows, object)
        },
        |page| {
            emitted.extend_from_slice(page);
            Ok(())
        },
        |_, _| Ok(()),
    )
    .unwrap()
    .expect("the origin publishes the stream");
    (emitted, next)
}

#[test]
fn three_origin_commits_are_each_read_once_and_the_cursor_follows_them() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let mut objects = Vec::new();
    let mut committed = Vec::new();
    let mut decoded = Vec::new();
    let mut cursor: Option<ViewCursor> = None;
    for (digest, (name, ids)) in [("r1", vec![1, 2]), ("r2", vec![3]), ("r3", vec![4, 5])]
        .into_iter()
        .enumerate()
    {
        objects.push(object(name, digest as u64 + 1, &ids, &mut rows));
        publish(&mut origin, &objects);
        let (emitted, next) = run(&mut origin, &rows, cursor.as_ref(), &mut decoded);
        // The run commits: its rows and its cursor persist together.
        committed.extend(raw_ids(&emitted));
        assert_eq!(
            emitted[0]["_runnel_origin_path"],
            json!(objects.last().unwrap().path)
        );
        cursor = Some(next);
    }
    assert_eq!(committed, [1, 2, 3, 4, 5]);
    let expected: Vec<String> = objects.iter().map(|object| object.path.clone()).collect();
    assert_eq!(decoded, expected, "each origin object is decoded once");
}

#[test]
fn an_interrupted_run_neither_loses_nor_repeats_what_it_committed() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let first = object("r1", 1, &[1, 2], &mut rows);
    publish(&mut origin, std::slice::from_ref(&first));
    let mut decoded = Vec::new();
    let (emitted, committed_cursor) = run(&mut origin, &rows, None, &mut decoded);
    let mut committed = raw_ids(&emitted);

    let second = object("r2", 2, &[3], &mut rows);
    publish(&mut origin, &[first.clone(), second.clone()]);
    // This run emits its rows, then dies before the commit: the cursor it would write is lost.
    let (lost, _never_committed) = run(&mut origin, &rows, Some(&committed_cursor), &mut decoded);
    assert_eq!(raw_ids(&lost), [3]);

    // The next run starts from the last committed cursor and reads the same object again.
    let (emitted, cursor) = run(&mut origin, &rows, Some(&committed_cursor), &mut decoded);
    committed.extend(raw_ids(&emitted));
    assert_eq!(committed, [1, 2, 3]);

    // After the commit nothing is read again.
    let (idle, _) = run(&mut origin, &rows, Some(&cursor), &mut decoded);
    assert!(idle.is_empty());
}

#[test]
fn a_compacted_origin_adds_no_duplicate_rows_once_the_destination_deduplicates() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let a = object("r1", 1, &[1, 2], &mut rows);
    let b = object("r2", 2, &[3], &mut rows);
    publish(&mut origin, &[a.clone(), b.clone()]);
    let mut decoded = Vec::new();
    let (first, cursor) = run(&mut origin, &rows, None, &mut decoded);
    // The destination keys its rows by `_runnel_raw_id`, so a repeated row replaces its twin.
    let mut stored: BTreeMap<u64, Value> = BTreeMap::new();
    let mut written = 0;
    for row in &first {
        written += 1;
        stored.insert(row["_runnel_raw_id"].as_u64().unwrap(), row.clone());
    }

    // Compaction: the origin replaces both objects with one that holds their rows and one more.
    let merged = object("m1", 3, &[1, 2, 3, 4], &mut rows);
    publish(&mut origin, std::slice::from_ref(&merged));
    let (after, cursor) = run(&mut origin, &rows, Some(&cursor), &mut decoded);
    assert_eq!(
        raw_ids(&after),
        [1, 2, 3, 4],
        "the whole rewritten view is read"
    );
    for row in &after {
        written += 1;
        stored.insert(row["_runnel_raw_id"].as_u64().unwrap(), row.clone());
    }
    assert_eq!(stored.len(), 4, "one row per raw ID");
    assert_eq!(
        written, 7,
        "the rewrite re-sent the three rows it already held"
    );

    // The cursor follows the compacted view: a later append reads only itself.
    let appended = object("r3", 4, &[5], &mut rows);
    publish(&mut origin, &[merged.clone(), appended.clone()]);
    let (later, _) = run(&mut origin, &rows, Some(&cursor), &mut decoded);
    assert_eq!(raw_ids(&later), [5]);
}

#[test]
fn an_object_whose_rows_do_not_match_its_declared_count_is_refused_before_emission() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let mut short = object("r1", 1, &[1, 2], &mut rows);
    short.records = 3;
    publish(&mut origin, std::slice::from_ref(&short));
    let mut emitted = Vec::new();
    let outcome = read_new_records(
        &mut origin,
        ORIGIN,
        "surveys",
        None,
        |_, _, object| rows_of(&rows, object),
        |page| {
            emitted.push(page.len());
            Ok(())
        },
        |_, _| Ok(()),
    );
    assert!(matches!(
        outcome,
        Err(ExecutionError::SourceObjectIntegrity)
    ));
    assert!(emitted.is_empty());
}

#[test]
fn rows_delivered_while_an_object_is_decoded_are_counted_and_not_emitted_again() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let first = object("r1", 1, &[1, 2], &mut rows);
    let second = object("r2", 2, &[3], &mut rows);
    publish(&mut origin, &[first, second]);
    let mut delivered = Vec::new();
    let mut emitted = 0_usize;
    let next = read_new_records(
        &mut origin,
        ORIGIN,
        "surveys",
        None,
        |_, _, object| {
            // The object's rows go on in batches as they are decoded.
            let rows = rows_of(&rows, object)?;
            delivered.extend(raw_ids(&rows));
            Ok(Decoded::Delivered(rows.len() as u64))
        },
        |page| {
            emitted += page.len();
            Ok(())
        },
        |_, _| Ok(()),
    )
    .unwrap();
    assert!(next.is_some());
    assert_eq!(delivered, [1, 2, 3]);
    assert_eq!(emitted, 0);
}

#[test]
fn delivered_rows_that_do_not_match_the_declared_count_fail_the_read() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let mut short = object("r1", 1, &[1, 2], &mut rows);
    short.records = 3;
    publish(&mut origin, std::slice::from_ref(&short));
    let outcome = read_new_records(
        &mut origin,
        ORIGIN,
        "surveys",
        None,
        |_, _, object| Ok(Decoded::Delivered(rows[&object.path].len() as u64)),
        |_| Ok(()),
        |_, _| Ok(()),
    );
    assert!(matches!(
        outcome,
        Err(ExecutionError::SourceObjectIntegrity)
    ));
}

#[test]
fn an_origin_without_a_pointer_leaves_the_cursor_alone() {
    let mut origin = Origin::default();
    let outcome = read_new_records(
        &mut origin,
        ORIGIN,
        "surveys",
        None,
        |_, _, _| Ok(Vec::new()),
        |_| Ok(()),
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(outcome, None);
}

/// A stream whose view has nothing past the cursor is reported once, with the view's identity, so a
/// caller can type an empty relation for it. A view with new objects, and an origin with no view,
/// are not.
#[test]
fn a_view_with_nothing_new_is_reported_idle_with_its_identity() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let first = object("r1", 1, &[1, 2], &mut rows);
    publish(&mut origin, std::slice::from_ref(&first));
    let mut idle = Vec::new();
    let read = |origin: &mut Origin, cursor: Option<&ViewCursor>, idle: &mut Vec<String>| {
        read_new_records(
            origin,
            ORIGIN,
            "surveys",
            cursor,
            |_, _, object| rows_of(&rows, object),
            |_| Ok(()),
            |_, identity| {
                idle.push(identity.schema.clone());
                Ok(())
            },
        )
        .unwrap()
    };
    let cursor = read(&mut origin, None, &mut idle).expect("the stream exists");
    assert!(idle.is_empty(), "a view with new objects is not idle");
    let again = read(&mut origin, Some(&cursor), &mut idle).expect("the stream exists");
    assert_eq!(idle.len(), 1, "the unchanged view is idle once");
    assert!(!idle[0].is_empty());
    assert_eq!(again, cursor, "an idle read keeps the cursor");

    let mut empty_origin = Origin::default();
    let outcome = read(&mut empty_origin, None, &mut idle);
    assert_eq!(outcome, None);
    assert_eq!(idle.len(), 1, "an origin with no view is not idle");
}

#[test]
fn the_committed_cursor_is_a_valid_sync_token_that_round_trips() {
    let cursor = ViewCursor {
        schema_version: runnel_core::commit::VIEW_CURSOR_SCHEMA_VERSION,
        pointer_generation: 3,
        consumed_objects: 2,
        consumed_sha256: "e".repeat(64),
        migrated: false,
    };
    let state = cursor_state(&cursor);
    assert!(runnel_core::commit::sync_token_state_is_valid(&state));
    assert_eq!(cursor_from_state(&state).unwrap(), cursor);
    assert!(cursor_from_state(&json!({"state_type": "sync_token", "token": "{"})).is_err());
}

fn valid_document() -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "runnel-view",
        "origin": {"pipeline_id": "herbarium-memos", "bucket": "raw-bucket", "format": "parquet"},
        "streams": [{"name": "surveys"}, {"name": "curators"}],
    })
}

#[test]
fn a_source_document_names_the_origin_and_its_streams() {
    let plan = compile_document(&valid_document()).unwrap();
    assert_eq!(plan.streams.len(), 2);
    assert_eq!(plan.streams[1].name, "curators");
    assert_eq!(
        plan.streams[0].cursor_kind,
        Some(SourceCursorKind::SyncToken)
    );
    assert_eq!(plan.streams[0].cursor_field.as_deref(), Some(RAW_ID_COLUMN));
    assert_eq!(plan.selected_streams.len(), 2);
    plan.validate().unwrap();
    let origin = origin_plan(&plan.adapter_plan).unwrap();
    assert_eq!(origin.pipeline_id, "herbarium-memos");
    assert_eq!(
        origin.location,
        OriginLocation::Bucket {
            bucket: "raw-bucket".into(),
            prefix: String::new()
        }
    );
    assert_eq!(origin.format, DestinationFormat::Parquet);
    assert_eq!(origin.streams, ["surveys", "curators"]);
}

#[test]
fn a_csv_origin_is_read_as_csv() {
    let mut document = valid_document();
    document["origin"]["format"] = json!("csv");
    let plan = compile_document(&document).unwrap();
    plan.validate().unwrap();
    let origin = origin_plan(&plan.adapter_plan).unwrap();
    assert_eq!(origin.format, DestinationFormat::Csv);
}

fn local_document() -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "runnel-view",
        "origin": {"pipeline_id": "herbarium-memos", "path": "/var/lib/runnel/raw", "format": "parquet"},
        "streams": [{"name": "surveys"}],
    })
}

#[test]
fn a_source_document_may_name_a_local_directory_as_its_origin() {
    let plan = compile_document(&local_document()).unwrap();
    assert_eq!(
        plan.adapter_plan["origin"]["path"],
        json!("/var/lib/runnel/raw")
    );
    assert!(plan.adapter_plan["origin"].get("bucket").is_none());
    let origin = origin_plan(&plan.adapter_plan).unwrap();
    assert_eq!(
        origin.location,
        OriginLocation::Directory("/var/lib/runnel/raw".into())
    );
    assert_eq!(origin.location.name(), "/var/lib/runnel/raw");
}

#[test]
fn an_origin_names_exactly_one_valid_location() {
    let with = |origin: Value| {
        let mut document = local_document();
        document["origin"] = origin;
        compile_document(&document).expect_err("refused")
    };
    let base = |extra: Value| {
        let mut origin = json!({"pipeline_id": "herbarium-memos", "format": "parquet"});
        for (key, value) in extra.as_object().unwrap() {
            origin[key] = value.clone();
        }
        origin
    };
    let neither = with(base(json!({})));
    assert_eq!(
        (neither.code, neither.path.as_str()),
        ("RNL-VIEW-ORIGIN-INVALID", "/origin")
    );
    let both = with(base(json!({"bucket": "raw-bucket", "path": "/data/raw"})));
    assert_eq!(
        (both.code, both.path.as_str()),
        ("RNL-VIEW-ORIGIN-INVALID", "/origin")
    );
    for path in [
        "relative/dir",
        "./dir",
        "/data/../etc",
        "/data//x",
        "/data/",
        "/",
        "",
        "/a\nb",
        "~/x",
    ] {
        let refused = with(base(json!({"path": path})));
        assert_eq!(
            (refused.code, refused.path.as_str()),
            ("RNL-VIEW-ORIGIN-INVALID", "/origin/path"),
            "{path:?}"
        );
    }
    let not_text = with(base(json!({"path": 7})));
    assert_eq!(not_text.path, "/origin/path");
    // A plan holding both, or neither, is not a plan this family compiled.
    let plan = json!({"origin": {"pipeline_id": "c", "format": "avro", "bucket": "b", "path": "/p"}, "streams": ["s"]});
    assert!(matches!(
        origin_plan(&plan),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn an_invalid_source_document_is_refused_with_a_stable_code_and_path() {
    let mut cases: Vec<(&str, Value)> = Vec::new();
    let mut wrong_kind = valid_document();
    wrong_kind["kind"] = json!("postgres");
    cases.push(("/kind", wrong_kind));
    let mut extra_field = valid_document();
    extra_field["transform"] = json!("select 1");
    cases.push(("/transform", extra_field));
    let mut bad_pipeline = valid_document();
    bad_pipeline["origin"]["pipeline_id"] = json!("bad id");
    cases.push(("/origin/pipeline_id", bad_pipeline));
    let mut bad_bucket = valid_document();
    bad_bucket["origin"]["bucket"] = json!("Raw_Bucket!");
    cases.push(("/origin/bucket", bad_bucket));
    let mut no_format = valid_document();
    no_format["origin"]
        .as_object_mut()
        .unwrap()
        .remove("format");
    cases.push(("/origin/format", no_format));
    let mut unknown_format = valid_document();
    unknown_format["origin"]["format"] = json!("xml");
    cases.push(("/origin/format", unknown_format));
    let mut no_streams = valid_document();
    no_streams["streams"] = json!([]);
    cases.push(("/streams", no_streams));
    let mut duplicate = valid_document();
    duplicate["streams"] = json!([{"name": "surveys"}, {"name": "surveys"}]);
    cases.push(("/streams/1/name", duplicate));
    let mut stream_field = valid_document();
    stream_field["streams"] = json!([{"name": "surveys", "schema": {}}]);
    cases.push(("/streams/0/schema", stream_field));
    let mut empty_name = valid_document();
    empty_name["streams"] = json!([{"name": "  "}]);
    cases.push(("/streams/0/name", empty_name));
    for (path, document) in cases {
        let error = compile_document(&document).expect_err(path);
        assert!(
            error.code.starts_with("RNL-VIEW-"),
            "{path}: {}",
            error.code
        );
        assert_eq!(error.path, path);
    }
}

#[test]
fn an_origin_plan_must_be_complete() {
    let plan = json!({"origin": {"pipeline_id": "herbarium-memos"}, "streams": ["surveys"]});
    assert!(matches!(
        origin_plan(&plan),
        Err(ExecutionError::Configuration)
    ));
}

/// Publish the origin's `surveys` view: `segments`, as immutable segments oldest first, then the
/// pointer's own `inline` objects. Identical segments keep their content-addressed object.
fn publish_view(origin: &mut Origin, segments: Vec<Vec<ObjectRef>>, inline: &[ObjectRef]) {
    let mut references = Vec::new();
    for chunk in segments {
        let count = chunk.len() as u64;
        let bytes = serde_json::to_vec(&json!({
            "schema_version": 1,
            "pipeline_id": ORIGIN,
            "stream": r#"[null,"surveys"]"#,
            "objects": chunk,
        }))
        .unwrap();
        let sha256 = sha256_hex(&bytes);
        let path = view_segment_path(ORIGIN, &sha256);
        let next_generation = 1_000_000 + origin.objects.len() as u64;
        let generation = origin
            .objects
            .entry(path.clone())
            .or_insert_with(|| VersionedObject {
                bytes: bytes.clone(),
                generation: next_generation,
            })
            .generation;
        references.push(json!({
            "path": path,
            "generation": generation,
            "sha256": sha256,
            "bytes": bytes.len(),
            "objects": count,
        }));
    }
    let pointer = json!({
        "schema_version": 3,
        "streams": {r#"[null,"surveys"]"#: {
            "identity": {"schema": "c".repeat(64), "format": "d".repeat(64)},
            "objects": inline,
            "segments": references,
        }},
    });
    origin.pointer = Some(serde_json::to_vec(&pointer).unwrap());
    origin.generation += 1;
}

fn origin_identity(schema: &Value) -> OutputIdentity {
    OutputIdentity {
        schema: schema_document_identity(schema).unwrap(),
        format: "d".repeat(64),
    }
}

#[test]
fn a_view_past_its_inline_bound_is_read_across_its_segment_then_its_inline_objects() {
    let mut rows = BTreeMap::new();
    let all: Vec<ObjectRef> = (1..=300)
        .map(|id| object(&format!("r{id}"), id, &[id], &mut rows))
        .collect();
    let mut origin = Origin::default();
    // The first 256 objects sit in one segment; the rest are inline on the pointer.
    publish_view(&mut origin, vec![all[..256].to_vec()], &all[256..]);
    let mut decoded = Vec::new();
    let (emitted, cursor) = run(&mut origin, &rows, None, &mut decoded);
    assert_eq!(raw_ids(&emitted), (1..=300).collect::<Vec<u64>>());
    assert_eq!(cursor.consumed_objects, 300);

    // A cursor at the segment boundary: the next run reads only what follows the segment.
    publish_view(&mut origin, vec![all[..256].to_vec()], &[]);
    let (_, at_boundary) = run(&mut origin, &rows, None, &mut decoded);
    assert_eq!(at_boundary.consumed_objects, 256);
    publish_view(&mut origin, vec![all[..256].to_vec()], &all[256..]);
    let (later, _) = run(&mut origin, &rows, Some(&at_boundary), &mut decoded);
    assert_eq!(raw_ids(&later), (257..=300).collect::<Vec<u64>>());
}

#[test]
fn a_source_object_that_does_not_match_its_reference_is_an_integrity_failure_at_each_check() {
    let schema = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    let identity = origin_identity(&schema);
    let budget = DecodeBudget::for_object(&Limits::default(), None);
    let good = b"a committed object".to_vec();
    let corrupt = b"not an object".to_vec();
    let reference = |bytes: &[u8]| ObjectRef {
        path: format!("staging/{ORIGIN}/r1/attempt/part.parquet"),
        generation: 7,
        sha256: sha256_hex(bytes),
        bytes: bytes.len() as u64,
        records: 1,
    };
    // Each case is refused by the read's own check or by the decoder, and both map to the same
    // integrity error.
    let cases: Vec<(&str, Vec<u8>, ObjectRef)> = vec![
        ("corrupt bytes", corrupt.clone(), reference(&corrupt)),
        (
            "wrong digest",
            good.clone(),
            ObjectRef {
                sha256: "e".repeat(64),
                ..reference(&good)
            },
        ),
        (
            "wrong generation",
            good.clone(),
            ObjectRef {
                generation: 8,
                ..reference(&good)
            },
        ),
        (
            "short object",
            good.clone(),
            ObjectRef {
                bytes: good.len() as u64 + 4,
                ..reference(&good)
            },
        ),
    ];
    for (name, stored, object) in cases {
        let mut origin = Origin::default();
        origin.objects.insert(
            object.path.clone(),
            VersionedObject {
                bytes: stored,
                generation: 7,
            },
        );
        let outcome = read_origin_rows(
            &mut origin,
            DestinationFormat::Parquet,
            &schema,
            &identity,
            &object,
            budget,
        );
        assert!(
            matches!(&outcome, Err(error) if error.primary_error() == &ExecutionError::SourceObjectIntegrity),
            "{name}: {outcome:?}"
        );
        assert_eq!(
            origin.output_reads, 1,
            "{name}: the read checked the reference"
        );
    }
}

#[test]
fn the_decode_budget_of_an_object_follows_the_run_limits_and_its_memory_share() {
    let limits = Limits {
        records: 10,
        total_bytes: 100,
        ..Limits::default()
    };
    assert_eq!(
        DecodeBudget::for_object(&limits, None),
        DecodeBudget {
            max_bytes: 100,
            max_records: 10,
            memory_bytes: DECODE_MEMORY_BYTES,
        }
    );
    assert_eq!(
        DecodeBudget::for_object(&Limits::default(), Some(1 << 20)).memory_bytes,
        1 << 20,
        "the run's memory share bounds the decode"
    );
    assert_eq!(
        DecodeBudget::for_object(&Limits::default(), Some(usize::MAX)).memory_bytes,
        DECODE_MEMORY_BYTES,
        "the family's ceiling still caps a larger share"
    );
    let generous = Limits {
        records: usize::MAX,
        total_bytes: usize::MAX,
        ..Limits::default()
    };
    let capped = DecodeBudget::for_object(&generous, None);
    assert_eq!(
        (capped.max_bytes, capped.max_records),
        (MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS)
    );
}

#[test]
fn an_object_larger_than_the_run_byte_limit_is_refused_before_it_is_read() {
    let schema = json!({"type": "object"});
    let identity = origin_identity(&schema);
    let bytes = vec![0_u8; 20];
    let object = ObjectRef {
        path: format!("staging/{ORIGIN}/r1/attempt/part.parquet"),
        generation: 7,
        sha256: sha256_hex(&bytes),
        bytes: bytes.len() as u64,
        records: 1,
    };
    let mut origin = Origin::default();
    origin.objects.insert(
        object.path.clone(),
        VersionedObject {
            bytes,
            generation: 7,
        },
    );
    let limits = Limits {
        total_bytes: 10,
        ..Limits::default()
    };
    let outcome = read_origin_rows(
        &mut origin,
        DestinationFormat::Parquet,
        &schema,
        &identity,
        &object,
        DecodeBudget::for_object(&limits, None),
    );
    assert!(
        matches!(outcome, Err(ExecutionError::Budget)),
        "{outcome:?}"
    );
    assert_eq!(
        origin.output_reads, 0,
        "the budget is checked before the read"
    );
}

#[test]
fn a_committed_cursor_that_cannot_be_read_is_refused_with_its_own_code() {
    let other_version = ViewCursor {
        schema_version: runnel_core::commit::VIEW_CURSOR_SCHEMA_VERSION + 1,
        pointer_generation: 3,
        consumed_objects: 2,
        consumed_sha256: "e".repeat(64),
        migrated: false,
    };
    for state in [
        json!({"state_type": "sync_token", "token": "{"}),
        json!({"state_type": "sync_token", "token": serde_json::to_string(&other_version).unwrap()}),
    ] {
        assert!(
            matches!(
                cursor_from_state(&state),
                Err(ExecutionError::SourceCursorInvalid)
            ),
            "{state}"
        );
    }
}

#[test]
fn the_cursor_a_run_commits_is_the_one_the_next_run_reads_from() {
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    let first = object("r1", 1, &[1, 2], &mut rows);
    publish(&mut origin, std::slice::from_ref(&first));
    let mut decoded = Vec::new();
    let (emitted, cursor) = run(&mut origin, &rows, None, &mut decoded);
    assert_eq!(raw_ids(&emitted), [1, 2]);
    // The run commits its cursor as a sync token. The next run reads that committed state back.
    let committed = cursor_state(&cursor);
    assert!(runnel_core::commit::sync_token_state_is_valid(&committed));
    let second = object("r2", 2, &[3], &mut rows);
    publish(&mut origin, &[first.clone(), second]);
    let restored = cursor_from_state(&committed).unwrap();
    let (next, _) = run(&mut origin, &rows, Some(&restored), &mut decoded);
    assert_eq!(raw_ids(&next), [3]);
}

fn document_with_origin(fields: Value) -> Value {
    let mut document = valid_document();
    document["origin"]
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    document
}

#[test]
fn the_key_column_is_the_runnel_raw_id() {
    let plan = compile_document(&valid_document()).unwrap();
    for stream in &plan.streams {
        assert_eq!(stream.primary_key, vec![vec![RAW_ID_COLUMN.to_owned()]]);
        assert_eq!(stream.cursor_field.as_deref(), Some(RAW_ID_COLUMN));
    }
    assert_eq!(
        RunnelViewSource {
            open_origin: Arc::new(|_| Err(ExecutionError::Configuration)),
        }
        .committed_record_key(),
        Some(RAW_ID_COLUMN)
    );
}

#[test]
fn removed_origin_profile_and_layout_fields_are_rejected_as_unknown() {
    for (fields, path) in [
        (
            json!({"column_profile": "runnel"}),
            "/origin/column_profile",
        ),
        (json!({"record_layout": "direct"}), "/origin/record_layout"),
    ] {
        let error = compile_document(&document_with_origin(fields)).unwrap_err();
        assert_eq!(error.code, "RNL-VIEW-FIELD-UNKNOWN");
        assert_eq!(error.path, path);
    }
}

/// A destination with `stream_overrides` binds each stream's write mode around the date-partitioned
/// document, so the mapper document sits two `base_output` levels down. The committed schema of a
/// Herbarium surveys origin (flat_parts, date-partitioned, per-stream overrides) has this shape.
#[test]
fn a_stream_write_mode_around_a_date_partitioned_schema_is_the_declared_shape() {
    let mapper = runnel_core::mapping::Mapper::compile_with_metadata(
        &json!({"type": "object", "properties": {}}),
        "parquet",
    )
    .unwrap()
    .identity_document()
    .clone();
    let policy = mapper["mapping_policy"].clone();
    let partitioned = json!({
        "mapping_policy": policy,
        "base_output": mapper,
        "date_partitioning": {"policy": "runnel-date-partition-v2:lossless-schema-identity"},
    });
    let bound = json!({
        "mapping_policy": policy,
        "base_output": partitioned,
        "stream_write_mode": {"policy": "runnel-stream-write-mode-v1", "mode": "append"},
    });
    assert!(check_origin_shape(&bound).is_ok());
    // A write mode over the mapper's document alone, without date partitioning.
    let bound_flat = json!({
        "mapping_policy": policy,
        "base_output": mapper,
        "stream_write_mode": {"policy": "runnel-stream-write-mode-v1", "mode": "append"},
    });
    assert!(check_origin_shape(&bound_flat).is_ok());
    // A wrapper nested deeper than the two the destination writes is not a shape it writes.
    let deeper = json!({"base_output": {"base_output": {"base_output": mapper}}});
    assert!(matches!(
        check_origin_shape(&deeper),
        Err(ExecutionError::SourceOriginMismatch)
    ));
}

#[test]
fn the_committed_schema_must_have_control_columns() {
    let schema = json!({"type": "object", "properties": {}});
    let with_meta = runnel_core::mapping::Mapper::compile_with_metadata(&schema, "parquet")
        .unwrap()
        .identity_document()
        .clone();
    let plain = runnel_core::mapping::Mapper::compile(&schema, "parquet")
        .unwrap()
        .identity_document()
        .clone();
    assert!(check_origin_shape(&with_meta).is_ok());
    let wrapped = json!({"base_output": with_meta});
    assert!(check_origin_shape(&wrapped).is_ok());
    for document in [
        plain,
        json!({"schema": {}, "mapping_policy": "unknown"}),
        json!({"type": "object", "properties": {}}),
    ] {
        assert!(
            matches!(
                check_origin_shape(&document),
                Err(ExecutionError::SourceOriginMismatch)
            ),
            "{document}"
        );
    }
}

#[test]
fn a_bucket_origin_names_the_prefix_its_commit_pointer_lies_under() {
    let mut document = valid_document();
    document["origin"]["prefix"] = json!("herbarium/");
    let plan = compile_document(&document).unwrap();
    assert_eq!(plan.adapter_plan["origin"]["prefix"], "herbarium");
    assert_eq!(
        origin_plan(&plan.adapter_plan).unwrap().location,
        OriginLocation::Bucket {
            bucket: "raw-bucket".into(),
            prefix: "herbarium".into()
        }
    );
    // No prefix keeps the plan it always had.
    let plain = compile_document(&valid_document()).unwrap();
    assert!(plain.adapter_plan["origin"].get("prefix").is_none());
    for prefix in [json!("/abs"), json!("a/../b"), json!(7)] {
        let mut wrong = valid_document();
        wrong["origin"]["prefix"] = prefix;
        assert!(compile_document(&wrong).is_err());
    }
    let mut local = valid_document();
    local["origin"] = json!({"pipeline_id": "c", "path": "/var/lib/runnel/raw", "prefix": "x", "format": "parquet"});
    assert!(compile_document(&local).is_err());
}

#[test]
fn origin_failures_preserve_inner_commit_and_decode_error_codes() {
    let _ = runnel_core::sources::failure::take_failure();
    let err = origin_read_failure(CommitError::ConcurrentModification);
    assert_eq!(err.primary_error(), &ExecutionError::Sink);
    assert_eq!(
        err.to_string(),
        "RNL-EXECUTION-SINK: RNL-COMMIT-CONCURRENT-MODIFICATION"
    );
    assert_eq!(
        std::error::Error::source(&err).and_then(|cause| cause.downcast_ref::<CommitError>()),
        Some(&CommitError::ConcurrentModification)
    );
    let noted = runnel_core::sources::failure::take_failure().expect("inner error noted");
    assert_eq!(noted.component, SOURCE_TYPE);
    assert_eq!(noted.step, "read_origin");
    assert_eq!(noted.code, "RNL-COMMIT-CONCURRENT-MODIFICATION");

    let err = origin_decode_failure(ExecutionError::Unsupported);
    assert_eq!(err.primary_error(), &ExecutionError::SourceObjectIntegrity);
    assert_eq!(
        err.to_string(),
        "RNL-EXECUTION-SOURCE-OBJECT-INTEGRITY: RNL-EXECUTION-UNSUPPORTED"
    );
    assert_eq!(
        std::error::Error::source(&err).and_then(|cause| cause.downcast_ref::<ExecutionError>()),
        Some(&ExecutionError::Unsupported)
    );
    let noted = runnel_core::sources::failure::take_failure().expect("inner decode error noted");
    assert_eq!(noted.component, SOURCE_TYPE);
    assert_eq!(noted.step, "decode_origin");
    assert_eq!(noted.code, "RNL-EXECUTION-UNSUPPORTED");
}

#[test]
fn origin_read_cancellation_keeps_the_cancelled_outcome_code() {
    let _ = runnel_core::sources::failure::take_failure();
    let error = origin_read_failure(CommitError::Cancelled);
    assert_eq!(error.primary_error(), &ExecutionError::Cancelled);
    assert_eq!(
        runnel_core::commit::safe_execution_error(
            &runnel_core::execution::CommittedExecutionError::Execution(error)
        ),
        "cancelled"
    );
    let _ = runnel_core::sources::failure::take_failure();
}

#[test]
fn wrapped_decode_cancellation_keeps_its_classification_and_cause() {
    let _ = runnel_core::sources::failure::take_failure();
    let wrapped = ExecutionError::WithOriginReadCause {
        primary: Box::new(ExecutionError::Cancelled),
        cause: CommitError::Cancelled,
    };
    let error = origin_decode_failure(wrapped.clone());
    assert_eq!(error, wrapped);
    assert_eq!(error.primary_error(), &ExecutionError::Cancelled);
    let _ = runnel_core::sources::failure::take_failure();
}

#[test]
fn origin_takes_only_an_explicit_address_with_no_destination_type_or_pipeline() {
    // `runnel-view` names an origin by an explicit bucket or directory path; it never reads an
    // origin Pipeline or Destination document, so it has no destination type to refuse with
    // `RNL-DESTINATION-OPERATION-UNSUPPORTED`.
    for (field, value) in [
        ("type", json!("s3")),
        ("destination_type", json!("azure_blob")),
        ("pipeline", json!("origin-pipeline.yaml")),
    ] {
        let mut document = valid_document();
        document["origin"][field] = value;
        let error = compile_document(&document).expect_err("unknown origin field refused");
        assert_eq!(error.code, "RNL-VIEW-FIELD-UNKNOWN", "field {field}");
        assert_eq!(error.path, format!("/origin/{field}"));
    }

    // Even when `compile_source_document` receives a pipeline document, the compiled adapter
    // plan records only the explicit address (`bucket` + optional `prefix`, or `path`) and passes
    // that `OriginLocation` to `OriginOpener` with no destination type attached.
    let adapter = RunnelViewSource {
        open_origin: Arc::new(|_| Err(ExecutionError::Unsupported)),
    };
    let bucket_plan = adapter
        .compile_source_document(
            &valid_document(),
            &json!({"destination": {"type": "s3", "bucket": "other"}}),
        )
        .unwrap();
    let bucket_origin = origin_plan(&bucket_plan.adapter_plan).unwrap();
    assert_eq!(
        bucket_origin.location,
        OriginLocation::Bucket {
            bucket: "raw-bucket".into(),
            prefix: String::new(),
        }
    );
    assert!(bucket_plan.adapter_plan["origin"].get("type").is_none());

    let local_plan = adapter
        .compile_source_document(&local_document(), &json!({}))
        .unwrap();
    assert_eq!(
        origin_plan(&local_plan.adapter_plan).unwrap().location,
        OriginLocation::Directory("/var/lib/runnel/raw".into())
    );
}

#[test]
fn t46_a_document_of_one_origin_keeps_its_plan() {
    // No stream names an origin of its own, so the plan holds no map of them: it is the plan the
    // document compiled to before a stream could name one.
    let plan = compile_document(&valid_document()).unwrap();
    assert_eq!(
        plan.adapter_plan,
        json!({
            "origin": {"pipeline_id": "herbarium-memos", "bucket": "raw-bucket", "format": "parquet"},
            "streams": ["surveys", "curators"],
        })
    );
    let origin = origin_plan(&plan.adapter_plan).unwrap();
    assert_eq!(origin.origin_of("surveys"), ("herbarium-memos", "surveys"));
}

#[test]
fn t45_a_stream_may_be_read_from_another_pipeline_of_the_store() {
    let mut document = valid_document();
    document["streams"] = json!([
        {"name": "surveys"},
        {"name": "keepers", "origin": {"pipeline_id": "herbarium-staff", "stream": "curators"}},
        {"name": "visits", "origin": {"stream": "survey_visits"}},
    ]);
    let plan = compile_document(&document).unwrap();
    assert_eq!(plan.streams[1].name, "keepers");
    let origin = origin_plan(&plan.adapter_plan).unwrap();
    assert_eq!(origin.streams, ["surveys", "keepers", "visits"]);
    assert_eq!(origin.origin_of("surveys"), ("herbarium-memos", "surveys"));
    assert_eq!(origin.origin_of("keepers"), ("herbarium-staff", "curators"));
    assert_eq!(
        origin.origin_of("visits"),
        ("herbarium-memos", "survey_visits")
    );
    for (origin, path) in [
        (json!({}), "/streams/0/origin"),
        (json!("herbarium-staff"), "/streams/0/origin"),
        (json!({"pipeline_id": "Not An Id"}), "/streams/0/origin"),
        (json!({"stream": ""}), "/streams/0/origin"),
        (
            json!({"bucket": "another-bucket"}),
            "/streams/0/origin/bucket",
        ),
    ] {
        let mut document = valid_document();
        document["streams"][0]["origin"] = origin.clone();
        let error = compile_document(&document).unwrap_err();
        assert_eq!(error.path, path, "{origin}");
    }
}

#[test]
fn t45_a_stream_of_another_pipeline_is_read_under_that_pipeline_id() {
    // One pipeline committed to the store. The stream read under its id gives its rows; the
    // same stream name read under another pipeline id finds no commit, so nothing is read.
    let mut origin = Origin::default();
    let mut rows = BTreeMap::new();
    publish(&mut origin, &[object("run-1", 1, &[1, 2], &mut rows)]);
    let (emitted, _) = run(&mut origin, &rows, None, &mut Vec::new());
    assert_eq!(raw_ids(&emitted), [1, 2]);
    let next = read_new_records(
        &mut origin,
        "another-pipeline",
        "surveys",
        None,
        |_, _, object| rows_of(&rows, object),
        |_| unreachable!("another pipeline committed nothing"),
        |_, _| Ok(()),
    )
    .unwrap();
    assert!(next.is_none());
}

#[test]
fn an_origin_written_under_an_older_contract_version_is_refused_with_the_migration_code() {
    let mut origin = Origin::default();
    let part = ObjectRef {
        path: "staging/origin/run-1/attempt/part.avro".to_owned(),
        generation: 1,
        sha256: format!("{:064x}", 1),
        bytes: 1,
        records: 1,
    };
    publish(&mut origin, &[part]);
    // No version is recorded, so the origin is read as version 2.
    let _ = runnel_core::sources::failure::take_failure();
    let refused = require_current_origins(&mut origin, [ORIGIN].into_iter());
    assert!(matches!(refused, Err(ExecutionError::Unsupported)));
    let noted = runnel_core::sources::failure::take_failure().expect("the refusal is noted");
    assert_eq!(noted.code, runnel_core::commit::MIGRATION_REQUIRED);
    assert_eq!(origin.output_reads, 0, "an object was read");
}

#[test]
fn an_origin_at_the_current_version_or_without_data_is_read() {
    let mut origin = Origin::default();
    // An origin that holds nothing is new.
    require_current_origins(&mut origin, [ORIGIN].into_iter()).unwrap();
    let part = ObjectRef {
        path: "staging/origin/run-1/attempt/part.avro".to_owned(),
        generation: 1,
        sha256: format!("{:064x}", 1),
        bytes: 1,
        records: 1,
    };
    publish(&mut origin, &[part]);
    origin.objects.insert(
        runnel_core::commit::output_contract_version_path(
            ORIGIN,
            runnel_core::output_contract::CONTRACT_VERSION,
        ),
        VersionedObject {
            bytes: b"{}".to_vec(),
            generation: 1,
        },
    );
    require_current_origins(&mut origin, [ORIGIN].into_iter()).unwrap();
}
