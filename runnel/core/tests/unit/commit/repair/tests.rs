use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use chrono::Duration as ChronoDuration;

fn at(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value).unwrap().to_utc()
}

fn digest(digit: &str) -> String {
    digit.repeat(64)
}

fn cursor_identity() -> CursorIdentity {
    CursorIdentity {
        manifest_version: "1.4.0".into(),
        manifest_sha256: digest("5"),
        cursor_definition_sha256: digest("a"),
        cursor_meaning: None,
        accepts: None,
    }
}

fn output_identity() -> OutputIdentity {
    OutputIdentity {
        schema: digest("7"),
        format: "parquet".into(),
    }
}

/// An open entry `r<sequence>` of `stream` over `[from, to)`, with its first window committed.
fn entry(sequence: u64, stream: &str, from: &str, to: &str) -> RepairEntry {
    let (from, to) = (at(from), at(to));
    let key = RepairKey {
        pipeline_id: "conn",
        stream,
        from,
        to,
        dedup: RepairDedup::None,
        cursor_identity: &cursor_identity(),
        output_identity: &output_identity(),
    }
    .digest()
    .unwrap();
    RepairEntry {
        schema_version: REPAIR_ENTRY_SCHEMA_VERSION,
        id: repair_id(sequence),
        key,
        stream: stream.into(),
        from,
        to,
        dedup: RepairDedup::None,
        cursor_identity: cursor_identity(),
        output_identity: output_identity(),
        live_cursor_at_creation: "2026-11-27T05:58:41Z".into(),
        status: RepairStatus::Open,
        done_through: from + (to - from) / 2,
        windows_committed: 1,
        last_step: "P1D".into(),
        counts: RepairCounts {
            rows_written: 4,
            ..RepairCounts::default()
        },
        runs: 1,
        created_at: at("2026-11-27T06:02:10Z"),
        updated_at: at("2026-11-27T06:31:55Z"),
        completed_at: None,
    }
}

fn repairs(entries: Vec<RepairEntry>) -> Repairs {
    let next_sequence = entries
        .iter()
        .filter_map(|entry| repair_sequence(&entry.id))
        .max()
        .unwrap_or(0)
        + 1;
    Repairs {
        next_sequence,
        entries: entries
            .into_iter()
            .map(|entry| (entry.id.clone(), entry))
            .collect(),
    }
}

fn pointer_with(repairs: Repairs) -> CommitPointer {
    CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_REPAIRS,
        repairs: Some(repairs),
        ..CommitPointer::default()
    }
}

fn decode(pointer: &CommitPointer) -> Result<CommitPointer, CommitError> {
    decode_pointer(&serde_json::to_vec(pointer).unwrap())
}

fn valid_entry() -> RepairEntry {
    entry(1, "items", "2026-03-01T00:00:00Z", "2026-03-08T00:00:00Z")
}

#[test]
fn a_valid_entry_and_its_field_are_accepted() {
    assert!(valid_entry().is_valid());
    let state = repairs(vec![
        valid_entry(),
        entry(2, "items", "2026-04-01T00:00:00Z", "2026-04-02T00:00:00Z"),
    ]);
    assert!(state.is_valid());
    assert!(Repairs::new().is_valid());
    assert_eq!(
        decode(&pointer_with(state.clone())).unwrap().repairs,
        Some(state)
    );
}

#[test]
fn every_rule_of_an_entry_is_enforced_when_broken() {
    type Break = Box<dyn Fn(&mut RepairEntry)>;
    let broken: Vec<(&str, Break)> = vec![
        ("schema version", Box::new(|e| e.schema_version = 2)),
        ("id without its letter", Box::new(|e| e.id = "1".into())),
        ("id with a leading zero", Box::new(|e| e.id = "r01".into())),
        ("id of zero", Box::new(|e| e.id = "r0".into())),
        (
            "id of 21 digits",
            Box::new(|e| e.id = format!("r{}", "1".repeat(21))),
        ),
        ("key too short", Box::new(|e| e.key = "ab".into())),
        ("key in uppercase", Box::new(|e| e.key = digest("A"))),
        ("empty stream", Box::new(|e| e.stream.clear())),
        (
            "stream over 512 bytes",
            Box::new(|e| e.stream = "s".repeat(513)),
        ),
        (
            "stream with a control character",
            Box::new(|e| e.stream = "it\nems".into()),
        ),
        ("empty range", Box::new(|e| e.to = e.from)),
        (
            "reversed range",
            Box::new(|e| e.to = e.from - ChronoDuration::days(1)),
        ),
        (
            "progress before the range",
            Box::new(|e| e.done_through = e.from - ChronoDuration::seconds(1)),
        ),
        (
            "progress past the range",
            Box::new(|e| e.done_through = e.to + ChronoDuration::seconds(1)),
        ),
        (
            "complete before the end",
            Box::new(|e| {
                e.status = RepairStatus::Complete;
                e.completed_at = Some(e.updated_at);
            }),
        ),
        (
            "open at the end",
            Box::new(|e| {
                e.done_through = e.to;
            }),
        ),
        (
            "complete at the end without a completion time",
            Box::new(|e| {
                e.status = RepairStatus::Complete;
                e.done_through = e.to;
            }),
        ),
        (
            "open with a completion time",
            Box::new(|e| e.completed_at = Some(e.updated_at)),
        ),
        (
            "manifest digest in uppercase",
            Box::new(|e| e.cursor_identity.manifest_sha256 = digest("A")),
        ),
        (
            "cursor definition digest too short",
            Box::new(|e| e.cursor_identity.cursor_definition_sha256 = "a".into()),
        ),
        (
            "live cursor over 256 bytes",
            Box::new(|e| e.live_cursor_at_creation = "x".repeat(257)),
        ),
        (
            "step that is not a duration",
            Box::new(|e| e.last_step = "1D".into()),
        ),
        ("no run", Box::new(|e| e.runs = 0)),
        (
            "entry over 2 KiB",
            Box::new(|e| e.cursor_identity.manifest_version = "v".repeat(2048)),
        ),
    ];
    for (name, change) in broken {
        let mut entry = valid_entry();
        change(&mut entry);
        assert!(!entry.is_valid(), "{name}");
    }
}

#[test]
fn a_complete_entry_is_valid_exactly_at_its_end() {
    let mut entry = valid_entry();
    entry.status = RepairStatus::Complete;
    entry.done_through = entry.to;
    entry.completed_at = Some(at("2026-11-28T06:31:55Z"));
    assert!(entry.is_valid());
}

#[test]
fn the_rules_between_entries_are_enforced_when_broken() {
    let first = valid_entry();
    let mut wrong_name = repairs(vec![first.clone()]);
    wrong_name.entries.insert("r9".into(), first.clone());
    assert!(
        !wrong_name.is_valid(),
        "map key differs from the entry's ID"
    );

    let mut counter_behind = repairs(vec![first.clone()]);
    counter_behind.next_sequence = 1;
    assert!(!counter_behind.is_valid(), "ID not below the counter");
    counter_behind.next_sequence = 0;
    assert!(!counter_behind.is_valid(), "counter of zero");

    let mut twin = entry(2, "items", "2026-04-01T00:00:00Z", "2026-04-02T00:00:00Z");
    twin.key = first.key.clone();
    assert!(
        !repairs(vec![first.clone(), twin]).is_valid(),
        "one key twice"
    );

    let overlapping = entry(2, "items", "2026-03-07T00:00:00Z", "2026-03-09T00:00:00Z");
    assert!(
        !repairs(vec![first.clone(), overlapping]).is_valid(),
        "two open repairs of one stream overlap"
    );
    let contained = entry(2, "items", "2026-03-02T00:00:00Z", "2026-03-03T00:00:00Z");
    assert!(
        !repairs(vec![first.clone(), contained]).is_valid(),
        "one range inside the other"
    );
}

#[test]
fn ranges_that_only_touch_or_differ_in_stream_or_status_may_coexist() {
    let first = valid_entry();
    let adjacent = entry(2, "items", "2026-03-08T00:00:00Z", "2026-03-09T00:00:00Z");
    assert!(
        repairs(vec![first.clone(), adjacent]).is_valid(),
        "half-open ranges that meet do not overlap"
    );
    let other_stream = entry(2, "orders", "2026-03-02T00:00:00Z", "2026-03-03T00:00:00Z");
    assert!(repairs(vec![first.clone(), other_stream]).is_valid());
    let mut finished = entry(2, "items", "2026-03-02T00:00:00Z", "2026-03-03T00:00:00Z");
    finished.status = RepairStatus::Complete;
    finished.done_through = finished.to;
    finished.completed_at = Some(finished.updated_at);
    assert!(
        repairs(vec![first, finished]).is_valid(),
        "only open entries may not overlap"
    );
}

#[test]
fn at_most_64_entries_are_kept() {
    let day = |n: i64| (at("2026-01-01T00:00:00Z") + ChronoDuration::days(n)).to_rfc3339();
    let many = |count: i64| {
        repairs(
            (1..=count)
                .map(|n| entry(n as u64, "items", &day(n), &day(n + 1)))
                .collect(),
        )
    };
    assert!(many(64).is_valid());
    assert!(!many(65).is_valid());
}

#[test]
fn a_run_id_names_its_repair_and_its_number() {
    assert_eq!(repair_run_id("r7", 2), "repair-r7-2");
    assert_eq!(repair_of_run_id("repair-r7-2"), Some("r7"));
    assert_eq!(repair_of_run_id("repair-r7-0"), None);
    assert_eq!(repair_of_run_id("repair-r07-1"), None);
    assert_eq!(repair_of_run_id("repair-r7"), None);
    assert_eq!(repair_of_run_id("run-r7-1"), None);
    assert_eq!(repair_sequence("r18446744073709551615"), Some(u64::MAX));
    assert_eq!(repair_sequence("r18446744073709551616"), None);
}

#[test]
fn the_key_is_the_canonical_digest_of_the_documented_document() {
    // The document of the state contract, with full digests; the digest comes from an independent
    // canonicalization (sorted keys, compact), not from this code.
    let cursor = CursorIdentity {
        manifest_version: "1.4.0".into(),
        manifest_sha256: format!("5c1e{}", "0".repeat(60)),
        cursor_definition_sha256: format!("a90b{}", "0".repeat(60)),
        cursor_meaning: None,
        accepts: None,
    };
    let output = OutputIdentity {
        schema: format!("77d2{}", "0".repeat(60)),
        format: "parquet".into(),
    };
    let key = RepairKey {
        pipeline_id: "example-items",
        stream: r#"[null,"items"]"#,
        from: at("2026-03-01T00:00:00Z"),
        to: at("2026-03-08T00:00:00Z"),
        dedup: RepairDedup::SkipExisting,
        cursor_identity: &cursor,
        output_identity: &output,
    };
    assert_eq!(
        key.digest().unwrap(),
        "8ca5ecb2d6436695e919e1917533e5e2dd70364083786ad8dbef86757e35c698"
    );
}

#[test]
fn every_part_of_the_key_changes_it() {
    let cursor = cursor_identity();
    let output = output_identity();
    let base = RepairKey {
        pipeline_id: "conn",
        stream: "items",
        from: at("2026-03-01T00:00:00Z"),
        to: at("2026-03-08T00:00:00Z"),
        dedup: RepairDedup::None,
        cursor_identity: &cursor,
        output_identity: &output,
    };
    let reference = base.digest().unwrap();
    assert_eq!(reference, base.clone().digest().unwrap());
    let other_cursor = CursorIdentity {
        manifest_sha256: digest("6"),
        ..cursor.clone()
    };
    let other_definition = CursorIdentity {
        cursor_definition_sha256: digest("b"),
        ..cursor.clone()
    };
    let other_version = CursorIdentity {
        manifest_version: "1.5.0".into(),
        ..cursor.clone()
    };
    let other_schema = OutputIdentity {
        schema: digest("8"),
        ..output.clone()
    };
    let other_format = OutputIdentity {
        format: "avro".into(),
        ..output.clone()
    };
    // The digest of the whole definition and the manifest version are informational: an edit that
    // changes only them is the same repair.
    for same in [&other_cursor, &other_version] {
        let key = RepairKey {
            cursor_identity: same,
            ..base.clone()
        };
        assert_eq!(key.digest().unwrap(), reference);
    }
    let variants = [
        RepairKey {
            pipeline_id: "other",
            ..base.clone()
        },
        RepairKey {
            stream: "orders",
            ..base.clone()
        },
        RepairKey {
            from: at("2026-03-02T00:00:00Z"),
            ..base.clone()
        },
        RepairKey {
            to: at("2026-03-09T00:00:00Z"),
            ..base.clone()
        },
        RepairKey {
            dedup: RepairDedup::SkipExisting,
            ..base.clone()
        },
        RepairKey {
            dedup: RepairDedup::WhenChanged,
            ..base.clone()
        },
        RepairKey {
            cursor_identity: &other_definition,
            ..base.clone()
        },
        RepairKey {
            output_identity: &other_schema,
            ..base.clone()
        },
        RepairKey {
            output_identity: &other_format,
            ..base.clone()
        },
    ];
    let mut seen = std::collections::BTreeSet::from([reference]);
    for variant in variants {
        assert!(seen.insert(variant.digest().unwrap()), "{variant:?}");
    }
}

#[test]
fn repair_state_requires_pointer_version_10() {
    let state = repairs(vec![valid_entry()]);
    let mut pointer = pointer_with(state.clone());
    assert!(pointer.has_valid_schema_version());
    assert!(decode(&pointer).is_ok());

    // A binary that predates version 11 refuses the pointer instead of dropping `repairs`.
    assert!(!pointer.schema_version_valid_through(POINTER_SCHEMA_VERSION_RUN_INDEX));
    // A pointer at 9 that holds the field is refused by every binary.
    pointer.schema_version = POINTER_SCHEMA_VERSION_RUN_INDEX;
    assert!(!pointer.has_valid_schema_version());
    assert_eq!(decode(&pointer), Err(CommitError::InvalidPointer));
    assert_eq!(
        crate::commit::safe_commit_error(&CommitError::InvalidPointer),
        "control_state_invalid"
    );
    // A pointer after the newest version is refused too.
    pointer.schema_version = POINTER_SCHEMA_VERSION_REPAIRS + 1;
    assert_eq!(decode(&pointer), Err(CommitError::InvalidPointer));
}

#[test]
fn a_version_10_pointer_without_repair_state_is_valid_and_a_version_9_one_without_it_too() {
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_RUN_INDEX,
        ..CommitPointer::default()
    };
    assert!(decode(&pointer).is_ok());
    assert!(pointer.schema_version_valid_through(POINTER_SCHEMA_VERSION_RUN_INDEX));
    pointer.schema_version = POINTER_SCHEMA_VERSION_REPAIRS;
    assert!(decode(&pointer).is_ok());
}

#[test]
fn the_field_stays_when_the_last_entry_leaves() {
    let mut state = repairs(vec![valid_entry()]);
    state.entries.clear();
    let pointer = pointer_with(state);
    let bytes = serde_json::to_vec(&pointer).unwrap();
    assert!(
        String::from_utf8_lossy(&bytes).contains(r#""repairs":{"next_sequence":2,"entries":{}}"#),
        "the counter that keeps IDs unique is kept"
    );
    assert_eq!(decode(&pointer).unwrap(), pointer);
}

#[test]
fn a_repair_run_needs_its_entry_and_its_next_run_id() {
    let state = repairs(vec![valid_entry()]);
    let run = |run_id: &str, repair: Option<&str>| ActiveRun {
        repair_id: repair.map(str::to_owned),
        source_schema_observations: Default::default(),
        run_id: run_id.into(),
        attempt_id: "attempt".into(),
        owner: "owner".into(),
        fence: 1,
        lease_deadline: now() + ChronoDuration::minutes(1),
        created_at: Some(now()),
        manifest_inputs: ManifestInputs::default(),
        cursor_boundaries: BTreeMap::new(),
        resolved_secret_versions: BTreeMap::new(),
    };
    let with = |active: ActiveRun, schema_version: u32, repairs: Option<Repairs>| CommitPointer {
        schema_version,
        repairs,
        active_run: Some(active),
        ..CommitPointer::default()
    };
    // The entry has one run, so the active run is `repair-r1-1`.
    let good = with(
        run("repair-r1-1", Some("r1")),
        POINTER_SCHEMA_VERSION_REPAIRS,
        Some(state.clone()),
    );
    assert!(decode(&good).is_ok());
    assert_eq!(
        good.active_repair().map(|entry| entry.id.as_str()),
        Some("r1")
    );

    for (name, pointer) in [
        (
            "another run number",
            with(
                run("repair-r1-2", Some("r1")),
                POINTER_SCHEMA_VERSION_REPAIRS,
                Some(state.clone()),
            ),
        ),
        (
            "a run of another repair",
            with(
                run("repair-r2-1", Some("r1")),
                POINTER_SCHEMA_VERSION_REPAIRS,
                Some(state.clone()),
            ),
        ),
        (
            "an entry that does not exist",
            with(
                run("repair-r5-1", Some("r5")),
                POINTER_SCHEMA_VERSION_REPAIRS,
                Some(state.clone()),
            ),
        ),
        (
            "no repairs field",
            with(
                run("repair-r1-1", Some("r1")),
                POINTER_SCHEMA_VERSION_REPAIRS,
                None,
            ),
        ),
        (
            "a repair run at version 9",
            with(run("repair-r1-1", Some("r1")), 9, Some(state.clone())),
        ),
    ] {
        assert_eq!(decode(&pointer), Err(CommitError::InvalidPointer), "{name}");
    }

    // A live run's lease at version 11 carries no repair.
    let live = with(
        run("run-1", None),
        POINTER_SCHEMA_VERSION_REPAIRS,
        Some(state),
    );
    assert!(decode(&live).is_ok());
    assert_eq!(live.active_repair(), None);
    // Version 9 refuses a `repair_id` even without the field.
    let at_nine = with(run("repair-r1-1", Some("r1")), 9, None);
    assert!(!at_nine.has_valid_schema_version());
}

#[test]
fn a_history_entry_names_its_repair_at_version_10_only() {
    let committed = |repair: Option<&str>| CommittedRun {
        repair_id: repair.map(str::to_owned),
        source_schema_observation: None,
        run_id: "repair-r1-1".into(),
        attempt_id: "attempt".into(),
        stream: "items".into(),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        objects: vec![object("staging/conn/repair-r1-1/attempt/part-0.avro", 1)],
        prepared_record: None,
    };
    let mut pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION_REPAIRS,
        history: vec![committed(Some("r1"))],
        ..CommitPointer::default()
    };
    // The repair may have left the pointer since (abandoned): its history entry keeps the name.
    assert!(decode(&pointer).is_ok());
    pointer.schema_version = POINTER_SCHEMA_VERSION_RUN_INDEX;
    assert_eq!(decode(&pointer), Err(CommitError::InvalidPointer));
    pointer.schema_version = POINTER_SCHEMA_VERSION_REPAIRS;
    pointer.history = vec![committed(Some("x1"))];
    assert_eq!(decode(&pointer), Err(CommitError::InvalidPointer));
    // An entry without a repair is the entry older binaries wrote, byte for byte.
    let plain = serde_json::to_string(&committed(None)).unwrap();
    assert!(!plain.contains("repair_id"));
}

#[test]
fn older_pointers_read_and_write_back_the_same_bytes() {
    for version in [POINTER_SCHEMA_VERSION, POINTER_SCHEMA_VERSION_RUN_INDEX] {
        let pointer = CommitPointer {
            schema_version: version,
            fencing_epoch: 3,
            history: vec![CommittedRun {
                repair_id: None,
                source_schema_observation: None,
                run_id: "run-1".into(),
                attempt_id: "attempt-1".into(),
                stream: "items".into(),
                mode: WriteMode::Append,
                source_mode: SourceSyncMode::Incremental,
                objects: Vec::new(),
                prepared_record: None,
            }],
            ..CommitPointer::default()
        };
        let bytes = serde_json::to_vec(&pointer).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("repair"), "an older pointer names no repair");
        let decoded = decode_pointer(&bytes).unwrap();
        assert_eq!(decoded.repairs, None);
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
    }
}

#[test]
fn a_transition_that_clones_the_pointer_keeps_the_repairs() {
    // Every live transition starts from the pointer it read. The field is part of the struct, so
    // a commit, a reset or an import that changes other fields writes `repairs` back unchanged.
    let mut store = MemoryStore::default();
    let path = "pipelines/conn/commit-pointer.json";
    let state = repairs(vec![valid_entry()]);
    let pointer = pointer_with(state.clone());
    store.objects.insert(
        path.into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );
    store.next_generation = 1;
    let timeout = std::time::Duration::from_secs(1);
    reset_stream_state(&mut store, "conn", "items", "reset-1", now(), timeout).unwrap();
    let after: CommitPointer = serde_json::from_slice(&store.objects[path].bytes).unwrap();
    assert_eq!(after.repairs, Some(state));
    assert_eq!(after.schema_version, POINTER_SCHEMA_VERSION_REPAIRS);
}
