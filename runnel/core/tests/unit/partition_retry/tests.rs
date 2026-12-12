use super::*;
use serde_json::json;

fn at(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&Utc)
}

fn partition(id: &str) -> Map<String, Value> {
    Map::from_iter([("survey_id".to_owned(), json!(id))])
}

fn codes(errors: &[Diagnostic]) -> Vec<String> {
    errors
        .iter()
        .map(|error| format!("{} {}", error.code, error.path))
        .collect()
}

#[test]
fn an_empty_block_takes_every_default() {
    let config = PartitionRetryConfig::parse(&json!({}), "/streams/0/partition_retry").unwrap();
    assert_eq!(config, PartitionRetryConfig::default());
    assert_eq!(config.retention, TimeDelta::hours(24));
    assert_eq!(config.max_retries_per_run, 50);
    assert_eq!(config.max_entries, 200);
}

#[test]
fn every_field_is_read_and_checked_against_its_bounds() {
    let config = PartitionRetryConfig::parse(
        &json!({"retention": "PT6H", "max_retries_per_run": 5, "max_entries": 10,
                "initial_backoff": "PT30S", "max_backoff": "PT10M"}),
        "/p",
    )
    .unwrap();
    assert_eq!(config.retention, TimeDelta::hours(6));
    assert_eq!(config.max_retries_per_run, 5);
    assert_eq!(config.max_entries, 10);
    assert_eq!(config.initial_backoff, TimeDelta::seconds(30));
    assert_eq!(config.max_backoff, TimeDelta::minutes(10));
    for (block, path) in [
        (json!({"retention": "P8D"}), "/p/retention"),
        (json!({"retention": "PT30S"}), "/p/retention"),
        (json!({"retention": "P1M"}), "/p/retention"),
        (json!({"retention": 3600}), "/p/retention"),
        (json!({"max_retries_per_run": 0}), "/p/max_retries_per_run"),
        (json!({"max_entries": 1001}), "/p/max_entries"),
        (json!({"initial_backoff": "PT0S"}), "/p/initial_backoff"),
        (json!({"max_backoff": "P2D"}), "/p/max_backoff"),
        (
            json!({"initial_backoff": "PT2H", "max_backoff": "PT1H"}),
            "/p/initial_backoff",
        ),
        (json!({"lookback": "PT5M"}), "/p/lookback"),
    ] {
        let errors = PartitionRetryConfig::parse(&block, "/p").unwrap_err();
        assert_eq!(
            codes(&errors),
            [format!("RNL-PARTITION-RETRY-CONFIG-INVALID {path}")],
            "{block}"
        );
    }
    assert!(PartitionRetryConfig::parse(&json!(true), "/p").is_err());
}

#[test]
fn the_backoff_doubles_from_the_initial_wait_to_the_cap() {
    let config = PartitionRetryConfig::default();
    let waits = (1..=8)
        .map(|attempts| config.backoff(attempts).num_minutes())
        .collect::<Vec<_>>();
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60]);
    assert_eq!(config.backoff(u32::MAX), TimeDelta::hours(1));
    // A day of retries with the defaults: the schedule the design promises.
    let mut elapsed = TimeDelta::zero();
    let mut attempts = 1;
    while elapsed + config.backoff(attempts) < TimeDelta::hours(24) {
        elapsed += config.backoff(attempts);
        attempts += 1;
    }
    assert!(attempts <= 30, "{attempts} attempts in a day");
}

#[test]
fn the_state_key_is_a_digest_of_the_stream_and_never_a_partition_key() {
    let key = owed_state_key(r#"[null,"survey_memos"]"#);
    assert_eq!(key.len(), 64);
    assert!(key.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_ne!(key, owed_state_key(r#"[null,"surveys"]"#));
}

#[test]
fn the_stored_set_round_trips_and_refuses_what_it_did_not_write() {
    let entry = OwedEntry {
        partition: partition("c1"),
        first_seen: at("2026-11-21T10:00:00Z"),
        attempts: 2,
        next_attempt: at("2026-11-21T10:03:00Z"),
        reason: OwedReason::NotReady,
    };
    let stored = encode_owed(std::slice::from_ref(&entry));
    assert_eq!(
        stored,
        json!({"version": 1, "owed": [{"partition": {"survey_id": "c1"},
            "first_seen": "2026-11-21T10:00:00Z", "attempts": 2,
            "next_attempt": "2026-11-21T10:03:00Z", "reason": "not_ready"}]})
    );
    assert_eq!(decode_owed(&stored), Some(vec![entry]));
    let mut bad = Vec::new();
    for edit in [
        json!({"version": 2}),
        json!({"extra": true}),
        json!({"owed": [{"partition": {}}]}),
    ] {
        let mut value = stored.clone();
        for (key, field) in edit.as_object().unwrap() {
            value[key] = field.clone();
        }
        bad.push(value);
    }
    let entry_edits = [
        ("attempts", json!(0)),
        ("reason", json!("lost")),
        ("first_seen", json!("2026-11-21T10:00:00+01:00")),
        ("next_attempt", json!("soon")),
        ("partition", json!({})),
        ("partition", json!({"survey_id": "x".repeat(600)})),
    ];
    for (field, value) in entry_edits {
        let mut edited = stored.clone();
        edited["owed"][0][field] = value;
        bad.push(edited);
    }
    let mut extra = stored.clone();
    extra["owed"][0]["note"] = json!("x");
    bad.push(extra);
    for value in bad {
        assert_eq!(decode_owed(&value), None, "{value}");
    }
}

#[test]
fn a_file_status_makes_its_partition_owed_only_when_a_later_read_can_land_it() {
    for (status, reason, owed) in [
        ("deferred", Some("file_count"), Some(OwedReason::Deferred)),
        ("failed", Some("http_5xx"), Some(OwedReason::Failed)),
        ("expired", Some("signature"), Some(OwedReason::Expired)),
        ("skipped", Some("no_url"), Some(OwedReason::NoUrl)),
        ("skipped", Some("too_large"), None),
        ("stored", None, None),
        ("reused", None, None),
        ("missing", Some("not_found"), None),
        ("auth_failed", Some("credentials"), None),
    ] {
        assert_eq!(OwedReason::of_file(status, reason), owed, "{status}");
    }
}

fn ledger(config: PartitionRetryConfig, entries: &[(&str, &str, u32, &str)]) -> OwedLedger {
    let now = at("2026-11-21T12:00:00Z");
    OwedLedger::new(
        config,
        entries.iter().map(|(id, first, attempts, next)| {
            (
                format!("key-{id}"),
                OwedEntry {
                    partition: partition(id),
                    first_seen: at(first),
                    attempts: *attempts,
                    next_attempt: at(next),
                    reason: OwedReason::NotReady,
                },
            )
        }),
        now,
    )
}

#[test]
fn a_new_owed_partition_waits_its_backoff_and_lands_late_on_a_later_read() {
    let now = at("2026-11-21T12:00:00Z");
    let mut first = ledger(PartitionRetryConfig::default(), &[]);
    first
        .observe(
            "key-c1".into(),
            &partition("c1"),
            PartitionOutcome::Owed(OwedReason::NotReady),
            now,
        )
        .unwrap();
    first
        .observe(
            "key-c2".into(),
            &partition("c2"),
            PartitionOutcome::Settled,
            now,
        )
        .unwrap();
    assert!(first.due(now).is_empty(), "read in this run");
    let (stored, report) = first.finish().unwrap();
    assert_eq!(report.owed, 1);
    assert_eq!(report.pending, 1);
    let entries = decode_owed(&stored.unwrap()).unwrap();
    assert_eq!(entries[0].next_attempt, now + TimeDelta::minutes(1));

    let later = now + TimeDelta::seconds(30);
    let mut second = OwedLedger::new(
        PartitionRetryConfig::default(),
        [("key-c1".to_owned(), entries[0].clone())],
        later,
    );
    assert!(second.due(later).is_empty(), "not due before its backoff");
    let due_at = now + TimeDelta::minutes(1);
    let due = second.due(due_at);
    assert_eq!(due, [("key-c1".to_owned(), partition("c1"))]);
    second
        .observe(
            "key-c1".into(),
            &due[0].1,
            PartitionOutcome::Settled,
            due_at,
        )
        .unwrap();
    let (stored, report) = second.finish().unwrap();
    assert_eq!(stored, None, "an empty set is not stored");
    assert_eq!(
        (report.retried, report.landed_late, report.pending),
        (1, 1, 0)
    );
}

#[test]
fn an_owed_partition_read_again_and_still_owed_backs_off_and_keeps_its_first_sighting() {
    let now = at("2026-11-21T12:00:00Z");
    let mut ledger = ledger(
        PartitionRetryConfig::default(),
        &[("c1", "2026-11-21T11:00:00Z", 3, "2026-11-21T11:59:00Z")],
    );
    let due = ledger.due(now);
    ledger
        .observe(
            due[0].0.clone(),
            &due[0].1,
            PartitionOutcome::Owed(OwedReason::Expired),
            now,
        )
        .unwrap();
    let (stored, report) = ledger.finish().unwrap();
    let entry = &decode_owed(&stored.unwrap()).unwrap()[0];
    assert_eq!(entry.attempts, 4);
    assert_eq!(entry.first_seen, at("2026-11-21T11:00:00Z"));
    assert_eq!(entry.next_attempt, now + TimeDelta::minutes(8));
    assert_eq!(entry.reason, OwedReason::Expired);
    assert_eq!((report.retried, report.owed, report.landed_late), (1, 0, 0));
}

#[test]
fn an_entry_past_its_retention_is_dropped_before_any_read_and_a_gone_one_on_its_read() {
    let now = at("2026-11-21T12:00:00Z");
    let mut ledger = ledger(
        PartitionRetryConfig::default(),
        &[
            ("old", "2026-11-20T12:00:00Z", 29, "2026-11-21T11:00:00Z"),
            ("young", "2026-11-21T11:00:00Z", 2, "2026-11-21T11:00:00Z"),
        ],
    );
    let due = ledger.due(now);
    assert_eq!(due.len(), 1, "the old one is gone: {due:?}");
    ledger
        .observe(due[0].0.clone(), &due[0].1, PartitionOutcome::Gone, now)
        .unwrap();
    let (stored, report) = ledger.finish().unwrap();
    assert_eq!(stored, None);
    assert_eq!(
        report.dropped,
        BTreeMap::from([("gone".to_owned(), 1), ("retention".to_owned(), 1)])
    );
    assert_eq!(
        report.outcomes(),
        [
            ("retried", 1),
            ("dropped_retention", 1),
            ("dropped_gone", 1)
        ]
    );
}

#[test]
fn the_retry_pass_reads_the_earliest_due_first_and_postpones_past_its_cap() {
    let now = at("2026-11-21T12:00:00Z");
    let config = PartitionRetryConfig {
        max_retries_per_run: 2,
        ..PartitionRetryConfig::default()
    };
    let mut ledger = ledger(
        config,
        &[
            ("a", "2026-11-21T11:00:00Z", 1, "2026-11-21T11:50:00Z"),
            ("b", "2026-11-21T11:01:00Z", 1, "2026-11-21T11:40:00Z"),
            ("c", "2026-11-21T11:02:00Z", 1, "2026-11-21T11:45:00Z"),
            ("d", "2026-11-21T11:03:00Z", 1, "2026-11-21T12:30:00Z"),
        ],
    );
    let due = ledger
        .due(now)
        .into_iter()
        .map(|(key, _)| key)
        .collect::<Vec<_>>();
    assert_eq!(due, ["key-b", "key-c"]);
    ledger.postpone(1);
    let (_, report) = ledger.finish().unwrap();
    assert_eq!(
        report.postponed, 2,
        "a past the cap, and one the budget left"
    );
    assert_eq!(report.pending, 4);
}

#[test]
fn past_its_entry_cap_the_set_cannot_be_published() {
    let now = at("2026-11-21T12:00:00Z");
    let config = PartitionRetryConfig {
        max_entries: 1,
        ..PartitionRetryConfig::default()
    };
    let mut ledger = ledger(config, &[]);
    for name in ["a", "b"] {
        ledger
            .observe(
                name.into(),
                &partition(name),
                PartitionOutcome::Owed(OwedReason::NoUrl),
                now,
            )
            .unwrap();
    }
    assert_eq!(ledger.snapshot(), Err(ExecutionError::Budget));
    assert_eq!(ledger.entries.len(), 2);
    ledger
        .observe("a".into(), &partition("a"), PartitionOutcome::Settled, now)
        .unwrap();
    assert_eq!(ledger.finish().unwrap().1.pending, 1);
}

#[test]
fn past_its_byte_share_the_set_cannot_be_published() {
    let now = at("2026-11-21T12:00:00Z");
    let mut ledger = ledger(PartitionRetryConfig::default(), &[]);
    let wide = "x".repeat(400);
    for index in 0..100 {
        let id = format!("{wide}{index:03}");
        ledger
            .observe(
                index.to_string(),
                &partition(&id),
                PartitionOutcome::Owed(OwedReason::NotReady),
                now,
            )
            .unwrap();
    }
    assert_eq!(ledger.snapshot(), Err(ExecutionError::Budget));
    assert_eq!(ledger.entries.len(), 100);
    assert_eq!(ledger.finish(), Err(ExecutionError::Budget));
}

#[test]
fn an_oversized_partition_fails_when_it_becomes_owed() {
    let now = at("2026-11-21T12:00:00Z");
    let mut ledger = ledger(PartitionRetryConfig::default(), &[]);
    assert_eq!(
        ledger.observe(
            "huge".into(),
            &partition(&"y".repeat(600)),
            PartitionOutcome::Owed(OwedReason::NotReady),
            now
        ),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn a_disabled_set_reports_each_entry_it_drops() {
    assert_eq!(
        PartitionRetryReport::disabled(3).outcomes(),
        [("dropped_disabled", 3)]
    );
    assert!(PartitionRetryReport::disabled(0).is_empty());
}

fn watch(rows: usize, owed: Option<OwedReason>, ignored: bool) -> PartitionWatch {
    PartitionWatch {
        index: 0,
        retrying: false,
        rows,
        owed,
        ignored,
        accepted: false,
    }
}

#[test]
fn a_partition_with_no_row_is_owed_unless_the_source_ignored_it() {
    assert_eq!(
        watch(0, None, false).outcome(),
        PartitionOutcome::Owed(OwedReason::NotReady)
    );
    assert_eq!(watch(0, None, true).outcome(), PartitionOutcome::Gone);
}

#[test]
fn a_partition_with_rows_is_settled_unless_a_file_is_owed() {
    assert_eq!(watch(2, None, false).outcome(), PartitionOutcome::Settled);
    // A later page the source ignored does not undo the rows it gave.
    assert_eq!(watch(2, None, true).outcome(), PartitionOutcome::Settled);
    assert_eq!(
        watch(2, Some(OwedReason::Expired), false).outcome(),
        PartitionOutcome::Owed(OwedReason::Expired)
    );
}

#[test]
fn max_attempts_is_optional_and_checked_against_its_bounds() {
    let none = PartitionRetryConfig::parse(&json!({}), "/p").unwrap();
    assert_eq!(none.max_attempts, None);
    let six = PartitionRetryConfig::parse(&json!({"max_attempts": 6}), "/p").unwrap();
    assert_eq!(six.max_attempts, Some(6));
    for block in [
        json!({"max_attempts": 1}),
        json!({"max_attempts": 0}),
        json!({"max_attempts": 1001}),
        json!({"max_attempts": "6"}),
    ] {
        let errors = PartitionRetryConfig::parse(&block, "/p").unwrap_err();
        assert_eq!(
            codes(&errors),
            ["RNL-PARTITION-RETRY-CONFIG-INVALID /p/max_attempts"],
            "{block}"
        );
    }
}

#[test]
fn a_partition_still_owed_at_max_attempts_leaves_the_set_and_is_counted() {
    let now = at("2026-11-21T12:00:00Z");
    let config = PartitionRetryConfig {
        max_attempts: Some(4),
        ..PartitionRetryConfig::default()
    };
    let mut ledger = ledger(
        config,
        &[
            ("last", "2026-11-21T11:00:00Z", 3, "2026-11-21T11:59:00Z"),
            ("early", "2026-11-21T11:00:00Z", 2, "2026-11-21T11:59:00Z"),
            ("lands", "2026-11-21T11:00:00Z", 3, "2026-11-21T11:59:00Z"),
        ],
    );
    let due = ledger.due(now);
    assert_eq!(due.len(), 3);
    for (key, partition) in &due {
        let outcome = if key == "key-lands" {
            PartitionOutcome::Settled
        } else {
            PartitionOutcome::Owed(OwedReason::NoUrl)
        };
        ledger
            .observe(key.clone(), partition, outcome, now)
            .unwrap();
    }
    let (stored, report) = ledger.finish().unwrap();
    let entries = decode_owed(&stored.unwrap()).unwrap();
    assert_eq!(entries.len(), 1, "only the partition below the limit stays");
    assert_eq!(entries[0].partition, partition("early"));
    assert_eq!(entries[0].attempts, 3);
    assert_eq!(
        (report.retried, report.landed_late, report.pending),
        (3, 1, 1)
    );
    assert_eq!(report.dropped.get("attempts"), Some(&1));
    assert!(report.outcomes().contains(&("dropped_attempts", 1)));
}

#[test]
fn without_max_attempts_a_partition_stays_until_retention() {
    let now = at("2026-11-21T12:00:00Z");
    let mut ledger = ledger(
        PartitionRetryConfig::default(),
        &[("c1", "2026-11-21T11:00:00Z", 500, "2026-11-21T11:59:00Z")],
    );
    let due = ledger.due(now);
    ledger
        .observe(
            due[0].0.clone(),
            &due[0].1,
            PartitionOutcome::Owed(OwedReason::NoUrl),
            now,
        )
        .unwrap();
    let (stored, report) = ledger.finish().unwrap();
    assert_eq!(decode_owed(&stored.unwrap()).unwrap()[0].attempts, 501);
    assert!(report.dropped.is_empty());
}

#[test]
fn the_first_fast_attempts_waits_stay_at_the_initial_backoff() {
    let plain = PartitionRetryConfig::default();
    let fast = PartitionRetryConfig {
        fast_attempts: Some(5),
        ..PartitionRetryConfig::default()
    };
    let waits = |config: &PartitionRetryConfig| {
        (1..=9)
            .map(|attempts| config.backoff(attempts).num_minutes())
            .collect::<Vec<_>>()
    };
    assert_eq!(waits(&plain), [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    assert_eq!(waits(&fast), [1, 1, 1, 1, 1, 2, 4, 8, 16]);
    assert_eq!(
        PartitionRetryConfig::parse(&json!({"fast_attempts": 5}), "/p")
            .unwrap()
            .fast_attempts,
        Some(5)
    );
    for block in [
        json!({"fast_attempts": 0}),
        json!({"fast_attempts": 101}),
        json!({"fast_attempts": "5"}),
    ] {
        let errors = PartitionRetryConfig::parse(&block, "/p").unwrap_err();
        assert_eq!(
            codes(&errors),
            ["RNL-PARTITION-RETRY-CONFIG-INVALID /p/fast_attempts"],
            "{block}"
        );
    }
}
