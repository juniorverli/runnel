use super::*;
use std::collections::BTreeMap;

#[derive(Default)]
struct Control {
    values: BTreeMap<String, (u64, Vec<u8>)>,
    generation: u64,
    refuse_skipped: bool,
}

impl LeaseSupervisor for Control {
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_timeout(
        &self,
        _: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, ExecutionError> {
        Ok(timeout)
    }

    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn read_source_job_record(
        &mut self,
        key: &str,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<Option<(u64, Vec<u8>)>, ExecutionError> {
        Ok(self.values.get(key).cloned())
    }

    fn compare_and_swap_source_job_record(
        &mut self,
        key: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: DateTime<Utc>,
        _: Duration,
    ) -> Result<u64, ExecutionError> {
        if self.refuse_skipped
            && SourceJobRecord::decode(&bytes)?.status == SourceJobStatus::Skipped
        {
            return Err(ExecutionError::SourceJobControl);
        }
        if expected_generation != self.values.get(key).map(|(generation, _)| *generation) {
            return Err(ExecutionError::SourceJobControl);
        }
        self.generation += 1;
        self.values.insert(key.to_owned(), (self.generation, bytes));
        Ok(self.generation)
    }
}

struct TestClock {
    now: DateTime<Utc>,
    elapsed: Duration,
    sleeps: usize,
}

impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        self.now
    }

    fn elapsed(&self) -> Duration {
        self.elapsed
    }

    fn sleep(&mut self, duration: Duration) {
        self.sleeps += 1;
        self.elapsed += duration;
        self.now += chrono::Duration::from_std(duration).unwrap();
    }
}

fn identity() -> SourceJobIdentity {
    SourceJobIdentity {
        run_id: "run-1".into(),
        stream_key: "[null,\"orders\"]".into(),
        partition_key: "all".into(),
        request_digest: "a".repeat(64),
    }
}

fn instant(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .unwrap()
        .with_timezone(&Utc)
}

#[test]
fn async_preflight_follows_failed_attempts_and_never_reopens_terminal_or_ambiguous_jobs() {
    let now = instant("2026-10-03T12:00:00Z");
    let clock = TestClock {
        now,
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    let mut control = Control::default();
    assert_eq!(
        async_job_preflight(
            &mut control,
            &clock,
            None,
            &identity(),
            Duration::from_secs(60)
        ),
        Ok(AsyncJobPreflight::Absent)
    );
    let mut first =
        SourceJobRecord::new(identity(), now, now + chrono::Duration::seconds(30)).unwrap();
    first.mark_running("job-failed".into()).unwrap();
    first.mark_terminal(SourceJobStatus::Failed, now).unwrap();
    control.values.insert(
        first.identity.control_key().unwrap(),
        (1, first.encode().unwrap()),
    );
    assert_eq!(
        async_job_preflight(
            &mut control,
            &clock,
            None,
            &identity(),
            Duration::from_secs(60)
        ),
        Ok(AsyncJobPreflight::Existing)
    );
    let next_identity = attempt_identity(&identity(), 1).unwrap();
    let mut next = SourceJobRecord::new(
        next_identity.clone(),
        now,
        now + chrono::Duration::seconds(30),
    )
    .unwrap();
    let key = next_identity.control_key().unwrap();
    control
        .values
        .insert(key.clone(), (2, next.encode().unwrap()));
    assert_eq!(
        async_job_preflight(
            &mut control,
            &clock,
            None,
            &identity(),
            Duration::from_secs(60)
        ),
        Ok(AsyncJobPreflight::Creating)
    );
    next.mark_ignored().unwrap();
    control.values.insert(key, (3, next.encode().unwrap()));
    let before = control.values.clone();
    assert_eq!(
        async_job_preflight(
            &mut control,
            &clock,
            None,
            &identity(),
            Duration::from_secs(60)
        ),
        Ok(AsyncJobPreflight::Skipped)
    );
    let expired_clock = TestClock {
        now: now + chrono::Duration::hours(1),
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    assert_eq!(
        async_job_preflight(
            &mut control,
            &expired_clock,
            None,
            &identity(),
            Duration::from_secs(60)
        ),
        Ok(AsyncJobPreflight::Skipped)
    );
    assert_eq!(control.values, before);
}

#[test]
fn async_preflight_keeps_cancellation_deadline_and_lease_checks() {
    struct Cancelled;
    impl CancellationPort for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
    }
    struct LostLease;
    impl LeaseSupervisor for LostLease {
        fn before_effect(&mut self, _: DateTime<Utc>) -> Result<(), ExecutionError> {
            Err(ExecutionError::Lease)
        }
        fn bound_timeout(&self, _: DateTime<Utc>, _: Duration) -> Result<Duration, ExecutionError> {
            panic!("lost lease must stop first")
        }
        fn record_secret_versions(
            &mut self,
            _: &BTreeMap<String, String>,
            _: DateTime<Utc>,
        ) -> Result<(), ExecutionError> {
            Ok(())
        }
    }
    let clock = TestClock {
        now: instant("2026-10-03T12:00:00Z"),
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    let mut control = Control::default();
    assert_eq!(
        async_job_preflight(
            &mut control,
            &clock,
            Some(&Cancelled),
            &identity(),
            Duration::from_secs(60)
        ),
        Err(ExecutionError::Cancelled)
    );
    assert_eq!(
        async_job_preflight(&mut control, &clock, None, &identity(), Duration::ZERO),
        Err(ExecutionError::Deadline)
    );
    assert_eq!(
        async_job_preflight(
            &mut LostLease,
            &clock,
            None,
            &identity(),
            Duration::from_secs(60)
        ),
        Err(ExecutionError::Lease)
    );
    assert!(control.values.is_empty());
}

#[test]
fn source_job_key_is_stable_and_does_not_contain_identity_material() {
    let key = identity().control_key().unwrap();
    assert_eq!(key, identity().control_key().unwrap());
    assert_eq!(key.len(), 64);
    assert!(!key.contains("orders"));
    assert!(!key.contains(&"a".repeat(64)));
    let next_logical_run = SourceJobIdentity {
        run_id: "run-2".into(),
        ..identity()
    };
    assert_ne!(key, next_logical_run.control_key().unwrap());
}

#[test]
fn source_job_record_round_trips_and_requires_valid_transitions() {
    let now = instant("2026-10-03T12:00:00Z");
    let expiry = instant("2026-10-03T13:00:00Z");
    let mut record = SourceJobRecord::new(identity(), now, expiry).unwrap();
    assert_eq!(record.status, SourceJobStatus::Creating);
    assert!(
        record
            .mark_terminal(SourceJobStatus::Completed, now)
            .is_err()
    );
    record.mark_running("provider-job-123".into()).unwrap();
    assert_eq!(record.status, SourceJobStatus::Running);
    record
        .mark_completed("https://example.invalid/export.csv".into())
        .unwrap();
    assert_eq!(record.status, SourceJobStatus::Completed);
    assert!(record.mark_terminal(SourceJobStatus::Running, now).is_err());

    let bytes = record.encode().unwrap();
    assert_eq!(SourceJobRecord::decode(&bytes).unwrap(), record);
}

#[test]
fn malformed_or_oversized_source_job_records_fail_closed() {
    let now = instant("2026-10-03T12:00:00Z");
    assert!(SourceJobRecord::new(identity(), now, now).is_err());
    assert!(SourceJobRecord::decode(b"{\"version\":2}").is_err());
    assert!(SourceJobRecord::decode(&vec![b' '; MAX_SOURCE_JOB_RECORD_BYTES + 1]).is_err());

    let invalid = SourceJobRecord::new(
        SourceJobIdentity {
            request_digest: "A".repeat(64),
            ..identity()
        },
        now,
        instant("2026-10-03T13:00:00Z"),
    );
    assert!(invalid.is_err());
}

#[test]
fn active_source_jobs_cannot_resume_after_expiry_but_terminal_records_are_readable() {
    let created = instant("2026-10-03T12:00:00Z");
    let expires = instant("2026-10-03T13:00:00Z");
    let mut running = SourceJobRecord::new(identity(), created, expires).unwrap();
    running.mark_running("provider-job-123".into()).unwrap();
    let bytes = running.encode().unwrap();
    assert!(SourceJobRecord::decode_for_resume(&bytes, expires).is_err());
    assert!(SourceJobRecord::decode_for_resume(&bytes, instant("2026-10-03T12:59:59Z")).is_ok());

    running
        .mark_completed("https://example.invalid/export.csv".into())
        .unwrap();
    assert!(SourceJobRecord::decode_for_resume(&running.encode().unwrap(), expires).is_ok());
}

#[test]
fn async_status_maps_are_case_insensitive_and_reject_ambiguous_states() {
    let mapping = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap",
        "running":["IN_PROGRESS"],
        "completed":["DONE"],
        "failed":["ERROR"],
        "timeout":["EXPIRED"],
        "skipped":["NO_DATA"]
    }))
    .unwrap();
    assert_eq!(
        mapping.classify("in_progress").unwrap(),
        SourceJobStatus::Running
    );
    assert_eq!(
        mapping.classify("no_data").unwrap(),
        SourceJobStatus::Skipped
    );
    assert!(
        AsyncJobStatusMap::compile(&serde_json::json!({
            "type":"AsyncJobStatusMap",
            "running":["DONE"],
            "completed":["done"],
            "failed":["ERROR"],
            "timeout":["EXPIRED"]
        }))
        .is_err()
    );
}

#[test]
fn completed_async_job_resumes_download_without_recreating_or_repolling() {
    let mut control = Control::default();
    let mut clock = TestClock {
        now: instant("2026-10-03T12:00:00Z"),
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    let statuses = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap",
        "running":["RUNNING"],
        "completed":["DONE"],
        "failed":["ERROR"],
        "timeout":["EXPIRED"]
    }))
    .unwrap();
    let mut creates = 0;
    let mut polls = 0;
    let first = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(60),
        Duration::from_secs(1),
        5,
        128,
        |_| {
            creates += 1;
            Ok("job-1".into())
        },
        |job_id, _| {
            polls += 1;
            assert_eq!(job_id, "job-1");
            Ok(AsyncPollResult {
                status: "DONE".into(),
                download_target: Some("https://example.invalid/result.csv".into()),
            })
        },
        |target, limit, _| {
            assert_eq!(target, "https://example.invalid/result.csv");
            assert_eq!(limit, 128);
            Ok(b"id,name\n1,Ada\n".to_vec())
        },
    )
    .unwrap();
    assert_eq!(first, Some(b"id,name\n1,Ada\n".to_vec()));

    let resumed = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(60),
        Duration::from_secs(1),
        5,
        128,
        |_| panic!("a persisted job must not be created again"),
        |_, _| panic!("a persisted completed job must not be polled again"),
        |target, _, _| {
            assert_eq!(target, "https://example.invalid/result.csv");
            Ok(b"id,name\n1,Ada\n".to_vec())
        },
    )
    .unwrap();
    assert_eq!(resumed, first);
    assert_eq!(creates, 1);
    assert_eq!(polls, 1);
}

#[test]
fn explicit_ignore_is_durable_in_every_phase_and_cas_refusal_fails_the_run() {
    let statuses = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap", "running":["RUNNING"], "completed":["DONE"],
        "failed":["ERROR"], "timeout":["EXPIRED"]
    }))
    .unwrap();
    for phase in ["create", "poll", "download", "resumed_download"] {
        for refuse_skipped in [false, true] {
            let mut control = Control {
                refuse_skipped,
                ..Default::default()
            };
            let mut clock = TestClock {
                now: instant("2026-10-03T12:00:00Z"),
                elapsed: Duration::ZERO,
                sleeps: 0,
            };
            if phase == "resumed_download" {
                let mut completed =
                    SourceJobRecord::new(identity(), clock.now(), instant("2026-10-03T13:00:00Z"))
                        .unwrap();
                completed.mark_running("job-1".into()).unwrap();
                completed
                    .mark_completed("https://example.invalid/result.json".into())
                    .unwrap();
                control.values.insert(
                    identity().control_key().unwrap(),
                    (1, completed.encode().unwrap()),
                );
                control.generation = 1;
            }
            let result = execute_async_job(
                &mut control,
                &mut clock,
                None,
                identity(),
                &statuses,
                Duration::from_secs(60),
                Duration::from_secs(1),
                2,
                128,
                |_| {
                    assert_ne!(phase, "resumed_download");
                    if phase == "create" {
                        Err(ExecutionError::AsyncJobIgnored)
                    } else {
                        Ok("job-1".into())
                    }
                },
                |_, _| {
                    assert_ne!(phase, "create");
                    assert_ne!(phase, "resumed_download");
                    if phase == "poll" {
                        Err(ExecutionError::AsyncJobIgnored)
                    } else {
                        Ok(AsyncPollResult {
                            status: "DONE".into(),
                            download_target: Some("https://example.invalid/result.json".into()),
                        })
                    }
                },
                |_, _, _| {
                    assert!(matches!(phase, "download" | "resumed_download"));
                    Err(ExecutionError::AsyncJobIgnored)
                },
            );
            let key = identity().control_key().unwrap();
            let record = SourceJobRecord::decode(&control.values[&key].1).unwrap();
            if refuse_skipped {
                assert_eq!(result, Err(ExecutionError::SourceJobControl), "{phase}");
                assert_ne!(record.status, SourceJobStatus::Skipped);
                continue;
            }
            assert_eq!(result, Ok(None), "{phase}");
            assert_eq!(record.status, SourceJobStatus::Skipped);
            assert_eq!(
                record.provider_job_id.as_deref(),
                (phase != "create").then_some("job-1")
            );
            assert!(record.download_target.is_none());
            clock.now += chrono::Duration::hours(2);
            let generation = control.generation;
            assert_eq!(
                execute_async_job(
                    &mut control,
                    &mut clock,
                    None,
                    identity(),
                    &statuses,
                    Duration::from_secs(60),
                    Duration::from_secs(1),
                    2,
                    128,
                    |_| panic!("durably skipped job must not be created"),
                    |_, _| panic!("durably skipped job must not be polled"),
                    |_, _, _| panic!("durably skipped job must not be downloaded"),
                ),
                Ok(None)
            );
            assert_eq!(control.generation, generation);
        }
    }
}

#[test]
fn ambiguous_create_remains_creating_and_fails_closed_on_resume() {
    let mut control = Control::default();
    let mut clock = TestClock {
        now: instant("2026-10-03T12:00:00Z"),
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    let statuses = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap",
        "running":["RUNNING"],"completed":["DONE"],"failed":["ERROR"],"timeout":["EXPIRED"]
    }))
    .unwrap();
    let first = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(60),
        Duration::from_secs(1),
        2,
        128,
        |_| Err(ExecutionError::Http),
        |_, _| panic!("ambiguous create cannot proceed to polling"),
        |_, _, _| panic!("ambiguous create cannot download"),
    );
    assert_eq!(first, Err(ExecutionError::Http));
    let record =
        SourceJobRecord::decode(&control.values[&identity().control_key().unwrap()].1).unwrap();
    assert_eq!(record.status, SourceJobStatus::Creating);

    let resumed = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(60),
        Duration::from_secs(1),
        2,
        128,
        |_| panic!("never create again after an ambiguous result"),
        |_, _| panic!("must fail before polling"),
        |_, _, _| panic!("must fail before download"),
    );
    assert_eq!(resumed, Err(ExecutionError::SourceJobControl));
}

#[test]
fn oversized_async_download_fails_before_returning_bytes() {
    let mut control = Control::default();
    let mut clock = TestClock {
        now: instant("2026-10-03T12:00:00Z"),
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    let statuses = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap",
        "running":["RUNNING"],"completed":["DONE"],"failed":["ERROR"],"timeout":["EXPIRED"]
    }))
    .unwrap();
    let result = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(60),
        Duration::from_secs(1),
        2,
        4,
        |_| Ok("job-large".into()),
        |_, _| {
            Ok(AsyncPollResult {
                status: "DONE".into(),
                download_target: Some("https://example.invalid/result".into()),
            })
        },
        |_, _, _| Ok(b"too many bytes".to_vec()),
    );
    assert_eq!(result, Err(ExecutionError::Budget));
    assert_eq!(
        SourceJobRecord::decode(&control.values[&identity().control_key().unwrap()].1)
            .unwrap()
            .status,
        SourceJobStatus::Completed
    );
}

#[test]
fn running_async_job_resumes_after_the_poll_limit_without_creating_a_duplicate() {
    let mut control = Control::default();
    let mut clock = TestClock {
        now: instant("2026-10-03T12:00:00Z"),
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    let statuses = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap",
        "running":["RUNNING"],
        "completed":["DONE"],
        "failed":["ERROR"],
        "timeout":["EXPIRED"]
    }))
    .unwrap();
    let mut create_calls = 0;
    let mut first_poll_calls = 0;
    let first = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(60),
        Duration::from_secs(1),
        2,
        128,
        |_| {
            create_calls += 1;
            Ok("job-resume".into())
        },
        |job_id, _| {
            first_poll_calls += 1;
            assert_eq!(job_id, "job-resume");
            Ok(AsyncPollResult {
                status: "RUNNING".into(),
                download_target: None,
            })
        },
        |_, _, _| panic!("a running job cannot download yet"),
    );
    assert_eq!(first, Err(ExecutionError::Budget));
    assert_eq!(create_calls, 1);
    assert_eq!(first_poll_calls, 2);

    let resumed = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(60),
        Duration::from_secs(1),
        2,
        128,
        |_| panic!("a persisted running job must not be recreated"),
        |job_id, _| {
            assert_eq!(job_id, "job-resume");
            Ok(AsyncPollResult {
                status: "DONE".into(),
                download_target: Some("https://example.invalid/export.jsonl".into()),
            })
        },
        |target, _, _| {
            assert_eq!(target, "https://example.invalid/export.jsonl");
            Ok(b"{\"id\":1}\n".to_vec())
        },
    )
    .unwrap();
    assert_eq!(resumed, Some(b"{\"id\":1}\n".to_vec()));
}

#[test]
fn failed_and_timed_out_provider_jobs_are_persisted_as_terminal_errors() {
    let statuses = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap",
        "running":["RUNNING"],
        "completed":["DONE"],
        "failed":["ERROR"],
        "timeout":["EXPIRED"]
    }))
    .unwrap();
    for (provider_status, expected_status) in [
        ("ERROR", SourceJobStatus::Failed),
        ("EXPIRED", SourceJobStatus::Expired),
    ] {
        let mut control = Control::default();
        let mut clock = TestClock {
            now: instant("2026-10-03T12:00:00Z"),
            elapsed: Duration::ZERO,
            sleeps: 0,
        };
        let result = execute_async_job(
            &mut control,
            &mut clock,
            None,
            identity(),
            &statuses,
            Duration::from_secs(60),
            Duration::from_secs(1),
            2,
            128,
            |_| Ok("job-terminal".into()),
            |_, _| {
                Ok(AsyncPollResult {
                    status: provider_status.into(),
                    download_target: None,
                })
            },
            |_, _, _| panic!("terminal jobs must not download"),
        );
        assert_eq!(result, Err(ExecutionError::Response));
        let record =
            SourceJobRecord::decode(&control.values[&identity().control_key().unwrap()].1).unwrap();
        assert_eq!(record.status, expected_status);
    }
}

#[test]
fn poll_wait_that_cannot_fit_fails_before_sleeping() {
    let statuses = AsyncJobStatusMap::compile(&serde_json::json!({
        "type":"AsyncJobStatusMap",
        "running":["RUNNING"],
        "completed":["DONE"],
        "failed":["ERROR"],
        "timeout":["EXPIRED"]
    }))
    .unwrap();
    let mut control = Control::default();
    let mut clock = TestClock {
        now: instant("2026-10-03T12:00:00Z"),
        elapsed: Duration::ZERO,
        sleeps: 0,
    };
    let result = execute_async_job(
        &mut control,
        &mut clock,
        None,
        identity(),
        &statuses,
        Duration::from_secs(5),
        Duration::from_secs(5),
        2,
        128,
        |_| Ok("job-wait".into()),
        |_, _| {
            Ok(AsyncPollResult {
                status: "RUNNING".into(),
                download_target: None,
            })
        },
        |_, _, _| panic!("a running job cannot download"),
    );
    assert_eq!(result, Err(ExecutionError::Deadline));
    assert_eq!(clock.sleeps, 0);
    assert_eq!(
        SourceJobRecord::decode(&control.values[&identity().control_key().unwrap()].1)
            .unwrap()
            .status,
        SourceJobStatus::Running,
        "a run deadline must preserve the provider job for a later attempt"
    );
}
