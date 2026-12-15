use super::*;
use crate::commit::{CasResult, CommitControlPort, CommitError, LeasePolicy, VersionedObject};

/// A control store no supervision decision here may touch: a renewal would write the pointer.
struct Untouched;

impl CommitControlPort for Untouched {
    fn read(
        &mut self,
        _: &str,
        _: Duration,
    ) -> std::result::Result<Option<VersionedObject>, CommitError> {
        panic!("unexpected control-store read")
    }

    fn create_immutable(
        &mut self,
        _: &str,
        _: Vec<u8>,
        _: Duration,
    ) -> std::result::Result<u64, CommitError> {
        panic!("unexpected control-store create")
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> std::result::Result<CasResult, CommitError> {
        panic!("unexpected control-store write")
    }
}

#[test]
fn an_effect_just_before_the_renewal_point_runs_past_it_instead_of_renewing_too_early() {
    // The GCS policy: a 90 s lease renewable from 30 s, effects of 10 s.
    let policy = LeasePolicy::new(
        Duration::from_secs(90),
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(600),
        Duration::from_secs(30),
    )
    .unwrap();
    let started = DateTime::parse_from_rfc3339("2026-10-16T12:00:00Z")
        .unwrap()
        .to_utc();
    let control = |store, cross_renewal_point| DestinationRunControl {
        store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 1,
        claimed_at: started,
        started_at: started,
        lease_deadline: started + chrono::Duration::seconds(90),
        policy,
        cross_renewal_point,
        destination_pins: BTreeMap::new(),
        cursor_boundary: Default::default(),
        http_validators: Default::default(),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    let near = started + chrono::Duration::seconds(29);
    // `renew_run` refuses a renewal before 30 s, so the commit's effect gets its full time
    // (ending well before the 90 s deadline) and nothing is written.
    let mut store = Untouched;
    let mut commit = control(&mut store, true);
    assert_eq!(
        commit.supervise_lease(near, Duration::from_secs(10)),
        Ok(Duration::from_secs(10))
    );
    // Other supervisors keep bounding the effect by the renewal point.
    let mut store = Untouched;
    let mut run = control(&mut store, false);
    assert_eq!(
        run.supervise_lease(near, Duration::from_secs(10)),
        Ok(Duration::from_secs(1))
    );
    // A third of the TTL before the deadline is the latest an effect may end.
    let mut store = Untouched;
    let mut late = control(&mut store, true);
    late.started_at = started - chrono::Duration::seconds(29);
    late.lease_deadline = started + chrono::Duration::seconds(35);
    assert_eq!(
        late.supervise_lease(started, Duration::from_secs(10)),
        Ok(Duration::from_secs(5))
    );
}

/// A run asks `before_effect` (which renews a due lease) and then, a moment later, `bound_timeout`
/// for the same effect. The renewal point can fall between the two readings of the clock: the
/// effect is then bounded by what the lease still allows, and the next effect renews. It must
/// not end the run, which a long run met at every renewal point (a third of the TTL) with a
/// chance that grows as the calls get closer together.
#[test]
fn an_effect_asked_a_moment_after_the_renewal_point_is_bounded_not_refused() {
    let policy = LeasePolicy::new(
        Duration::from_secs(90),
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(600),
        Duration::from_secs(30),
    )
    .unwrap();
    let started = DateTime::parse_from_rfc3339("2026-10-16T12:00:00Z")
        .unwrap()
        .to_utc();
    let mut store = Untouched;
    let run = DestinationRunControl {
        store: &mut store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 1,
        claimed_at: started,
        started_at: started,
        lease_deadline: started + chrono::Duration::seconds(90),
        policy,
        cross_renewal_point: false,
        destination_pins: BTreeMap::new(),
        cursor_boundary: Default::default(),
        http_validators: Default::default(),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    let at = |millis| started + chrono::Duration::milliseconds(millis);
    // Before the renewal point (30 s) the effect may not run past it.
    assert_eq!(
        run.bound_timeout(at(29_000), Duration::from_secs(10)),
        Ok(Duration::from_secs(1))
    );
    // A millisecond past it, renewal is due but not yet done: the effect gets its time, which
    // ends a third of the TTL before the lease deadline at the latest.
    assert_eq!(
        run.bound_timeout(at(30_001), Duration::from_secs(10)),
        Ok(Duration::from_secs(10))
    );
    assert_eq!(
        run.bound_timeout(at(55_000), Duration::from_secs(10)),
        Ok(Duration::from_secs(5))
    );
    // Inside the last third, or past the deadline, no effect may start.
    assert_eq!(
        run.bound_timeout(at(60_000), Duration::from_secs(10)),
        Err(ExecutionError::Lease)
    );
    assert_eq!(
        run.bound_timeout(at(90_000), Duration::from_secs(10)),
        Err(ExecutionError::Lease)
    );
}

/// A source that reads many objects, one bounded effect each, met the renewal point (30 s into a
/// 90 s lease) with a read that got only the sliver left before it: a `files` run over a few hundred
/// objects failed at about 30 s every time. `bound_effect_timeout` lets such an effect run past the
/// point, as a commit's verification does, ending a third of the TTL before the deadline at the
/// latest; the next `before_effect` renews.
#[test]
fn an_effect_bounded_for_its_own_time_crosses_the_renewal_point_instead_of_getting_a_sliver() {
    let policy = LeasePolicy::new(
        Duration::from_secs(90),
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(600),
        Duration::from_secs(30),
    )
    .unwrap();
    let started = DateTime::parse_from_rfc3339("2026-10-16T12:00:00Z")
        .unwrap()
        .to_utc();
    let mut store = Untouched;
    let run = DestinationRunControl {
        store: &mut store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 1,
        claimed_at: started,
        started_at: started,
        lease_deadline: started + chrono::Duration::seconds(90),
        policy,
        cross_renewal_point: false,
        destination_pins: BTreeMap::new(),
        cursor_boundary: Default::default(),
        http_validators: Default::default(),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    let at = |millis| started + chrono::Duration::milliseconds(millis);
    let read = Duration::from_secs(60);
    // Ten milliseconds before the renewal point the plain bound leaves a sliver.
    assert_eq!(
        run.bound_timeout(at(29_990), read),
        Ok(Duration::from_millis(10))
    );
    // The effect's own bound runs past the point, to a third of the TTL before the deadline.
    assert_eq!(
        run.bound_effect_timeout(at(29_990), read),
        Ok(Duration::from_millis(30_010))
    );
    // Well before the point, the effect keeps the plain bound when it is at least half its time.
    assert_eq!(
        run.bound_effect_timeout(at(0), Duration::from_secs(20)),
        Ok(Duration::from_secs(20))
    );
    // Inside the last third, or past the deadline, no effect may start.
    assert_eq!(
        run.bound_effect_timeout(at(60_000), read),
        Err(ExecutionError::Lease)
    );
}

/// The window a publication after a run may use is the time the lease leaves until a third of its
/// TTL before the deadline, which is where an effect that crosses the renewal point ends: the
/// margin is the checkpoint publication's, not a second constant.
#[test]
fn the_effect_window_ends_a_third_of_the_ttl_before_the_lease_deadline() {
    let policy = LeasePolicy::new(
        Duration::from_secs(90),
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(600),
        Duration::from_secs(30),
    )
    .unwrap();
    let started = DateTime::parse_from_rfc3339("2026-10-16T12:00:00Z")
        .unwrap()
        .to_utc();
    let mut store = Untouched;
    let run = DestinationRunControl {
        store: &mut store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 1,
        claimed_at: started,
        started_at: started,
        lease_deadline: started + chrono::Duration::seconds(90),
        policy,
        cross_renewal_point: false,
        destination_pins: BTreeMap::new(),
        cursor_boundary: Default::default(),
        http_validators: Default::default(),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    let at = |millis| started + chrono::Duration::milliseconds(millis);
    // A fresh 90 s lease leaves 60 s: the last 30 s are the run's own, for its renewal and commit.
    assert_eq!(run.effect_window(at(0)), Ok(Duration::from_secs(60)));
    assert_eq!(run.effect_window(at(45_000)), Ok(Duration::from_secs(15)));
    // It is the end an effect that crosses the renewal point is given, whatever it asks for.
    assert_eq!(
        run.effect_window(at(0)),
        run.bound_effect_timeout(at(0), Duration::from_secs(1_000))
    );
    // Inside the last third the run still holds the lease and keeps that time for its renewal and
    // commit: the window is zero, and the effects wait. Only a lease past its deadline is lost.
    assert_eq!(run.effect_window(at(60_000)), Ok(Duration::ZERO));
    assert_eq!(run.effect_window(at(89_000)), Ok(Duration::ZERO));
    assert_eq!(run.effect_window(at(90_000)), Err(ExecutionError::Lease));
    assert_eq!(run.effect_window(at(95_000)), Err(ExecutionError::Lease));
}

#[test]
fn the_lease_reports_and_adopts_the_pointer_generation_a_destination_checkpoint_fences_on() {
    let policy = LeasePolicy::new(
        Duration::from_secs(90),
        Duration::from_secs(10),
        Duration::from_secs(1),
        Duration::from_secs(600),
        Duration::from_secs(30),
    )
    .unwrap();
    let started = DateTime::parse_from_rfc3339("2026-10-16T12:00:00Z")
        .unwrap()
        .to_utc();
    let mut store = Untouched;
    let mut run = DestinationRunControl {
        store: &mut store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 7,
        claimed_at: started,
        started_at: started,
        lease_deadline: started + chrono::Duration::seconds(90),
        policy,
        cross_renewal_point: false,
        destination_pins: BTreeMap::new(),
        cursor_boundary: Default::default(),
        http_validators: Default::default(),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    // A sink that commits its own checkpoints (DuckDB) refuses one without the generation.
    assert_eq!(LeaseSupervisor::pointer_generation(&run), Some(7));
    LeaseSupervisor::adopt_pointer_generation(&mut run, 9);
    assert_eq!(LeaseSupervisor::pointer_generation(&run), Some(9));
    assert_eq!(LeaseSupervisor::pipeline_id(&run), Some("conn"));
}

#[test]
fn explicit_ownership_check_reads_before_renewal_and_rejects_each_stale_identity() {
    use crate::commit::{ActiveRun, CommitPointer, ManifestInputs};
    struct Snapshot {
        object: Option<VersionedObject>,
        timeout: Option<Duration>,
    }
    impl CommitControlPort for Snapshot {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> std::result::Result<Option<VersionedObject>, CommitError> {
            assert_eq!(path, "pipelines/conn/commit-pointer.json");
            self.timeout = Some(timeout);
            Ok(self.object.clone())
        }
        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            _: Duration,
        ) -> std::result::Result<u64, CommitError> {
            panic!("ownership check must be read-only")
        }
        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            _: Duration,
        ) -> std::result::Result<CasResult, CommitError> {
            panic!("ownership check must be read-only")
        }
    }
    let now = DateTime::parse_from_rfc3339("2026-10-31T12:00:00Z")
        .unwrap()
        .to_utc();
    let deadline = now + chrono::Duration::seconds(90);
    let baseline = CommitPointer {
        schema_version: crate::commit::POINTER_SCHEMA_VERSION,
        fencing_epoch: 1,
        active_run: Some(ActiveRun {
            repair_id: None,
            source_schema_observations: BTreeMap::new(),
            run_id: "run".into(),
            attempt_id: "attempt".into(),
            owner: "owner".into(),
            fence: 1,
            lease_deadline: deadline,
            created_at: Some(now),
            manifest_inputs: ManifestInputs::default(),
            cursor_boundaries: BTreeMap::new(),
            resolved_secret_versions: BTreeMap::new(),
        }),
        ..CommitPointer::default()
    };
    let policy = crate::commit::object_run_lease_policy(60).unwrap();
    let check = |object: Option<VersionedObject>, at, timeout| {
        let mut store = Snapshot {
            object,
            timeout: None,
        };
        let result = DestinationRunControl {
            store: &mut store,
            pipeline_id: "conn",
            run_id: "run",
            attempt_id: "attempt",
            owner: "owner",
            fence: 1,
            generation: 7,
            claimed_at: now,
            started_at: now,
            lease_deadline: deadline,
            policy,
            cross_renewal_point: false,
            destination_pins: BTreeMap::new(),
            cursor_boundary: Default::default(),
            http_validators: Default::default(),
            checkpoints_published: false,
            repair: None,
            deferred_metadata: Default::default(),
        }
        .verify_ownership(at, timeout);
        (result, store.timeout)
    };
    let object = |pointer: &CommitPointer, generation| {
        Some(VersionedObject {
            generation,
            bytes: serde_json::to_vec(pointer).unwrap(),
        })
    };
    assert_eq!(
        check(object(&baseline, 7), now, Duration::from_secs(5)),
        (Ok(()), Some(Duration::from_secs(5)))
    );
    let bound = CommitPointer {
        schema_version: crate::commit::POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE,
        object_namespace: Some("https://fixture.invalid/bucket".into()),
        ..baseline.clone()
    };
    assert_eq!(
        check(object(&bound, 7), now, Duration::from_secs(5)),
        (
            Err(CommitError::ManifestIntegrity),
            Some(Duration::from_secs(5))
        )
    );
    assert_eq!(
        check(
            object(&baseline, 7),
            deadline - chrono::Duration::seconds(1),
            Duration::from_secs(5)
        ),
        (Ok(()), Some(Duration::from_secs(1)))
    );
    assert_eq!(
        check(object(&baseline, 8), now, Duration::from_secs(5)).0,
        Err(CommitError::ConcurrentModification)
    );
    for changed in ["run", "attempt", "owner", "fence", "expired", "missing"] {
        let mut pointer = baseline.clone();
        let active = pointer.active_run.as_mut().unwrap();
        match changed {
            "run" => active.run_id = "other".into(),
            "attempt" => active.attempt_id = "other".into(),
            "owner" => active.owner = "other".into(),
            "fence" => active.fence += 1,
            "expired" => active.lease_deadline = now,
            _ => pointer.active_run = None,
        }
        assert_eq!(
            check(object(&pointer, 7), now, Duration::from_secs(5)).0,
            Err(if changed == "expired" {
                CommitError::LeaseExpired
            } else {
                CommitError::FencedOwner
            }),
            "{changed}"
        );
    }
    assert_eq!(
        check(None, now, Duration::from_secs(5)).0,
        Err(CommitError::FencedOwner)
    );
    assert_eq!(
        check(object(&baseline, 7), deadline, Duration::from_secs(5)),
        (Err(CommitError::LeaseExpired), None)
    );
    assert_eq!(
        check(object(&baseline, 7), now, Duration::ZERO),
        (Err(CommitError::InvalidLeasePolicy), None)
    );
    for bad in [
        VersionedObject {
            generation: 0,
            bytes: b"{}".to_vec(),
        },
        VersionedObject {
            generation: 7,
            bytes: vec![b' '; crate::commit::MAX_POINTER_BYTES + 1],
        },
        VersionedObject {
            generation: 7,
            bytes: b"invalid".to_vec(),
        },
    ] {
        assert_eq!(
            check(Some(bad), now, Duration::from_secs(5)).0,
            Err(CommitError::InvalidPointer)
        );
    }
}

#[test]
fn destination_pins_survive_source_updates_and_fencing_refuses_stale_writes() {
    use crate::commit::{ActiveRun, CommitPointer, ManifestInputs};
    struct Store {
        object: VersionedObject,
    }
    impl CommitControlPort for Store {
        fn read(
            &mut self,
            _: &str,
            _: Duration,
        ) -> std::result::Result<Option<VersionedObject>, CommitError> {
            Ok(Some(self.object.clone()))
        }
        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            _: Duration,
        ) -> std::result::Result<u64, CommitError> {
            panic!("not used")
        }
        fn compare_and_swap(
            &mut self,
            _: &str,
            expected: Option<u64>,
            bytes: Vec<u8>,
            _: Duration,
        ) -> std::result::Result<CasResult, CommitError> {
            if expected != Some(self.object.generation) {
                return Ok(CasResult::Conflict);
            }
            self.object.generation += 1;
            self.object.bytes = bytes;
            Ok(CasResult::Written {
                generation: self.object.generation,
            })
        }
    }
    let now = DateTime::parse_from_rfc3339("2026-10-31T12:00:00Z")
        .unwrap()
        .to_utc();
    let deadline = now + chrono::Duration::seconds(90);
    let pointer = CommitPointer {
        schema_version: crate::commit::POINTER_SCHEMA_VERSION,
        fencing_epoch: 1,
        active_run: Some(ActiveRun {
            repair_id: None,
            source_schema_observations: BTreeMap::new(),
            run_id: "run".into(),
            attempt_id: "attempt".into(),
            owner: "owner".into(),
            fence: 1,
            lease_deadline: deadline,
            created_at: Some(now),
            manifest_inputs: ManifestInputs::default(),
            cursor_boundaries: BTreeMap::new(),
            resolved_secret_versions: BTreeMap::new(),
        }),
        ..CommitPointer::default()
    };
    let mut store = Store {
        object: VersionedObject {
            generation: 7,
            bytes: serde_json::to_vec(&pointer).unwrap(),
        },
    };
    let destination = "projects/local/secrets/destination/versions/1";
    let source1 = "projects/local/secrets/source/versions/1";
    let source2 = "projects/local/secrets/source/versions/2";
    let mut run = DestinationRunControl {
        store: &mut store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 7,
        claimed_at: now,
        started_at: now,
        lease_deadline: deadline,
        policy: crate::commit::object_run_lease_policy(60).unwrap(),
        cross_renewal_point: false,
        destination_pins: BTreeMap::from([("dest".into(), destination.into())]),
        cursor_boundary: Default::default(),
        http_validators: Default::default(),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    run.record_secret_versions(&BTreeMap::new(), now).unwrap();
    run.record_secret_versions(&BTreeMap::from([("source".into(), source1.into())]), now)
        .unwrap();
    run.record_secret_versions(&BTreeMap::from([("source".into(), source2.into())]), now)
        .unwrap();
    let saved = crate::commit::decode_pointer(&run.store.object.bytes)
        .unwrap()
        .active_run
        .unwrap()
        .resolved_secret_versions;
    assert_eq!(saved.get("dest").map(String::as_str), Some(destination));
    assert_eq!(saved.get("source").map(String::as_str), Some(source2));
    assert!(
        run.record_secret_versions(&BTreeMap::from([("dest".into(), source1.into())]), now)
            .is_err()
    );
    run.fence = 2;
    assert!(run.record_secret_versions(&BTreeMap::new(), now).is_err());
    let after = crate::commit::decode_pointer(&run.store.object.bytes)
        .unwrap()
        .active_run
        .unwrap()
        .resolved_secret_versions;
    assert_eq!(after, saved);
}

/// A renewal reads the pointer, writes it, and reads again to settle a write whose answer was
/// lost: up to five calls. They share the time the lease has left, so a renewal never goes on
/// past the lease it renews (each call used to take the policy's whole renewal timeout).
///
/// The test asserts on the timeout each call is given and on the time each call sleeps, which a
/// store cannot sleep less than: the time one call is given is never more than the lease had left
/// when the call began. It never measures the elapsed time of the renewal, which a slow host
/// stretches.
#[test]
fn a_renewal_ends_by_the_lease_it_renews() {
    use crate::commit::{ActiveRun, CommitPointer, ManifestInputs};
    struct Slow {
        object: VersionedObject,
        delay: Duration,
        reached: usize,
        /// The timeout each call was given, and the time it slept (at least this long).
        calls: Vec<(Duration, Duration)>,
    }
    impl Slow {
        fn take(&mut self, timeout: Duration) -> std::result::Result<(), CommitError> {
            if timeout < self.delay {
                self.calls.push((timeout, timeout));
                std::thread::sleep(timeout);
                return Err(CommitError::StoreFailure);
            }
            self.calls.push((timeout, self.delay));
            std::thread::sleep(self.delay);
            self.reached += 1;
            Ok(())
        }
    }
    impl CommitControlPort for Slow {
        fn read(
            &mut self,
            _: &str,
            timeout: Duration,
        ) -> std::result::Result<Option<VersionedObject>, CommitError> {
            self.take(timeout)?;
            Ok(Some(self.object.clone()))
        }
        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            _: Duration,
        ) -> std::result::Result<u64, CommitError> {
            unreachable!("a renewal writes no immutable object")
        }
        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            timeout: Duration,
        ) -> std::result::Result<CasResult, CommitError> {
            self.take(timeout)?;
            Err(CommitError::StoreFailure)
        }
    }
    let policy = crate::commit::object_run_lease_policy(600).unwrap();
    let now = Utc::now();
    let claimed = now - chrono::Duration::seconds(100);
    let remaining = Duration::from_millis(400);
    let deadline = now + chrono::Duration::milliseconds(400);
    let pointer = CommitPointer {
        schema_version: crate::commit::POINTER_SCHEMA_VERSION,
        fencing_epoch: 1,
        active_run: Some(ActiveRun {
            repair_id: None,
            source_schema_observations: BTreeMap::new(),
            run_id: "run".into(),
            attempt_id: "attempt".into(),
            owner: "owner".into(),
            fence: 1,
            lease_deadline: deadline,
            created_at: Some(claimed),
            manifest_inputs: ManifestInputs::default(),
            cursor_boundaries: BTreeMap::new(),
            resolved_secret_versions: BTreeMap::new(),
        }),
        ..CommitPointer::default()
    };
    let mut store = Slow {
        object: VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 7,
        },
        delay: Duration::from_millis(150),
        reached: 0,
        calls: Vec::new(),
    };
    let mut run = DestinationRunControl {
        store: &mut store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 7,
        claimed_at: claimed,
        started_at: now - chrono::Duration::seconds(100),
        lease_deadline: deadline,
        policy,
        cross_renewal_point: false,
        destination_pins: BTreeMap::new(),
        cursor_boundary: Default::default(),
        http_validators: Default::default(),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    let outcome =
        <DestinationRunControl<'_, Slow> as LeaseSupervisor>::before_effect(&mut run, now);
    drop(run);
    assert!(
        store.reached >= 1,
        "the renewal reached the store: {} calls",
        store.reached
    );
    assert_eq!(outcome, Err(ExecutionError::Lease), "the renewal fails");
    let mut slept = Duration::ZERO;
    for (index, (given, call_slept)) in store.calls.iter().enumerate() {
        assert!(
            *given <= remaining - slept,
            "call {index} was given {given:?} with only {:?} of the lease left: {:?}",
            remaining - slept,
            store.calls
        );
        slept += *call_slept;
    }
    assert!(
        slept <= remaining,
        "the calls of the renewal slept {slept:?} against a lease with {remaining:?} left"
    );
}

/// A 32 s invocation caps its lease at 34 s, so the effect window (a third of the 90 s time to
/// live before the deadline) closes 4 s in, while the run holds the lease for 30 s more and still
/// commits. A window that is spent reports zero, so the publication is pending and the run goes
/// on. Only a lease that is past its deadline is lost, and it keeps its error.
#[test]
fn a_spent_lease_window_is_zero_while_the_holder_is_alive_and_an_error_only_when_it_is_lost() {
    use crate::execution::execute_commit_entry::RunDeduplicationProgress;
    use crate::execution::{Clock, DeduplicationProgress};
    struct At(DateTime<Utc>);
    impl Clock for At {
        fn now(&self) -> DateTime<Utc> {
            self.0
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {}
    }
    let policy = crate::commit::object_run_lease_policy(32).unwrap();
    let started = DateTime::parse_from_rfc3339("2026-12-05T12:00:00Z")
        .unwrap()
        .to_utc();
    let window = |seconds: i64| {
        let mut store = Untouched;
        let mut supervisor = DestinationRunControl {
            store: &mut store,
            pipeline_id: "conn",
            run_id: "run",
            attempt_id: "attempt",
            owner: "owner",
            fence: 1,
            generation: 1,
            claimed_at: started,
            started_at: started,
            lease_deadline: policy.lease_deadline(started).unwrap(),
            policy,
            cross_renewal_point: true,
            destination_pins: BTreeMap::new(),
            cursor_boundary: Default::default(),
            http_validators: Default::default(),
            checkpoints_published: false,
            repair: None,
            deferred_metadata: Default::default(),
        };
        let clock = At(started + chrono::Duration::seconds(seconds));
        let mut progress = RunDeduplicationProgress {
            supervisor: &mut supervisor,
            clock: &clock,
            cancellation: &crate::execution::NeverCancelled,
            run_started_elapsed: Duration::ZERO,
            work_budget: policy.work_budget().unwrap(),
            renewal_timeout: policy.renewal_timeout,
        };
        progress.lease_window()
    };
    // Before the window closes, it is what the lease leaves: 4 s after the claim, nothing more.
    assert_eq!(window(1), Ok(Some(Duration::from_secs(3))));
    // 10 s in, the window is spent and the lease is not: pending, not a failure.
    assert_eq!(window(10), Ok(Some(Duration::ZERO)));
    // Past the 34 s the lease lasts, it is lost.
    assert_eq!(window(35), Err(ExecutionError::Lease));
}

/// The validators of a conditional stream reach its read once: the supervisor hands them over and
/// keeps no copy, and a stream it holds none for gets none.
#[test]
fn the_validators_of_a_stream_are_handed_to_its_read_once() {
    let policy = crate::commit::object_run_lease_policy(32).unwrap();
    let started = DateTime::parse_from_rfc3339("2026-12-13T04:00:00Z")
        .unwrap()
        .to_utc();
    let mut store = Untouched;
    let validators = crate::commit::HttpValidators {
        etag: Some("\"snapshot-1\"".into()),
        last_modified: None,
        url_sha256: "a".repeat(64),
    };
    let mut supervisor = DestinationRunControl {
        store: &mut store,
        pipeline_id: "conn",
        run_id: "run",
        attempt_id: "attempt",
        owner: "owner",
        fence: 1,
        generation: 1,
        claimed_at: started,
        started_at: started,
        lease_deadline: policy.lease_deadline(started).unwrap(),
        policy,
        cross_renewal_point: true,
        destination_pins: BTreeMap::new(),
        cursor_boundary: Default::default(),
        http_validators: BTreeMap::from([(1, validators.clone())]),
        checkpoints_published: false,
        repair: None,
        deferred_metadata: Default::default(),
    };
    assert_eq!(supervisor.take_http_validators(0), None);
    assert_eq!(supervisor.take_http_validators(1), Some(validators));
    assert_eq!(supervisor.take_http_validators(1), None);
}

#[test]
fn a_failed_reservation_notes_its_class_and_stays_a_lost_lease() {
    let _ = crate::sources::failure::take_failure();
    for error in [
        CommitError::ConcurrentModification,
        CommitError::CursorStateTooLarge,
        CommitError::PointerTooLarge,
        CommitError::StoreFailure,
    ] {
        assert_eq!(reservation_error(error), ExecutionError::Lease);
        let noted = crate::sources::failure::take_failure().expect("the class is noted");
        assert_eq!((noted.component, noted.step), ("commit", "reserve"));
        assert_eq!(noted.code, error.code(), "{error:?}");
    }
    // A lost lease says so already: nothing is noted for it.
    for error in [CommitError::LeaseExpired, CommitError::FencedOwner] {
        assert_eq!(reservation_error(error), ExecutionError::Lease);
        assert!(
            crate::sources::failure::take_failure().is_none(),
            "{error:?}"
        );
    }
}
