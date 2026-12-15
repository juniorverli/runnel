use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::TimeZone;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, VersionedObject,
};

use super::*;

type Objects = Arc<Mutex<BTreeMap<String, (Vec<u8>, u64)>>>;

/// A control store in memory with the generation rules of the real ones: a swap with a generation
/// that is not the current one is a conflict, and one writer wins. Clones share the objects.
#[derive(Clone, Default)]
struct Shared {
    objects: Objects,
    down: Arc<AtomicBool>,
}

impl Shared {
    fn guard(&self) -> Result<(), CommitError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(CommitError::StoreFailure);
        }
        Ok(())
    }
}

impl CommitControlPort for Shared {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        self.guard()?;
        Ok(self
            .objects
            .lock()
            .unwrap()
            .get(path)
            .map(|(bytes, generation)| VersionedObject {
                bytes: bytes.clone(),
                generation: *generation,
            }))
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        self.guard()?;
        let mut objects = self.objects.lock().unwrap();
        if objects.contains_key(path) {
            return Err(CommitError::ConcurrentModification);
        }
        objects.insert(path.to_owned(), (bytes, 1));
        Ok(1)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        self.guard()?;
        let mut objects = self.objects.lock().unwrap();
        let current = objects.get(path).map(|(_, generation)| *generation);
        if current != expected {
            return Ok(CasResult::Conflict);
        }
        let generation = current.unwrap_or(0) + 1;
        objects.insert(path.to_owned(), (bytes, generation));
        Ok(CasResult::Written { generation })
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.guard()?;
        Ok(self
            .objects
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, (bytes, generation))| ListedObject {
                path: name.clone(),
                generation: *generation,
                updated_at: chrono::DateTime::UNIX_EPOCH,
                bytes: bytes.len() as u64,
            })
            .collect())
    }
}

fn config(limit: u64, period: Option<Period>) -> GlobalConfig {
    GlobalConfig {
        limit,
        period,
        location: Location::Directory(PathBuf::from("/ledger")),
    }
}

fn at(day: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, day, 10, 0, 0).unwrap()
}

fn invocation(shared: &Shared, config: &GlobalConfig, id: &str, day: u32) -> Ledger<Shared> {
    let store = Arc::new(ResultStore::new(shared.clone(), ""));
    Ledger::new(store, config, id, at(day))
}

fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let pairs: BTreeMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    move |name| pairs.get(name).cloned()
}

fn over(error: GlobalError) -> LimitReached {
    match error {
        GlobalError::Over(reached) => reached,
        GlobalError::Unreachable(message) => panic!("unreachable: {message}"),
    }
}

#[test]
fn the_environment_names_the_total_the_period_and_the_ledger() {
    assert_eq!(GlobalConfig::from_env(env(&[])), Ok(None));
    let found = GlobalConfig::from_env(env(&[
        (ENV_LIMIT, "5000000"),
        (ENV_PERIOD, "month"),
        (ENV_LEDGER, "gs://shared-bucket/ledgers/"),
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(found.limit, 5_000_000);
    assert_eq!(found.period, Some(Period::Month));
    assert_eq!(
        found.location,
        Location::Gcs {
            bucket: "shared-bucket".to_owned(),
            prefix: "ledgers".to_owned()
        }
    );
    let local = GlobalConfig::from_env(env(&[
        (ENV_LIMIT, "10"),
        (ENV_LEDGER, "/var/runnel-enrich"),
    ]))
    .unwrap()
    .unwrap();
    assert_eq!(local.period, None);
    assert_eq!(local.location.text(), "/var/runnel-enrich");
}

#[test]
fn a_limit_without_a_ledger_or_with_a_bad_value_does_not_start() {
    let refusal = |pairs: &[(&str, &str)]| GlobalConfig::from_env(env(pairs)).unwrap_err();
    assert_eq!(
        refusal(&[(ENV_LIMIT, "100")]).code,
        "ENR-TOKEN-LEDGER-REQUIRED"
    );
    for pairs in [
        vec![(ENV_LIMIT, "0"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "-5"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "many"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "5"), (ENV_PERIOD, "week"), (ENV_LEDGER, "/l")],
        vec![(ENV_LIMIT, "5"), (ENV_LEDGER, "relative/dir")],
        vec![(ENV_LIMIT, "5"), (ENV_LEDGER, "gs://")],
    ] {
        assert_eq!(
            refusal(&pairs).code,
            "ENR-TOKEN-LEDGER-INVALID",
            "{pairs:?}"
        );
    }
    // The refusal names the variable to change.
    assert!(
        refusal(&[(ENV_LIMIT, "0"), (ENV_LEDGER, "/l")])
            .message
            .contains(ENV_LIMIT)
    );
}

#[test]
fn a_second_invocation_sees_the_reservation_of_the_first() {
    let shared = Shared::default();
    let config = config(1000, None);
    let first = invocation(&shared, &config, "a", 5);
    let second = invocation(&shared, &config, "b", 5);

    first.reserve(600).unwrap();
    let reached = over(second.reserve(600).unwrap_err());
    assert_eq!(reached.level, Level::Global);
    assert_eq!(reached.key, ENV_LIMIT);
    assert_eq!(
        (reached.used, reached.limit, reached.needed),
        (600, 1000, 600)
    );
    assert_eq!(reached.remaining(), 400);
    assert_eq!(reached.ledger, "/ledger");
    // The refused call left nothing reserved.
    assert_eq!(second.used().unwrap(), 600);

    // The call cost less than it reserved: the difference is free again.
    first.settle(600, 300).unwrap();
    assert_eq!(second.used().unwrap(), 300);
    second.reserve(600).unwrap();
    second.settle(600, 600).unwrap();
    assert_eq!(first.used().unwrap(), 900);
    // The tokens a call used stay counted: the next call that does not fit is refused.
    let reached = over(first.reserve(200).unwrap_err());
    assert_eq!((reached.used, reached.needed), (900, 200));
}

#[test]
fn invocations_racing_for_the_last_tokens_never_pass_the_limit() {
    let shared = Shared::default();
    let config = config(1000, None);
    let admitted = Arc::new(AtomicBool::new(false));
    let successes = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..12)
            .map(|index| {
                let shared = shared.clone();
                let config = config.clone();
                let admitted = Arc::clone(&admitted);
                scope.spawn(move || {
                    let ledger = invocation(&shared, &config, &format!("racer-{index}"), 5);
                    let won = ledger.reserve(300).is_ok();
                    if won {
                        admitted.store(true, Ordering::SeqCst);
                    }
                    won
                })
            })
            .collect();
        handles
            .into_iter()
            .filter_map(|handle| handle.join().unwrap().then_some(()))
            .count()
    });
    // Every call reserved what it may cost, so nobody may take more than three of the four that
    // would not fit; racers that see one another may all be refused, but none gets past the limit.
    assert!(successes <= 3, "{successes} calls were admitted");
    let held = invocation(&shared, &config, "reader", 5).used().unwrap();
    assert!(held <= 1000, "{held} tokens are held");
    assert_eq!(held, 300 * successes as u64);
}

#[test]
fn a_ledger_that_cannot_be_reached_lets_no_call_through() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "a", 5);
    ledger.reserve(100).unwrap();
    shared.down.store(true, Ordering::SeqCst);
    assert!(matches!(
        ledger.reserve(100),
        Err(GlobalError::Unreachable(_))
    ));
    assert!(matches!(
        ledger.check(100),
        Err(GlobalError::Unreachable(_))
    ));
    assert!(ledger.settle(100, 100).is_err());
    assert!(ledger.record(100).is_err());
    // A ledger that is back is read again: the failed calls changed nothing.
    shared.down.store(false, Ordering::SeqCst);
    assert_eq!(ledger.used().unwrap(), 100);
}

#[test]
fn a_crash_leaves_its_reservation_counted_until_it_is_released() {
    let shared = Shared::default();
    let config = config(1000, None);
    let dead = invocation(&shared, &config, "dead", 5);
    dead.reserve(500).unwrap();
    dead.settle(0, 0).unwrap();
    let live = invocation(&shared, &config, "live", 5);
    // The crashed invocation never settled: its 500 still count.
    assert_eq!(over(live.reserve(600).unwrap_err()).used, 500);

    let store = ResultStore::new(shared.clone(), "");
    assert_eq!(release_in(&store, "dead").unwrap(), 500);
    assert_eq!(release_in(&store, "dead").unwrap(), 0, "released once");
    assert_eq!(release_in(&store, "never-ran").unwrap(), 0);
    live.reserve(600).unwrap();

    // What the dead invocation really used stays.
    let paid = invocation(&shared, &config, "paid", 5);
    paid.reserve(100).unwrap();
    paid.settle(100, 80).unwrap();
    paid.reserve(50).unwrap();
    assert_eq!(release_in(&store, "paid").unwrap(), 50);
    assert_eq!(paid.used().unwrap(), 600 + 80);
}

#[test]
fn a_batch_job_is_checked_when_submitted_and_recorded_when_collected() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "batch", 5);
    ledger.check(1000).unwrap();
    assert_eq!(over(ledger.check(1001).unwrap_err()).needed, 1001);
    ledger.record(700).unwrap();
    assert_eq!(over(ledger.check(400).unwrap_err()).used, 700);
    ledger.check(300).unwrap();
}

#[test]
fn two_batch_jobs_cannot_together_pass_the_limit() {
    let shared = Shared::default();
    let config = config(100, None);
    let first = invocation(&shared, &config, "submit-a", 5);
    let second = invocation(&shared, &config, "submit-b", 5);
    let handle = first.reserve_job("job-one", 60).unwrap();
    // The second job sees the hold of the first: 60 held plus 60 asked is over 100.
    let reached = over(second.reserve_job("job-two", 60).unwrap_err());
    assert_eq!((reached.used, reached.needed), (60, 60));
    // A refused job holds nothing, so a smaller one fits beside the first.
    second.reserve_job("job-three", 40).unwrap();
    assert_eq!(first.used().unwrap(), 100);
    // Settling the first at what it cost releases the rest of its hold.
    first.settle_job("job-one", &handle, 25).unwrap();
    assert_eq!(first.used().unwrap(), 25 + 40);
}

#[test]
fn a_hold_is_settled_by_any_invocation_and_settling_twice_counts_once() {
    let shared = Shared::default();
    let config = config(1000, None);
    let submitter = invocation(&shared, &config, "submit", 5);
    let handle = submitter.reserve_job("job-one", 400).unwrap();
    // Another invocation settles it through the handle it was given.
    let collector = invocation(&shared, &config, "collect", 5);
    collector.settle_job("job-one", &handle, 300).unwrap();
    collector.settle_job("job-one", &handle, 300).unwrap();
    assert_eq!(collector.used().unwrap(), 300);
    // A job that failed gives its hold back.
    let failed = submitter.reserve_job("job-two", 200).unwrap();
    submitter.settle_job("job-two", &failed, 0).unwrap();
    assert_eq!(submitter.used().unwrap(), 300);
}

#[test]
fn a_hold_made_twice_for_one_job_counts_once() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "submit", 5);
    ledger.reserve_job("job-one", 400).unwrap();
    ledger.reserve_job("job-one", 400).unwrap();
    assert_eq!(ledger.used().unwrap(), 400);
}

#[test]
fn a_job_without_a_hold_is_recorded_on_the_invocation_that_settles_it() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "collect", 5);
    ledger.settle_job("job-old", "", 120).unwrap();
    assert_eq!(ledger.used().unwrap(), 120);
}

#[test]
fn the_entries_tell_a_batch_hold_from_an_invocation() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "run-1", 5);
    ledger.reserve(30).unwrap();
    ledger.reserve_job("job-one", 70).unwrap();
    let store = Arc::new(ResultStore::new(shared.clone(), ""));
    let listed = entries_in(&store, &period_key(config.period, at(5))).unwrap();
    let names: Vec<(&str, bool, u64)> = listed
        .iter()
        .map(|view| (view.entry.as_str(), view.is_job(), view.reserved))
        .collect();
    assert_eq!(names, [("job-job-one", true, 70), ("run-1", false, 30)]);
}

#[test]
fn a_new_period_starts_from_zero() {
    for (period, same, next) in [(Some(Period::Day), 5, 6), (Some(Period::Month), 5, 31)] {
        let shared = Shared::default();
        let config = config(1000, period);
        let first = invocation(&shared, &config, "a", same);
        first.reserve(900).unwrap();
        first.settle(900, 900).unwrap();
        let again = invocation(&shared, &config, "b", same);
        assert!(again.reserve(200).is_err(), "{period:?} same period");
        if period == Some(Period::Month) {
            // 31 December is still December: the month restarts only in January.
            assert!(
                invocation(&shared, &config, "c", next)
                    .reserve(200)
                    .is_err()
            );
            continue;
        }
        invocation(&shared, &config, "c", next)
            .reserve(200)
            .unwrap();
    }
    let january = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();
    assert_eq!(period_key(Some(Period::Month), january), "mo=2027-01");
    assert_eq!(period_key(Some(Period::Day), january), "dt=2027-01-01");
    assert_eq!(period_key(None, january), "total");
}

#[test]
fn a_record_that_is_not_a_ledger_record_is_a_ledger_that_cannot_be_read() {
    let shared = Shared::default();
    let config = config(1000, None);
    let ledger = invocation(&shared, &config, "a", 5);
    ledger.reserve(1).unwrap();
    let name = shared
        .objects
        .lock()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    shared
        .objects
        .lock()
        .unwrap()
        .insert(name, (b"{".to_vec(), 9));
    assert!(matches!(
        invocation(&shared, &config, "b", 5).reserve(1),
        Err(GlobalError::Unreachable(_))
    ));
}
