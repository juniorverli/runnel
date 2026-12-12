//! The loops of a serve project on a virtual wall clock, with a fake runner: each connection on its
//! own cadence and jitter, skip if running, the process and class caps, failure isolation, the
//! stop, and the `after` chains (follow-ups of committed runs only, coalescing, isolation, slots).
//! No socket, no child process and no real run.
use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;

/// 2027-01-15T08:00:00Z: a whole minute, so every cadence of the tests has a tick here.
const START: u64 = 1_800_000_000;
const SECOND: Duration = Duration::from_secs(1);
/// How long a test waits, in real time, for the threads to reach a quiet point.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

/// A wall clock that moves only when the test says. It knows who sleeps until when, so the test
/// can wait until every thread is asleep on a time still ahead.
struct VirtualClock {
    state: Mutex<(Duration, Vec<Duration>)>,
    changed: Condvar,
}

impl VirtualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((Duration::from_secs(START), Vec::new())),
            changed: Condvar::new(),
        })
    }

    fn advance(&self, by: Duration) {
        self.state.lock().unwrap().0 += by;
        self.changed.notify_all();
    }

    /// Whether exactly `expected` threads sleep, each until a time still ahead.
    fn quiet(&self, expected: usize) -> bool {
        let state = self.state.lock().unwrap();
        state.1.len() == expected && state.1.iter().all(|at| *at > state.0)
    }
}

impl WallClock for VirtualClock {
    fn now(&self) -> Duration {
        self.state.lock().unwrap().0
    }

    fn sleep_until(&self, at: Duration, stopping: &AtomicBool) -> bool {
        let mut state = self.state.lock().unwrap();
        state.1.push(at);
        let woke = loop {
            if stopping.load(Ordering::SeqCst) {
                break false;
            }
            if state.0 >= at {
                break true;
            }
            state = self
                .changed
                .wait_timeout(state, Duration::from_millis(5))
                .unwrap()
                .0;
        };
        let place = state.1.iter().position(|sleeping| *sleeping == at).unwrap();
        state.1.swap_remove(place);
        woke
    }
}

/// What a scripted run answers.
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// Succeeded and committed a new generation, with a run ID of its own.
    Commit,
    /// Succeeded with nothing new.
    Idle,
    /// The stored outcome of an earlier run under the same key.
    Reused,
}

#[derive(Clone, Copy)]
enum Behavior {
    /// Succeeds after this long on the virtual clock.
    Succeed(Duration),
    /// Answers each run in turn from the script, cycling, after this long on the virtual clock.
    Script(&'static [Answer], Duration),
    /// Answers `502 failed` at once.
    Fail,
    /// Refused at once: another process holds the connection's lease.
    Refused,
    /// Panics at once.
    Panic,
    /// Waits for the stop flag, as a run that honours its cancellation does.
    UntilStopped,
    /// Ignores the stop and holds its thread this long in real time.
    Hang(Duration),
}

struct FakeRunner {
    clock: Arc<VirtualClock>,
    stopping: Arc<AtomicBool>,
    behaviors: BTreeMap<String, Behavior>,
    keys: Mutex<BTreeMap<String, Vec<String>>>,
    /// The run IDs of the committed runs, by connection.
    committed: Mutex<BTreeMap<String, Vec<String>>>,
    sequence: AtomicUsize,
    running: AtomicUsize,
    peak: AtomicUsize,
}

impl FakeRunner {
    fn new(
        clock: &Arc<VirtualClock>,
        stopping: &Arc<AtomicBool>,
        behaviors: BTreeMap<String, Behavior>,
    ) -> Arc<Self> {
        Arc::new(Self {
            clock: Arc::clone(clock),
            stopping: Arc::clone(stopping),
            behaviors,
            keys: Mutex::new(BTreeMap::new()),
            committed: Mutex::new(BTreeMap::new()),
            sequence: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        })
    }

    fn keys(&self, id: &str) -> Vec<String> {
        self.keys
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    fn committed(&self, id: &str) -> Vec<String> {
        self.committed
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    /// The answer of run `index` of `id` from `script`.
    fn scripted(&self, id: &str, script: &[Answer], index: usize) -> Vec<u8> {
        match script[index % script.len()] {
            Answer::Commit => {
                let run_id = format!(
                    "00000000-0000-4000-8000-{:012}",
                    self.sequence.fetch_add(1, Ordering::SeqCst) + 1
                );
                self.committed
                    .lock()
                    .unwrap()
                    .entry(id.to_owned())
                    .or_default()
                    .push(run_id.clone());
                json!({"run_id": run_id, "status": "succeeded", "reused": false, "outputs": [{"records": 1}]})
                    .to_string()
            }
            Answer::Idle => json!({"status": "succeeded", "idle": true}).to_string(),
            Answer::Reused => json!({"status": "succeeded", "reused": true}).to_string(),
        }
        .into_bytes()
    }
}

impl HostedRunner for FakeRunner {
    fn run(&self, connection: &HostedConnection, idempotency_key: &str) -> (u16, Vec<u8>) {
        let index = {
            let mut keys = self.keys.lock().unwrap();
            let keys = keys.entry(connection.id.clone()).or_default();
            keys.push(idempotency_key.to_owned());
            keys.len() - 1
        };
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        let answer = match self.behaviors[&connection.id] {
            Behavior::Succeed(duration) => {
                if !duration.is_zero() {
                    self.clock
                        .sleep_until(self.clock.now() + duration, &self.stopping);
                }
                (200, br#"{"status":"succeeded"}"#.to_vec())
            }
            Behavior::Script(script, duration) => {
                if !duration.is_zero() {
                    self.clock
                        .sleep_until(self.clock.now() + duration, &self.stopping);
                }
                (200, self.scripted(&connection.id, script, index))
            }
            Behavior::Fail => (502, br#"{"code":"execution_failed"}"#.to_vec()),
            Behavior::Refused => (
                502,
                br#"{"code":"connection_active","run_id":"held-by-peer"}"#.to_vec(),
            ),
            Behavior::Panic => {
                self.running.fetch_sub(1, Ordering::SeqCst);
                std::panic::panic_any("fake run panic");
            }
            Behavior::UntilStopped => {
                self.clock.sleep_until(Duration::MAX, &self.stopping);
                (200, br#"{"status":"cancelled"}"#.to_vec())
            }
            Behavior::Hang(duration) => {
                thread::sleep(duration);
                (200, br#"{"status":"succeeded"}"#.to_vec())
            }
        };
        self.running.fetch_sub(1, Ordering::SeqCst);
        answer
    }
}

struct Rig {
    clock: Arc<VirtualClock>,
    stopping: Arc<AtomicBool>,
    host: Arc<Host>,
    runner: Arc<FakeRunner>,
    loops: Vec<thread::JoinHandle<()>>,
}

/// `connections` are `(id, class, cadence seconds, behavior)`.
fn rig(
    connections: &[(&str, &str, u64, Behavior)],
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
) -> Rig {
    chained_rig(connections, &[], classes, max_concurrent_runs)
}

/// A rig with chained connections too: `chained` are `(id, class, after, behavior)`.
fn chained_rig(
    connections: &[(&str, &str, u64, Behavior)],
    chained: &[(&str, &str, &str, Behavior)],
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
) -> Rig {
    let behaviors = connections
        .iter()
        .map(|(id, _, _, behavior)| ((*id).to_owned(), *behavior))
        .chain(
            chained
                .iter()
                .map(|(id, _, _, behavior)| ((*id).to_owned(), *behavior)),
        )
        .collect();
    let hosted = connections
        .iter()
        .map(|(id, class, cadence, _)| {
            HostedConnection::new(
                (*id).to_owned(),
                (*class).to_owned(),
                Duration::from_secs(*cadence),
            )
        })
        .chain(chained.iter().map(|(id, class, after, _)| {
            HostedConnection::chained((*id).to_owned(), (*class).to_owned(), (*after).to_owned())
        }))
        .collect();
    started_rig(hosted, behaviors, classes, max_concurrent_runs)
}

/// A rig over `hosted` connections whose runs take `behaviors`, with its loops started and settled.
fn started_rig(
    hosted: Vec<HostedConnection>,
    behaviors: BTreeMap<String, Behavior>,
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
) -> Rig {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let runner = FakeRunner::new(&clock, &stopping, behaviors);
    let host = host(
        hosted,
        classes,
        max_concurrent_runs,
        &runner,
        &clock,
        &stopping,
    );
    let loops = host.spawn_loops();
    let rig = Rig {
        clock,
        stopping,
        host,
        runner,
        loops,
    };
    rig.settle();
    rig
}

/// One connection on a one-second cadence whose runs take `behavior`, with `backoff` after failures.
fn one_second_rig(behavior: Behavior, backoff: Option<FailureBackoffPolicy>) -> Rig {
    let hosted = vec![
        HostedConnection::new("fails".into(), "default".into(), SECOND)
            .with_failure_backoff(backoff),
    ];
    started_rig(
        hosted,
        BTreeMap::from([("fails".to_owned(), behavior)]),
        &[],
        4,
    )
}

/// A host over `connections`, with no loop started.
fn host(
    connections: Vec<HostedConnection>,
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
    runner: &Arc<FakeRunner>,
    clock: &Arc<VirtualClock>,
    stopping: &Arc<AtomicBool>,
) -> Arc<Host> {
    let mut caps: BTreeMap<String, u32> =
        BTreeMap::from([("default".to_owned(), max_concurrent_runs)]);
    for (name, cap) in classes {
        caps.insert((*name).to_owned(), *cap);
    }
    Arc::new(Host::new(
        connections,
        &caps,
        max_concurrent_runs,
        Arc::clone(runner) as Arc<dyn HostedRunner>,
        Arc::clone(clock) as Arc<dyn WallClock>,
        Arc::clone(stopping),
    ))
}

impl Rig {
    /// Wait until every loop and every run sleeps on a time still ahead of the clock.
    fn settle(&self) {
        let started = Instant::now();
        loop {
            // Every fake run that is still going sleeps on the clock; every loop always does.
            if self.clock.quiet(self.loops.len() + self.host.active()) {
                // Twice, apart, so a thread between two sleeps is not taken for a quiet one.
                thread::sleep(Duration::from_millis(2));
                if self.clock.quiet(self.loops.len() + self.host.active()) {
                    return;
                }
            }
            assert!(
                started.elapsed() < SETTLE_TIMEOUT,
                "the threads never settled"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Move the clock `seconds` forward one second at a time, letting the threads act at each.
    fn run_for(&self, seconds: u64) {
        for _ in 0..seconds {
            self.clock.advance(SECOND);
            self.settle();
        }
    }

    fn counts(&self, id: &str) -> Value {
        self.host.counts()[id].clone()
    }

    fn stop(self) {
        self.stopping.store(true, Ordering::SeqCst);
        for handle in self.loops {
            handle.join().unwrap();
        }
    }
}

#[test]
fn next_tick_is_the_first_boundary_at_or_after_now_and_keys_name_the_tick() {
    let start = Duration::from_secs(START);
    let ten = Duration::from_secs(10);
    assert_eq!(next_tick(start, ten), start);
    assert_eq!(
        next_tick(start + Duration::from_millis(1), ten),
        start + ten
    );
    assert_eq!(next_tick(start + Duration::from_secs(9), ten), start + ten);
    assert_eq!(next_tick(start, Duration::from_secs(900)), start);
    assert_eq!(interval_key(start), "interval:2027-01-15T08:00:00Z");
    assert!(crate::commands::valid_idempotency_key(&interval_key(start)));
}

#[test]
fn each_connection_runs_on_its_own_cadence_with_its_jitter_and_tick_keys() {
    let quick = Behavior::Succeed(Duration::ZERO);
    let rig = rig(
        &[
            ("fast", "default", 10, quick),
            ("slow", "default", 30, quick),
        ],
        &[],
        4,
    );
    rig.run_for(59);
    assert_eq!(rig.counts("fast")["started"], 6);
    assert_eq!(rig.counts("fast")["succeeded"], 6);
    assert_eq!(rig.counts("slow")["started"], 2);
    let keys = rig.runner.keys.lock().unwrap().clone();
    let expected: Vec<String> = (0..6)
        .map(|k| interval_key(Duration::from_secs(START + 10 * k)))
        .collect();
    assert_eq!(keys["fast"], expected);
    assert_eq!(
        keys["slow"],
        [
            interval_key(Duration::from_secs(START)),
            interval_key(Duration::from_secs(START + 30)),
        ]
    );
    // The jitter is fixed per connection and below a quarter of the cadence.
    let fast = rig.host.connection("fast").unwrap();
    assert_eq!(fast.jitter, connection_jitter("fast", 10));
    assert!(fast.jitter < Duration::from_millis(2_500));
    rig.stop();
}

#[test]
fn a_tick_while_the_previous_run_goes_is_skipped_not_queued() {
    let rig = rig(
        &[(
            "long",
            "default",
            10,
            Behavior::Succeed(Duration::from_secs(25)),
        )],
        &[],
        4,
    );
    rig.run_for(59);
    let counts = rig.counts("long");
    assert_eq!(counts["started"], 2, "{counts}");
    assert_eq!(counts["skipped_running"], 4, "{counts}");
    assert_eq!(counts["skipped_busy"], 0, "{counts}");
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 1);
    rig.stop();
}

#[test]
fn the_process_cap_holds_and_a_tick_without_a_slot_is_skipped() {
    let five = Behavior::Succeed(Duration::from_secs(5));
    let rig = rig(
        &[
            ("a", "default", 10, five),
            ("b", "default", 10, five),
            ("c", "default", 10, five),
        ],
        &[],
        1,
    );
    rig.run_for(59);
    let total = |field: &str| -> u64 {
        ["a", "b", "c"]
            .iter()
            .map(|id| rig.counts(id)[field].as_u64().unwrap())
            .sum()
    };
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 1);
    // Every jitter is under 2.5 s and a run lasts 5 s: one start per tick, two skips.
    assert_eq!(total("started"), 6);
    assert_eq!(total("skipped_busy"), 12);
    assert_eq!(total("skipped_running"), 0);
    rig.stop();
}

#[test]
fn a_class_cap_keeps_the_other_slots_for_a_frequent_loop() {
    let backfill = Behavior::Succeed(Duration::from_secs(1_000));
    let rig = rig(
        &[
            ("backfill-1", "backfill", 10, backfill),
            ("backfill-2", "backfill", 10, backfill),
            (
                "frequent",
                "default",
                10,
                Behavior::Succeed(Duration::from_secs(2)),
            ),
        ],
        &[("backfill", 1)],
        2,
    );
    rig.run_for(59);
    let frequent = rig.counts("frequent");
    assert_eq!(frequent["started"], 6, "{frequent}");
    assert_eq!(frequent["skipped_busy"], 0, "{frequent}");
    let started: u64 = ["backfill-1", "backfill-2"]
        .iter()
        .map(|id| rig.counts(id)["started"].as_u64().unwrap())
        .sum();
    assert_eq!(started, 1, "the backfill class holds one slot at most");
    assert!(rig.runner.peak.load(Ordering::SeqCst) <= 2);
    rig.stop();
}

#[test]
fn a_failing_or_panicking_connection_never_stops_the_others() {
    let rig = rig(
        &[
            ("panics", "default", 10, Behavior::Panic),
            ("fails", "default", 10, Behavior::Fail),
            ("works", "default", 10, Behavior::Succeed(Duration::ZERO)),
        ],
        &[],
        4,
    );
    rig.run_for(59);
    assert_eq!(rig.counts("panics")["started"], 6);
    assert_eq!(rig.counts("panics")["panicked"], 6);
    assert_eq!(rig.counts("fails")["failed"], 6);
    assert_eq!(rig.counts("works")["succeeded"], 6);
    // A panicked run gave its slots back: the connection still starts.
    assert_eq!(rig.counts("panics")["skipped_running"], 0);
    rig.stop();
}

#[test]
fn a_request_takes_the_same_admission_as_a_tick() {
    let rig = rig(&[("busy", "default", 10, Behavior::UntilStopped)], &[], 4);
    // Past the jitter, which is under 2.5 s at this cadence.
    rig.run_for(3);
    let connection = Arc::clone(rig.host.connection("busy").unwrap());
    assert_eq!(rig.host.try_start(&connection).err(), Some(Skip::Running));
    assert_eq!(rig.counts("busy")["skipped_running"], 1);
    rig.stop();
}

#[test]
fn a_stop_ends_the_loops_and_waits_for_the_runs_within_its_deadline() {
    let rig = rig(
        &[("cooperative", "default", 10, Behavior::UntilStopped)],
        &[],
        4,
    );
    rig.run_for(3);
    assert_eq!(rig.host.active(), 1);
    rig.stopping.store(true, Ordering::SeqCst);
    let left = rig
        .host
        .wait_for_runs(Instant::now() + Duration::from_secs(5));
    assert_eq!(
        left, 0,
        "a run that honours the stop ends within the deadline"
    );
    let host = Arc::clone(&rig.host);
    rig.stop();
    assert_eq!(
        host.counts()["cooperative"]["failed"],
        1,
        "cancelled counts as failed"
    );
}

#[test]
fn a_run_that_ignores_the_stop_is_left_after_the_deadline() {
    let rig = rig(
        &[(
            "stuck",
            "default",
            10,
            Behavior::Hang(Duration::from_millis(400)),
        )],
        &[],
        4,
    );
    rig.clock.advance(3 * SECOND);
    let started = Instant::now();
    while rig.host.active() == 0 {
        assert!(started.elapsed() < SETTLE_TIMEOUT);
        thread::sleep(Duration::from_millis(1));
    }
    rig.stopping.store(true, Ordering::SeqCst);
    let left = rig
        .host
        .wait_for_runs(Instant::now() + Duration::from_millis(20));
    assert_eq!(left, 1);
    assert_eq!(
        rig.host
            .wait_for_runs(Instant::now() + Duration::from_secs(5)),
        0
    );
    rig.stop();
}

#[test]
fn a_phased_connection_ticks_where_its_schedule_fires() {
    // `17 */6 * * *`: every six hours, 17 minutes past the hour.
    let six_hours = Duration::from_secs(21_600);
    let connection = HostedConnection::new("dimensions".into(), "default".into(), six_hours)
        .with_phase(Duration::from_secs(1_020));
    let midnight = Duration::from_secs(START - START % 86_400);
    assert_eq!(
        connection.next_tick(midnight),
        midnight + Duration::from_secs(1_020)
    );
    assert_eq!(
        connection.next_tick(midnight + Duration::from_secs(1_021)),
        midnight + six_hours + Duration::from_secs(1_020)
    );
}

const COMMIT: &[Answer] = &[Answer::Commit];

#[test]
fn a_chained_connection_runs_after_each_committed_run_and_never_after_an_idle_or_reused_one() {
    let quick = Duration::ZERO;
    let rig = chained_rig(
        &[(
            "raw",
            "default",
            10,
            Behavior::Script(
                &[
                    Answer::Commit,
                    Answer::Idle,
                    Answer::Reused,
                    Answer::Commit,
                    Answer::Idle,
                    Answer::Commit,
                ],
                quick,
            ),
        )],
        &[("derived", "default", "raw", Behavior::Succeed(quick))],
        &[],
        4,
    );
    rig.run_for(59);
    assert_eq!(rig.counts("raw")["succeeded"], 6);
    let derived = rig.counts("derived");
    assert_eq!(derived["started"], 3, "{derived}");
    assert_eq!(derived["succeeded"], 3, "{derived}");
    assert_eq!(derived["coalesced"], 0, "{derived}");
    // One follow-up per commit, keyed by the committed run: no timer of its own.
    let expected: Vec<String> = rig
        .runner
        .committed("raw")
        .iter()
        .map(|run_id| after_key(run_id))
        .collect();
    assert_eq!(expected.len(), 3);
    assert_eq!(rig.runner.keys("derived"), expected);
    assert!(rig.host.connection("derived").unwrap().after.is_some());
    rig.stop();
}

#[test]
fn commits_while_the_follower_runs_coalesce_into_one_follow_up() {
    let rig = chained_rig(
        &[(
            "raw",
            "default",
            10,
            Behavior::Script(COMMIT, Duration::ZERO),
        )],
        &[(
            "derived",
            "default",
            "raw",
            Behavior::Succeed(Duration::from_secs(35)),
        )],
        &[],
        4,
    );
    rig.run_for(59);
    // Raw commits at 0, 10, 20, 30, 40 and 50 (plus its jitter). Derived runs from 0 to 35: the
    // commits at 10, 20 and 30 are held as one follow-up, which starts at 35 under the latest
    // commit's key; the commits at 40 and 50 are held behind it.
    let derived = rig.counts("derived");
    assert_eq!(rig.counts("raw")["succeeded"], 6);
    assert_eq!(derived["started"], 2, "{derived}");
    assert_eq!(derived["coalesced"], 5, "{derived}");
    assert_eq!(derived["skipped_running"], 0, "{derived}");
    let committed = rig.runner.committed("raw");
    assert_eq!(
        rig.runner.keys("derived"),
        [after_key(&committed[0]), after_key(&committed[3])]
    );
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 2);
    rig.stop();
}

#[test]
fn a_failing_or_panicking_follower_never_changes_the_run_it_follows() {
    let rig = chained_rig(
        &[(
            "raw",
            "default",
            10,
            Behavior::Script(COMMIT, Duration::ZERO),
        )],
        &[
            ("fails", "default", "raw", Behavior::Fail),
            ("panics", "default", "raw", Behavior::Panic),
        ],
        &[],
        4,
    );
    rig.run_for(59);
    let raw = rig.counts("raw");
    assert_eq!(raw["started"], 6, "{raw}");
    assert_eq!(raw["succeeded"], 6, "{raw}");
    assert_eq!(raw["failed"], 0, "{raw}");
    assert_eq!(rig.counts("fails")["failed"], 6);
    assert_eq!(rig.counts("panics")["panicked"], 6);
    rig.stop();
}

#[test]
fn a_follower_holds_a_slot_like_any_run_and_starts_when_one_frees() {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let quick = Behavior::Succeed(Duration::ZERO);
    let runner = FakeRunner::new(
        &clock,
        &stopping,
        BTreeMap::from([
            ("raw".to_owned(), Behavior::Script(COMMIT, Duration::ZERO)),
            ("blocker".to_owned(), quick),
            ("derived".to_owned(), quick),
        ]),
    );
    let minute = Duration::from_secs(60);
    let host = host(
        vec![
            HostedConnection::new("raw".into(), "default".into(), minute),
            HostedConnection::new("blocker".into(), "transform".into(), minute),
            HostedConnection::chained("derived".into(), "transform".into(), "raw".into()),
        ],
        &[("transform", 1)],
        2,
        &runner,
        &clock,
        &stopping,
    );
    let connection = |id: &str| Arc::clone(host.connection(id).unwrap());
    // The blocker holds the only slot of the class the follower runs in.
    let blocker = host.try_start(&connection("blocker")).unwrap();
    let raw = host.try_start(&connection("raw")).unwrap();
    assert_eq!(host.run(raw, "raw-1").0, 200);
    let derived = host.counts()["derived"].clone();
    assert_eq!(derived["started"], 0, "{derived}");
    assert_eq!(derived["coalesced"], 1, "{derived}");
    // The blocker's run ends and gives its slot back: the held follow-up starts.
    host.run(blocker, "blocker-1");
    let started = Instant::now();
    while host.counts()["derived"]["succeeded"] != 1 || host.active() > 0 {
        assert!(
            started.elapsed() < SETTLE_TIMEOUT,
            "the follow-up never ran"
        );
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        runner.keys("derived"),
        [after_key(&runner.committed("raw")[0])]
    );
    assert_eq!(runner.peak.load(Ordering::SeqCst), 1);
}

#[test]
fn a_stopping_host_starts_no_follow_up() {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let runner = FakeRunner::new(
        &clock,
        &stopping,
        BTreeMap::from([
            ("raw".to_owned(), Behavior::Script(COMMIT, Duration::ZERO)),
            ("derived".to_owned(), Behavior::Succeed(Duration::ZERO)),
        ]),
    );
    let host = host(
        vec![
            HostedConnection::new("raw".into(), "default".into(), Duration::from_secs(60)),
            HostedConnection::chained("derived".into(), "default".into(), "raw".into()),
        ],
        &[],
        2,
        &runner,
        &clock,
        &stopping,
    );
    let raw = host.try_start(host.connection("raw").unwrap()).unwrap();
    stopping.store(true, Ordering::SeqCst);
    host.run(raw, "raw-1");
    assert_eq!(host.counts()["derived"]["started"], 0);
    assert!(runner.keys("derived").is_empty());
}

#[test]
fn only_a_succeeded_run_that_wrote_and_is_neither_idle_nor_reused_committed() {
    let id = "00000000-0000-4000-8000-000000000007";
    let body = |value: Value| value.to_string().into_bytes();
    let wrote =
        json!({"run_id": id, "status": "succeeded", "reused": false, "outputs": [{"records": 2}]});
    assert_eq!(
        committed_run_id(200, &body(wrote.clone()), false),
        Some(id.to_owned())
    );
    let duckdb = json!({"run_id": id, "status": "succeeded", "outputs": [], "duckdb_outputs": [{"records": 1}]});
    assert_eq!(
        committed_run_id(200, &body(duckdb), false),
        Some(id.to_owned())
    );
    // A Runnel run that read nothing new wrote nothing; a Runnel Transform run lists no output of its own.
    let nothing = json!({"run_id": id, "status": "succeeded", "reused": false, "outputs": [], "duckdb_outputs": []});
    assert_eq!(committed_run_id(200, &body(nothing.clone()), false), None);
    assert_eq!(
        committed_run_id(200, &body(nothing), true),
        Some(id.to_owned())
    );
    for (status, value) in [
        (
            200,
            json!({"run_id": id, "status": "succeeded", "idle": true}),
        ),
        (
            200,
            json!({"run_id": id, "status": "succeeded", "reused": true, "outputs": [{"records": 2}]}),
        ),
        (200, json!({"run_id": id, "status": "failed"})),
        (502, wrote.clone()),
        (
            200,
            json!({"run_id": id, "status": "succeeded", "outputs": [{"records": 0}]}),
        ),
    ] {
        for transform in [false, true] {
            let expected =
                (transform && value["outputs"] == json!([{"records": 0}])).then(|| id.to_owned());
            assert_eq!(
                committed_run_id(status, &body(value.clone()), transform),
                expected,
                "{value}"
            );
        }
    }
    assert_eq!(after_key(id), format!("after:{id}"));
    assert!(crate::commands::valid_idempotency_key(&after_key(id)));
    // A run ID that is not a UUID still gets a follow-up, under a key of its own.
    let generated = after_key("");
    assert!(generated.starts_with("after:") && crate::commands::valid_idempotency_key(&generated));
}

#[test]
fn a_one_second_cadence_never_overlaps_its_run() {
    let rig = rig(&[("quick", "default", 1, Behavior::UntilStopped)], &[], 4);
    rig.run_for(60);
    let counts = rig.counts("quick");
    assert_eq!(counts["started"], 1, "{counts}");
    assert!(
        counts["skipped_running"].as_u64().unwrap() >= 59,
        "{counts}"
    );
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 1);
    rig.stop();
}

#[test]
fn failed_one_second_runs_wait_longer_after_each_failure() {
    // Without a backoff, a failing one-second timer runs on every tick of the minute.
    let rig = one_second_rig(Behavior::Fail, None);
    rig.run_for(60);
    let counts = rig.counts("fails");
    assert!(counts["failed"].as_u64().unwrap() >= 60, "{counts}");
    rig.stop();

    // With the default backoff the runs fall on seconds 1, 2, 4, 8, 16 and 32 of the minute, and the
    // ticks inside each wait are skipped.
    let rig = one_second_rig(Behavior::Fail, Some(FailureBackoffPolicy::default()));
    rig.run_for(60);
    let counts = rig.counts("fails");
    assert_eq!(counts["failed"], 6, "{counts}");
    assert!(
        counts["skipped_backoff"].as_u64().unwrap() >= 54,
        "{counts}"
    );
    rig.stop();
}

#[test]
fn a_refused_lease_is_a_skip_and_does_not_back_off_the_timer() {
    let rig = one_second_rig(Behavior::Refused, Some(FailureBackoffPolicy::default()));
    rig.run_for(60);
    let counts = rig.counts("fails");
    assert!(counts["failed"].as_u64().unwrap() >= 60, "{counts}");
    assert_eq!(counts["skipped_backoff"], 0, "{counts}");
    rig.stop();
}
