//! The rate control on its own: token buckets on a virtual clock, and the AIMD concurrency limit.

use std::time::Duration;

use runnel_enrich::{Aimd, Clock, TokenBucket, VirtualClock};

#[test]
fn a_bucket_starts_full_and_refills_at_the_per_minute_rate() {
    let clock = VirtualClock::new();
    let bucket = TokenBucket::new(120, clock.now());
    for _ in 0..120 {
        bucket.acquire(1, &clock);
    }
    assert_eq!(
        clock.now(),
        Duration::ZERO,
        "a full bucket did not make the caller wait"
    );
    // 120 a minute is two a second: one more waits half a second.
    bucket.acquire(1, &clock);
    assert_eq!(clock.now(), Duration::from_millis(500));
    bucket.acquire(4, &clock);
    assert_eq!(clock.now(), Duration::from_millis(2500));
}

#[test]
fn requests_per_minute_hold_over_a_long_run() {
    let clock = VirtualClock::new();
    let bucket = TokenBucket::new(2, clock.now());
    for _ in 0..5 {
        bucket.acquire(1, &clock);
    }
    // Two at once, then one every thirty seconds.
    assert_eq!(clock.now(), Duration::from_secs(90));
}

#[test]
fn idle_time_refills_the_bucket_up_to_its_capacity_and_no_further() {
    let clock = VirtualClock::new();
    let bucket = TokenBucket::new(60, clock.now());
    bucket.acquire(60, &clock);
    clock.advance(Duration::from_secs(600));
    let before = clock.now();
    bucket.acquire(60, &clock);
    assert_eq!(
        clock.now(),
        before,
        "a minute of idle time refills the whole bucket"
    );
    bucket.acquire(1, &clock);
    assert_eq!(
        clock.now(),
        before + Duration::from_secs(1),
        "the bucket held more than a minute"
    );
}

#[test]
fn a_cost_over_the_capacity_is_charged_as_a_whole_bucket() {
    let clock = VirtualClock::new();
    let bucket = TokenBucket::new(600, clock.now());
    bucket.acquire(5_000, &clock);
    assert_eq!(clock.now(), Duration::ZERO);
    bucket.acquire(5_000, &clock);
    assert_eq!(clock.now(), Duration::from_secs(60));
}

#[test]
fn settling_a_charge_gives_back_or_takes_more() {
    let clock = VirtualClock::new();
    let bucket = TokenBucket::new(600, clock.now());
    bucket.acquire(600, &clock);
    // The call used 200 less than it was charged: 200 tokens are back, so 100 do not wait.
    bucket.settle(-200, &clock);
    bucket.acquire(100, &clock);
    assert_eq!(clock.now(), Duration::ZERO);
    // It used more than charged: 100 were left, the balance is now -200, and the next caller waits
    // for the 300 it takes to pay the debt and have 100 (ten tokens a second).
    bucket.settle(300, &clock);
    bucket.acquire(100, &clock);
    assert_eq!(clock.now(), Duration::from_secs(30));
}

#[test]
fn a_429_halves_the_limit_and_each_success_adds_one_back() {
    let aimd = Aimd::new(8);
    assert_eq!(aimd.limit(), 8);
    let permit = aimd.acquire();
    aimd.rate_limited(permit);
    assert_eq!(aimd.limit(), 4);
    assert_eq!(aimd.lowest(), 4);
    for expected in 5..=8 {
        let permit = aimd.acquire();
        aimd.succeeded(permit);
        assert_eq!(aimd.limit(), expected);
    }
    let permit = aimd.acquire();
    aimd.succeeded(permit);
    assert_eq!(aimd.limit(), 8, "the limit passed the configured maximum");
    assert_eq!(aimd.lowest(), 4);
}

#[test]
fn the_limit_never_drops_below_one() {
    let aimd = Aimd::new(3);
    for _ in 0..6 {
        let permit = aimd.acquire();
        aimd.rate_limited(permit);
    }
    assert_eq!(aimd.limit(), 1);
    assert_eq!(aimd.lowest(), 1);
}

#[test]
fn the_429s_of_calls_already_in_flight_halve_the_limit_once() {
    let aimd = Aimd::new(8);
    let permits: Vec<_> = (0..4).map(|_| aimd.acquire()).collect();
    for permit in permits {
        aimd.rate_limited(permit);
    }
    assert_eq!(aimd.limit(), 4, "four simultaneous 429s are one event");
    // A call started after the halving that is limited too halves again.
    let permit = aimd.acquire();
    aimd.rate_limited(permit);
    assert_eq!(aimd.limit(), 2);
}

#[test]
fn a_call_that_ends_another_way_does_not_move_the_limit() {
    let aimd = Aimd::new(4);
    let permit = aimd.acquire();
    aimd.finished(permit);
    assert_eq!(aimd.limit(), 4);
}

#[test]
fn acquire_waits_until_a_permit_is_free() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let aimd = Aimd::new(1);
    let first = aimd.acquire();
    let got_second = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let second = aimd.acquire();
            got_second.store(true, Ordering::SeqCst);
            aimd.finished(second);
        });
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !got_second.load(Ordering::SeqCst),
            "the limit let two calls in"
        );
        aimd.finished(first);
    });
    assert!(got_second.load(Ordering::SeqCst));
}
