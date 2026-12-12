//! Rate control: token buckets for requests and tokens per minute, and the concurrency limit that
//! halves on a 429 and recovers on success (AIMD).
//! Each output-table execution creates its own buckets in the Runnel Enrich process.

use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Duration;

use crate::clock::Clock;

const SECONDS_PER_MINUTE: f64 = 60.0;

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic in a worker poisons the lock; the data is still consistent, so the others carry on
    // and the scope reports the panic.
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A token bucket that refills `per_minute` tokens a minute and holds at most that many. It starts
/// full. A cost larger than the bucket is charged as a whole bucket, so one big call waits for a
/// full minute of budget and then goes.
#[derive(Debug)]
pub struct TokenBucket {
    capacity: f64,
    per_second: f64,
    state: Mutex<BucketState>,
}

#[derive(Debug)]
struct BucketState {
    available: f64,
    updated: Duration,
}

impl TokenBucket {
    /// A bucket of `per_minute` tokens. `now` is the clock's time at creation.
    pub fn new(per_minute: u64, now: Duration) -> Self {
        let capacity = per_minute.max(1) as f64;
        Self {
            capacity,
            per_second: capacity / SECONDS_PER_MINUTE,
            state: Mutex::new(BucketState {
                available: capacity,
                updated: now,
            }),
        }
    }

    fn refill(&self, state: &mut BucketState, now: Duration) {
        let elapsed = now.saturating_sub(state.updated).as_secs_f64();
        state.available = (state.available + elapsed * self.per_second).min(self.capacity);
        state.updated = state.updated.max(now);
    }

    /// Takes `cost` tokens, sleeping on `clock` until the bucket holds them. Returns what was taken,
    /// which is less than `cost` when `cost` is over the capacity: settle against that.
    pub fn acquire(&self, cost: u64, clock: &dyn Clock) -> u64 {
        let cost = (cost as f64).min(self.capacity);
        loop {
            let wait = {
                let mut state = locked(&self.state);
                self.refill(&mut state, clock.now());
                if state.available >= cost {
                    state.available -= cost;
                    None
                } else {
                    Some((cost - state.available) / self.per_second)
                }
            };
            match wait {
                None => return cost as u64,
                Some(seconds) => clock.sleep(Duration::from_secs_f64(seconds)),
            }
        }
    }

    /// Corrects a charge once the real cost is known: `delta` is the real cost minus the charge.
    /// The balance may go below zero (the next caller waits it off) and never above the capacity.
    pub fn settle(&self, delta: i64, clock: &dyn Clock) {
        let mut state = locked(&self.state);
        self.refill(&mut state, clock.now());
        state.available = (state.available - delta as f64).clamp(-self.capacity, self.capacity);
    }
}

/// The number of calls that may be in flight. It starts at the configured maximum, halves (never
/// below one) when the provider answers 429, and gains one back on each success.
#[derive(Debug)]
pub struct Aimd {
    maximum: u32,
    state: Mutex<AimdState>,
    changed: Condvar,
}

#[derive(Debug)]
struct AimdState {
    limit: u32,
    lowest: u32,
    active: u32,
    /// Counts the halvings, so that the 429s of calls that were already in flight when the limit
    /// last halved do not halve it again.
    epoch: u64,
}

/// A permit to make one call. Hand it back with [`Aimd::succeeded`], [`Aimd::rate_limited`] or
/// [`Aimd::finished`].
#[derive(Debug)]
#[must_use]
pub struct Permit {
    epoch: u64,
}

impl Aimd {
    pub fn new(maximum: u32) -> Self {
        let maximum = maximum.max(1);
        Self {
            maximum,
            state: Mutex::new(AimdState {
                limit: maximum,
                lowest: maximum,
                active: 0,
                epoch: 0,
            }),
            changed: Condvar::new(),
        }
    }

    /// Waits until fewer calls are in flight than the limit allows.
    pub fn acquire(&self) -> Permit {
        let mut state = locked(&self.state);
        while state.active >= state.limit {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        state.active += 1;
        Permit { epoch: state.epoch }
    }

    /// The call worked: one more call may run at a time, up to the maximum.
    pub fn succeeded(&self, _permit: Permit) {
        let mut state = locked(&self.state);
        state.active -= 1;
        state.limit = (state.limit + 1).min(self.maximum);
        self.changed.notify_all();
    }

    /// The provider answered 429: halve the limit, unless a call that started after the last
    /// halving has not been answered yet.
    pub fn rate_limited(&self, permit: Permit) {
        let mut state = locked(&self.state);
        state.active -= 1;
        if permit.epoch == state.epoch {
            state.limit = (state.limit / 2).max(1);
            state.lowest = state.lowest.min(state.limit);
            state.epoch += 1;
        }
        self.changed.notify_all();
    }

    /// The call ended some other way: the limit does not move.
    pub fn finished(&self, _permit: Permit) {
        let mut state = locked(&self.state);
        state.active -= 1;
        self.changed.notify_all();
    }

    /// The limit now.
    pub fn limit(&self) -> u32 {
        locked(&self.state).limit
    }

    /// The lowest the limit has been.
    pub fn lowest(&self) -> u32 {
        locked(&self.state).lowest
    }
}
