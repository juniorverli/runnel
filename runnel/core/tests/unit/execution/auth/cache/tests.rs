use super::*;

fn fetch(cache: &TokenCache, id: usize) -> Fetch {
    match cache.acquire(id, DateTime::UNIX_EPOCH).unwrap() {
        Acquisition::Fetch(owner) => owner,
        _ => panic!("expected acquisition owner"),
    }
}

fn token(value: &str) -> Token {
    Token {
        value: value.into(),
        refresh_at: None,
    }
}

#[test]
fn delayed_rejection_cannot_invalidate_a_newer_token_generation() {
    let cache = TokenCache::default();
    let (_, old) = fetch(&cache, 7).complete(Ok(token("old"))).unwrap();
    cache.invalidate(old);
    let (_, new) = fetch(&cache, 7).complete(Ok(token("new"))).unwrap();
    cache.invalidate(old);
    assert_eq!(cache.ready(7, DateTime::UNIX_EPOCH).unwrap().0.value, "new");
    cache.invalidate(new);
    assert!(cache.ready(7, DateTime::UNIX_EPOCH).is_none());
}

#[test]
fn fetching_is_single_flight_and_completed_values_wake_every_peer() {
    let cache = TokenCache::default();
    let owner = fetch(&cache, 3);
    std::thread::scope(|scope| {
        let (sent, received) = std::sync::mpsc::channel();
        let workers = (0..8)
            .map(|_| {
                let cache = cache.clone();
                let sent = sent.clone();
                scope.spawn(move || {
                    let Acquisition::Wait(generation) =
                        cache.acquire(3, DateTime::UNIX_EPOCH).unwrap()
                    else {
                        panic!("peer must not acquire the provider exchange");
                    };
                    sent.send(()).unwrap();
                    cache.wait(3, generation, Duration::from_secs(1));
                    cache.ready(3, DateTime::UNIX_EPOCH).unwrap().0.value
                })
            })
            .collect::<Vec<_>>();
        for _ in 0..8 {
            received.recv_timeout(Duration::from_secs(1)).unwrap();
        }
        owner.complete(Ok(token("shared"))).unwrap();
        for worker in workers {
            assert_eq!(worker.join().unwrap(), "shared");
        }
    });
}

#[test]
fn failed_and_panicked_owners_release_waiters_without_another_exchange() {
    for panic_owner in [false, true] {
        let cache = TokenCache::default();
        let owner = fetch(&cache, 1);
        let expected = if panic_owner {
            ExecutionError::Concurrency
        } else {
            ExecutionError::Secret
        };
        std::thread::scope(|scope| {
            let (entered, waiting) = std::sync::mpsc::channel();
            let workers = (0..4).map(|_| {
                let cache = cache.clone();
                let entered = entered.clone();
                let expected = expected.clone();
                scope.spawn(move || {
                    let Acquisition::Wait(generation) = cache.acquire(1, DateTime::UNIX_EPOCH).unwrap() else {
                        panic!("peer must observe the existing owner");
                    };
                    // Signal while holding the wait mutex. The owner cannot publish until
                    // this peer atomically releases it into the condition-variable wait.
                    let mut state = cache.0.lock();
                    entered.send(()).unwrap();
                    while matches!(state.entries.get(&1), Some(Entry::Fetching(current)) if *current == generation) {
                        let (next, timeout) = cache.0.changed.wait_timeout(state, Duration::from_secs(2)).unwrap();
                        state = next;
                        assert!(!timeout.timed_out(), "owner must wake a blocked peer");
                    }
                    drop(state);
                    match cache.acquire(1, DateTime::UNIX_EPOCH) {
                        Err(error) => assert_eq!(error, expected),
                        _ => panic!("a failed owner must not permit another acquisition"),
                    }
                })
            }).collect::<Vec<_>>();
            for _ in 0..4 {
                waiting.recv_timeout(Duration::from_secs(2)).unwrap();
            }
            if panic_owner {
                assert!(
                    std::panic::catch_unwind(|| {
                        let _owner = owner;
                        panic!("provider owner panicked");
                    })
                    .is_err()
                );
            } else {
                assert!(owner.complete(Err(ExecutionError::Secret)).is_err());
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        assert_eq!(cache.0.lock().next_generation, 1);
    }
}
