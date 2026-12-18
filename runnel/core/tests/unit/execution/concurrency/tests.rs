use super::*;
use serde_json::json;
use std::sync::{
    Arc, Barrier, Condvar,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};

#[test]
fn stream_group_lock_serializes_workers_after_both_reach_the_gate() {
    let lock = Arc::new(StreamGroupLock::new());
    let start = Arc::new(Barrier::new(3));
    let attempts = Arc::new((Mutex::new(0usize), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let workers = (0..2)
        .map(|_| {
            let lock = Arc::clone(&lock);
            let start = Arc::clone(&start);
            let attempts = Arc::clone(&attempts);
            let release = Arc::clone(&release);
            let active = Arc::clone(&active);
            let maximum = Arc::clone(&maximum);
            thread::spawn(move || {
                start.wait();
                lock.run_with_attempt(
                    || {
                        let (count, changed) = &*attempts;
                        *count.lock().unwrap() += 1;
                        changed.notify_all();
                    },
                    || {
                        let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                        maximum.fetch_max(current, Ordering::AcqRel);
                        // Tell the test that a worker is inside the lock. The notice takes the
                        // mutex of `attempts`, so the test cannot miss it between its check and its wait.
                        {
                            let (count, changed) = &*attempts;
                            let _count = count.lock().unwrap();
                            changed.notify_all();
                        }
                        let (released, changed) = &*release;
                        let mut released = released.lock().unwrap();
                        while !*released {
                            released = changed.wait(released).unwrap();
                        }
                        active.fetch_sub(1, Ordering::AcqRel);
                    },
                );
            })
        })
        .collect::<Vec<_>>();
    start.wait();

    let (count, changed) = &*attempts;
    let mut count = count.lock().unwrap();
    // Both workers have reached the gate and one of them is inside the lock: the other cannot be.
    while *count < 2 || active.load(Ordering::Acquire) == 0 {
        count = changed.wait(count).unwrap();
    }
    assert_eq!(active.load(Ordering::Acquire), 1);
    // The worker inside the lock may still be waiting for this mutex to send its notice: let go of
    // it before joining, or the worker and this test wait for each other.
    drop(count);
    let (released, changed) = &*release;
    *released.lock().unwrap() = true;
    changed.notify_all();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(maximum.load(Ordering::Acquire), 1);
}

#[test]
fn concurrency_level_resolves_static_and_config_values_with_a_hard_cap() {
    let secrets = std::collections::BTreeSet::new();
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":4}),
            &Map::new(),
            &secrets,
        ),
        Ok(4)
    );
    let config = Map::from_iter([("workers".into(), json!(6))]);
    let empty = Map::new();
    let config_default = Template::parse("{{ config['workers'] or 2 }}").unwrap();
    assert_eq!(config_default.config_keys(), vec!["workers"]);
    assert!(config_default.config_only());
    assert_eq!(
        config_default.value(&Context {
            config: &config,
            partition: &empty,
            interval: &empty,
            state: &empty,
            now: chrono::DateTime::UNIX_EPOCH,
        }),
        Ok(json!(6))
    );
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":"{{ config['workers'] or 2 }}","max_concurrency":8}),
            &config,
            &secrets,
        ),
        Ok(6)
    );
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":33}),
            &Map::new(),
            &secrets,
        ),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":"{{ config['workers'] }}"}),
            &config,
            &secrets,
        ),
        Err(ExecutionError::Configuration)
    );
    let secret_keys = std::collections::BTreeSet::from(["workers".to_owned()]);
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":"{{ config['workers'] }}","max_concurrency":8}),
            &config,
            &secret_keys,
        ),
        Err(ExecutionError::Secret)
    );
    // A declared ceiling above Runnel's own cap is a ceiling nothing reaches: the cap holds.
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":"{{ config.get('workers', 5) }}","max_concurrency":40}),
            &Map::new(),
            &secrets,
        ),
        Ok(5)
    );
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":"{{ config['workers'] }}","max_concurrency":40}),
            &config,
            &secrets,
        ),
        Ok(6)
    );
    // A default above the cap, or a ceiling of zero, is still refused.
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":33,"max_concurrency":40}),
            &config,
            &secrets,
        ),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":4,"max_concurrency":0}),
            &config,
            &secrets,
        ),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        resolve_concurrency_level(
            &json!({"type":"ConcurrencyLevel","default_concurrency":7,"max_concurrency":6}),
            &config,
            &secrets,
        ),
        Err(ExecutionError::Configuration)
    );
}

#[test]
fn map_bounded_overlaps_work_without_exceeding_the_pool_size() {
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let rendezvous = Arc::new(Barrier::new(3));
    let result = map_bounded((0..6).collect(), 3, {
        let active = Arc::clone(&active);
        let maximum = Arc::clone(&maximum);
        let rendezvous = Arc::clone(&rendezvous);
        move |value| {
            let now = active.fetch_add(1, Ordering::SeqCst) + 1;
            maximum.fetch_max(now, Ordering::SeqCst);
            rendezvous.wait();
            active.fetch_sub(1, Ordering::SeqCst);
            Ok(value)
        }
    })
    .unwrap();
    assert_eq!(result, (0..6).collect::<Vec<_>>());
    assert_eq!(maximum.load(Ordering::SeqCst), 3);
}

#[test]
fn map_bounded_returns_results_in_input_order_after_reordered_completion() {
    let (release_first, wait_first) = mpsc::channel();
    let wait_first = Mutex::new(wait_first);
    let (completion, completed) = mpsc::channel();
    let result = map_bounded(vec![0, 1], 2, move |value| {
        if value == 0 {
            wait_first.lock().unwrap().recv().unwrap();
            completion.send(value).unwrap();
        } else {
            completion.send(value).unwrap();
            release_first.send(()).unwrap();
        }
        Ok(value)
    })
    .unwrap();
    assert_eq!(completed.try_iter().collect::<Vec<_>>(), vec![1, 0]);
    assert_eq!(result, vec![0, 1]);
}

#[test]
fn map_bounded_stops_starting_queued_work_after_a_worker_fails() {
    let (started, starts) = mpsc::channel();
    let result = map_bounded(vec![0, 1, 2, 3], 1, move |value| {
        started.send(value).unwrap();
        if value == 0 {
            return Err(ExecutionError::Response);
        }
        Ok(value)
    });
    assert_eq!(result, Err(ExecutionError::Response));
    assert_eq!(starts.try_iter().collect::<Vec<_>>(), vec![0]);
}

#[test]
fn map_bounded_signals_active_workers_to_stop_after_failure() {
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let started = Arc::new(AtomicUsize::new(0));
    let (stopped_tx, stopped_rx) = mpsc::channel();
    let worker_barrier = Arc::clone(&barrier);
    let worker_started = Arc::clone(&started);
    let result = map_bounded_cancellable(vec![0, 1, 2], 2, move |task, cancelled| {
        worker_started.fetch_add(1, Ordering::AcqRel);
        match task {
            0 => {
                worker_barrier.wait();
                Err(ExecutionError::Response)
            }
            1 => {
                worker_barrier.wait();
                while !cancelled.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                stopped_tx.send(()).unwrap();
                Ok(1)
            }
            _ => Ok(task),
        }
    });

    assert_eq!(result, Err(ExecutionError::Response));
    stopped_rx.try_recv().unwrap();
    assert_eq!(started.load(Ordering::Acquire), 2);
}

#[test]
fn map_bounded_rejects_zero_workers_and_handles_empty_input() {
    assert_eq!(map_bounded(Vec::<usize>::new(), 1, Ok), Ok(Vec::new()));
    assert_eq!(
        map_bounded(vec![1], 0, Ok),
        Err(ExecutionError::Configuration)
    );
}

#[test]
fn run_usage_reservations_are_shared_and_never_cross_a_limit() {
    let usage = Arc::new(RunUsage::default());
    let workers = (0..16)
        .map(|_| {
            let usage = Arc::clone(&usage);
            thread::spawn(move || usage.reserve_request(5).is_ok())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|accepted| *accepted)
            .count(),
        5
    );
    assert_eq!(RunUsage::reserve(&usage.records, 3, 4), Ok(0));
    assert_eq!(
        RunUsage::reserve(&usage.records, 2, 4),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn concurrent_workers_share_every_run_wide_quota() {
    let usage = Arc::new(RunUsage::default());
    let workers = (0..24)
        .map(|_| {
            let usage = Arc::clone(&usage);
            thread::spawn(move || {
                (
                    usage.reserve_request(7).is_ok(),
                    usage.reserve_response_capacity(11, 55).is_ok(),
                    usage.reserve_pages(1, 5).is_ok(),
                    usage.reserve_records(1, 3).is_ok(),
                    usage.reserve_partition(4).is_ok(),
                    usage.reserve_retry(2).is_ok(),
                    usage.reserve_async_poll(6).is_ok(),
                    usage.reserve_sample_pages(1, 8),
                )
            })
        })
        .collect::<Vec<_>>();
    let accepted = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .fold([0; 8], |mut counts, result| {
            for (count, accepted) in counts.iter_mut().zip([
                result.0, result.1, result.2, result.3, result.4, result.5, result.6, result.7,
            ]) {
                *count += usize::from(accepted);
            }
            counts
        });

    assert_eq!(accepted, [7, 5, 5, 3, 4, 2, 6, 8]);
}

#[test]
fn response_capacity_waits_for_pending_answers_and_stops_at_consumed_limit() {
    let usage = RunUsage::default();
    assert_eq!(usage.reserve_response_capacity(8, 8), Ok(8));
    assert_eq!(usage.reserve_response_capacity_or_wait(8, 8), Ok(None));
    // The first answer consumes two bytes and returns the other six.
    usage.release_response_capacity(6);
    usage.settle_response_reservation();
    assert_eq!(usage.reserve_response_capacity_or_wait(8, 8), Ok(Some(6)));
    assert_eq!(usage.response_bytes(), 8);
    assert_eq!(usage.reserve_response_capacity_or_wait(8, 8), Ok(None));
    // Once the second answer consumes its whole reservation, no peer can free space.
    usage.settle_response_reservation();
    assert_eq!(
        usage.reserve_response_capacity_or_wait(8, 8),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn concurrent_response_reservations_cannot_overcommit_and_return_unused_capacity() {
    let usage = Arc::new(RunUsage::default());
    let reservations = (0..8)
        .map(|_| {
            let usage = Arc::clone(&usage);
            thread::spawn(move || usage.reserve_response_capacity(10, 25))
        })
        .map(|worker| worker.join().unwrap().unwrap_or(0))
        .collect::<Vec<_>>();
    // A partial grant waits for pending peers instead of truncating a
    // response to the five temporarily unreserved bytes.
    assert_eq!(reservations.iter().sum::<usize>(), 20);

    let actual_bytes = reservations
        .iter()
        .filter(|&&reserved| reserved > 0)
        .count();
    for reserved in reservations {
        if reserved > 0 {
            usage.release_response_capacity(reserved - 1);
            usage.settle_response_reservation();
        }
    }
    assert_eq!(usage.response_bytes(), actual_bytes);
    assert_eq!(
        usage.reserve_response_capacity(25, 25),
        Ok(25 - actual_bytes)
    );
}

#[test]
fn a_partial_response_grant_waits_for_peer_refunds() {
    let usage = RunUsage::default();
    assert_eq!(
        usage.reserve_response_capacity_or_wait(64, 96),
        Ok(Some(64))
    );
    assert_eq!(usage.reserve_response_capacity_or_wait(64, 96), Ok(None));
    usage.release_response_capacity(16);
    usage.settle_response_reservation();
    assert_eq!(
        usage.reserve_response_capacity_or_wait(64, 96),
        Ok(Some(48))
    );
    usage.settle_response_reservation();
    assert_eq!(
        usage.reserve_response_capacity_or_wait(64, 96),
        Err(ExecutionError::Budget)
    );
}

#[test]
fn an_unused_response_guard_returns_and_settles_the_whole_grant() {
    let usage = RunUsage::default();
    {
        let grant = wait_for_response_capacity(&usage, 64, 96, || Ok(())).unwrap();
        assert_eq!(grant.amount(), 64);
    }
    assert_eq!(usage.response_bytes(), 0);
    let grant = wait_for_response_capacity(&usage, 64, 96, || Ok(())).unwrap();
    grant.consume(48);
    assert_eq!(usage.response_bytes(), 48);
    assert_eq!(
        usage.reserve_response_capacity_or_wait(64, 96),
        Ok(Some(48))
    );
}

#[test]
fn a_wait_the_server_asked_for_is_read_once_and_a_new_answer_replaces_it() {
    let usage = RunUsage::default();
    assert_eq!(usage.take_server_wait(), None);
    usage.note_server_wait(Some(std::time::Duration::from_millis(2_500)));
    assert_eq!(
        usage.take_server_wait(),
        Some(std::time::Duration::from_millis(2_500))
    );
    assert_eq!(usage.take_server_wait(), None, "reading forgets it");
    usage.note_server_wait(Some(std::time::Duration::from_secs(9)));
    usage.note_server_wait(None);
    assert_eq!(
        usage.take_server_wait(),
        None,
        "an answer that asked for nothing clears it"
    );
}
