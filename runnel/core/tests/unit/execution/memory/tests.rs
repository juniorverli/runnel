use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn permits_release_on_drop_and_track_the_peak() {
    let budget = MemoryBudget::new(100);
    let first = budget.try_acquire(60).unwrap();
    assert!(budget.try_acquire(41).is_none());
    let second = budget.try_acquire(40).unwrap();
    assert_eq!(budget.used(), 100);
    drop(first);
    drop(second);
    assert_eq!(budget.used(), 0);
    assert_eq!(budget.metrics().peak_bytes, 100);
}

#[test]
fn a_request_over_the_whole_budget_fails_at_once() {
    let budget = MemoryBudget::new(100);
    assert!(matches!(
        budget.acquire(101, &mut || Ok(())),
        Err(ExecutionError::Budget)
    ));
    assert!(matches!(
        budget.reserve_or_fail(101),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(budget.metrics().rejections, 2);
    assert_eq!(budget.used(), 0);
}

#[test]
fn growth_fails_without_losing_what_is_held() {
    let budget = MemoryBudget::new(100);
    let mut permit = budget.reserve_or_fail(30).unwrap();
    permit.try_grow(60).unwrap();
    assert!(matches!(permit.try_grow(11), Err(ExecutionError::Budget)));
    assert_eq!(permit.bytes(), 90);
    permit.shrink_to(10);
    assert_eq!(budget.used(), 10);
    drop(permit);
    assert_eq!(budget.used(), 0);
}

#[test]
fn a_waiter_is_admitted_when_a_holder_releases() {
    let budget = MemoryBudget::new(100);
    let held = budget.try_acquire(80).unwrap();
    let waiter = {
        let budget = Arc::clone(&budget);
        std::thread::spawn(move || {
            budget
                .acquire(50, &mut || Ok(()))
                .map(|permit| permit.bytes())
        })
    };
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(budget.used(), 80, "the waiter must not be admitted early");
    drop(held);
    assert_eq!(waiter.join().unwrap(), Ok(50));
    let metrics = budget.metrics();
    assert_eq!(metrics.waits, 1);
    assert!(metrics.wait_micros > 0);
    assert_eq!(budget.used(), 0);
}

#[test]
fn a_blocked_waiter_stops_on_control_failure_and_holds_nothing() {
    let budget = MemoryBudget::new(100);
    let _held = budget.try_acquire(100).unwrap();
    let cancelled = AtomicBool::new(false);
    let waiter = std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            budget.acquire(10, &mut || {
                if cancelled.load(Ordering::Acquire) {
                    Err(ExecutionError::Cancelled)
                } else {
                    Ok(())
                }
            })
        });
        std::thread::sleep(Duration::from_millis(30));
        cancelled.store(true, Ordering::Release);
        waiter.join().unwrap()
    });
    assert!(matches!(waiter, Err(ExecutionError::Cancelled)));
    assert_eq!(budget.used(), 100);
}

#[test]
fn a_stage_building_one_record_is_refused_when_the_shared_allowance_is_full() {
    let budget = MemoryBudget::new(100);
    let _others = budget.try_acquire(95).unwrap();
    let mut permit = budget.acquire_forced(0).unwrap();
    permit.grow_forced(30).unwrap();
    assert_eq!(permit.bytes(), 30);
    assert_eq!(budget.used(), 125);
    assert!(matches!(permit.grow_forced(1), Err(ExecutionError::Budget)));
    assert_eq!(budget.used(), 125);
    assert_eq!(permit.bytes(), 30);
    assert_eq!(budget.metrics().forced_admissions, 1);
    drop(permit);
    assert_eq!(budget.used(), 95);
}

#[test]
fn forced_admission_passes_the_limit_by_one_batch_and_is_counted() {
    let budget = MemoryBudget::new(100);
    let full = budget.try_acquire(100).unwrap();
    let forced = budget.acquire_forced(20).unwrap();
    assert_eq!(budget.used(), 120);
    assert_eq!(budget.metrics().forced_admissions, 1);
    assert_eq!(budget.metrics().peak_bytes, 120);
    drop(forced);
    drop(full);
    assert_eq!(budget.used(), 0);
}

#[test]
fn forced_allowance_is_one_aggregate_ceiling_across_competing_runs() {
    let budget = MemoryBudget::new(1000);
    let full = budget.try_acquire(1000).unwrap();
    let starts = Arc::new(std::sync::Barrier::new(9));
    let acquired = Arc::new(std::sync::Barrier::new(9));
    let threads = (0..8)
        .map(|_| {
            let budget = Arc::clone(&budget);
            let starts = Arc::clone(&starts);
            let acquired = Arc::clone(&acquired);
            std::thread::spawn(move || {
                starts.wait();
                let permit = budget.acquire_forced(80);
                acquired.wait();
                permit.is_ok()
            })
        })
        .collect::<Vec<_>>();
    starts.wait();
    acquired.wait();
    let accepted = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .filter(|accepted| *accepted)
        .count();
    assert_eq!(accepted, 3);
    assert_eq!(budget.metrics().peak_bytes, 1240);
    assert_eq!(budget.metrics().rejections, 5);
    assert!(matches!(
        budget.acquire_forced(1251),
        Err(ExecutionError::Budget)
    ));
    drop(full);
    // The allowance does not make a single item larger than the whole budget admissible.
    assert!(matches!(
        budget.acquire_forced(1001),
        Err(ExecutionError::Budget)
    ));
    assert_eq!(budget.used(), 0);
}

#[test]
fn full_allowance_fails_without_waiting_and_cancellation_still_takes_precedence() {
    let budget = MemoryBudget::new(100);
    let full = budget.try_acquire(100).unwrap();
    let allowance = budget.acquire_forced(25).unwrap();
    assert!(matches!(
        budget.acquire_ordered(1, &mut || Ok(()), &|| true),
        Err(ExecutionError::Budget)
    ));
    assert!(matches!(
        budget.acquire_ordered(1, &mut || Err(ExecutionError::Cancelled), &|| true),
        Err(ExecutionError::Cancelled)
    ));
    assert_eq!(budget.used(), 125);
    drop((allowance, full));
    assert_eq!(budget.used(), 0);
}

#[test]
fn the_head_of_an_ordered_delivery_is_admitted_while_others_wait() {
    let budget = MemoryBudget::new(100);
    let _full = budget.try_acquire(100).unwrap();
    let head = AtomicBool::new(false);
    let admitted = std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            budget
                .acquire_ordered(10, &mut || Ok(()), &|| head.load(Ordering::Acquire))
                .map(|permit| permit.bytes())
        });
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(budget.used(), 100, "not the head: still waiting");
        head.store(true, Ordering::Release);
        waiter.join().unwrap()
    });
    assert_eq!(admitted, Ok(10));
    assert_eq!(budget.metrics().forced_admissions, 1);
}

#[test]
fn a_later_worker_leaves_room_for_the_head_of_the_delivery() {
    let budget = MemoryBudget::new(100);
    let _first = budget.acquire_leaving(60, 30, &mut || Ok(())).unwrap();
    // 60 held, 30 to leave: a further 15 would eat into the head's reserve.
    let waiter = {
        let budget = Arc::clone(&budget);
        std::thread::spawn(move || {
            budget
                .acquire_leaving(15, 30, &mut || Ok(()))
                .map(|permit| permit.bytes())
        })
    };
    std::thread::sleep(Duration::from_millis(40));
    assert_eq!(budget.used(), 60, "the later worker is still waiting");
    // The head asks for what it needs without leaving anything and is admitted at once.
    let head = budget.acquire(40, &mut || Ok(())).unwrap();
    assert_eq!(head.bytes(), 40);
    drop(head);
    drop(_first);
    assert_eq!(waiter.join().unwrap(), Ok(15));
}

#[test]
fn the_parent_cache_defaults_to_512_mib_within_the_memory_budget_and_must_fit_it() {
    // The default budget is 256 MiB, so the default cache is the budget; a larger budget gets 512.
    assert_eq!(
        ResourceLimits::default().parent_cache_bytes,
        DEFAULT_MEMORY_BYTES
    );
    let large = ResourceLimits {
        memory_bytes: 1024 * 1024 * 1024,
        parent_cache_bytes: DEFAULT_PARENT_CACHE_BYTES,
        ..ResourceLimits::default()
    };
    assert!(large.validate().is_ok());
    let over = ResourceLimits {
        parent_cache_bytes: DEFAULT_MEMORY_BYTES + 1,
        ..ResourceLimits::default()
    };
    assert_eq!(
        over.invalid(),
        Some(InvalidResources::ParentCacheBytes {
            memory_bytes: DEFAULT_MEMORY_BYTES
        })
    );
    let message = over.invalid().unwrap().message();
    assert!(
        message.starts_with("resources.parent_cache_bytes"),
        "{message}"
    );
    let zero = ResourceLimits {
        parent_cache_bytes: 0,
        ..ResourceLimits::default()
    };
    assert!(zero.validate().is_err());
}

#[test]
fn resource_limits_reject_unusable_combinations() {
    assert!(ResourceLimits::default().validate().is_ok());
    for limits in [
        ResourceLimits {
            memory_bytes: 1024,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            batch_records: 0,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            batch_bytes: 0,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            record_bytes: 0,
            ..ResourceLimits::default()
        },
        ResourceLimits {
            batch_bytes: DEFAULT_MEMORY_BYTES,
            ..ResourceLimits::default()
        },
    ] {
        assert!(limits.validate().is_err(), "{limits:?}");
    }
}
