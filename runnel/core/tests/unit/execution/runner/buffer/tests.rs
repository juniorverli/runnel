use super::*;
use serde_json::json;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, mpsc};

#[test]
fn a_full_shared_allowance_rejects_a_queue_chunk_before_send() {
    let budget = MemoryBudget::new(100);
    let full = budget.reserve_or_fail(100).unwrap();
    let allowance = budget.acquire_forced(25).unwrap();
    let sent = AtomicBool::new(false);
    let head = AtomicUsize::new(0);
    let send = |_: usize, _: Vec<u8>, _: Option<MemoryPermit>| {
        sent.store(true, Ordering::Release);
        Ok(())
    };
    let sink = StreamingSink {
        send: &send,
        capacity: 100,
        error: None,
        memory: Some(&budget),
        head: &head,
        position: 0,
        files: None,
    };
    assert_eq!(sink.enqueue(0, &[json!(1)]), Err(ExecutionError::Budget));
    assert!(!sent.load(Ordering::Acquire));
    assert_eq!(budget.used(), 125);
    drop((allowance, full));
    assert_eq!(budget.used(), 0);
}

#[test]
fn later_queue_waits_for_budget_and_preserves_head_reserve() {
    let budget = MemoryBudget::new(100);
    let held = budget.reserve_or_fail(70).unwrap();
    let queue = Queue::<()>::new(100);
    let head = AtomicUsize::new(0);
    let cancelled = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel();
        let budget = &budget;
        let queue = &queue;
        let head = &head;
        let cancelled = &cancelled;
        scope.spawn(move || {
            tx.send(queue.send_budgeted(1, vec![0; 10], budget, 25, head, 1, cancelled))
                .unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        assert_eq!(budget.used(), 70);
        drop(held);
        assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());
    });
    assert_eq!(budget.used(), 10);
    drop(queue);
    assert_eq!(budget.used(), 0);
    assert!(budget.metrics().waits > 0);
}

#[test]
fn a_chunk_that_cannot_leave_the_reserve_waits_until_its_worker_is_head() {
    let budget = MemoryBudget::new(100);
    let queue = Queue::<()>::new(100);
    let head = AtomicUsize::new(0);
    let cancelled = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel();
        let (queue, budget, head, cancelled) = (&queue, &budget, &head, &cancelled);
        scope.spawn(move || {
            tx.send(queue.send_budgeted(1, vec![0; 80], budget, 25, head, 1, cancelled))
                .unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        head.store(1, Ordering::Release);
        assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());
    });
    assert_eq!(budget.used(), 80);
    drop(queue);
    assert_eq!(budget.used(), 0);
}

#[test]
fn chunk_boundaries_include_escaped_bytes_separators_and_brackets() {
    let budget = MemoryBudget::new(100);
    let head = AtomicUsize::new(0);
    let chunks = Mutex::new(Vec::new());
    let send = |index, bytes: Vec<u8>, permit: Option<MemoryPermit>| {
        assert_eq!(index, 7);
        let permit = permit.unwrap();
        assert_eq!(permit.bytes(), bytes.len());
        chunks.lock().unwrap().push(bytes);
        Ok(())
    };
    let sink = StreamingSink {
        send: &send,
        capacity: 8,
        error: None,
        memory: Some(&budget),
        head: &head,
        position: 0,
        files: None,
    };
    sink.enqueue(7, &[json!(1), json!("\n"), json!(true)])
        .unwrap();
    sink.enqueue(7, &[]).unwrap();

    assert_eq!(
        chunks.into_inner().unwrap(),
        [br#"[1,"\n"]"#.to_vec(), b"[true]".to_vec(), b"[]".to_vec()]
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn queue_bytes_stay_bounded_and_producer_waits_for_the_consumer() {
    let queue = Queue::<()>::new(16);
    let cancelled = AtomicBool::new(false);
    let sent = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let (ready, started) = mpsc::channel();
        let (queue, cancelled, sent) = (&queue, &cancelled, &sent);
        scope.spawn(move || {
            queue.send(0, vec![0; 16], None, cancelled).unwrap();
            sent.fetch_add(1, Ordering::Release);
            ready.send(()).unwrap();
            queue.send(0, vec![1; 16], None, cancelled).unwrap();
            sent.fetch_add(1, Ordering::Release);
        });
        started.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(sent.load(Ordering::Acquire), 1);
        let mut state = queue.state.lock().unwrap();
        assert_eq!(state.bytes, 16);
        assert_eq!(state.high_water, 16);
        state.pages.pop_front();
        state.bytes = 0;
        queue.changed.notify_all();
    });
    assert_eq!(sent.load(Ordering::Acquire), 2);
    assert_eq!(queue.state.lock().unwrap().high_water, 16);
}

#[test]
fn ordered_chunks_make_progress_when_later_workers_fill_their_queues() {
    let mut values = Vec::new();
    ordered_with_capacity(
        vec![0, 1, 2],
        32,
        None,
        |index, _, sink| {
            // One page is far larger than its queue; chunks retain record order.
            sink.page(
                index,
                &(0..500).map(|value| json!({"n":value})).collect::<Vec<_>>(),
            )?;
            Ok(index)
        },
        |event| {
            if let Event::Page(index, records) = event {
                values.extend(
                    records
                        .into_iter()
                        .map(|record| (index, record["n"].as_u64().unwrap())),
                );
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        values,
        (0..3)
            .flat_map(|index| (0..500).map(move |n| (index, n)))
            .collect::<Vec<_>>()
    );
}

#[test]
fn consumer_stop_unblocks_full_queues_and_joins_all_workers() {
    for failure in [
        ExecutionError::Deadline,
        ExecutionError::Cancelled,
        ExecutionError::Lease,
        ExecutionError::Sink,
    ] {
        let stopped = Arc::new(AtomicUsize::new(0));
        let result = ordered_with_capacity(
            vec![0, 1],
            16,
            None,
            |index, _, sink| {
                while sink.page(index, &[json!(1)]).is_ok() {}
                stopped.fetch_add(1, Ordering::AcqRel);
                Err::<(), _>(sink.error().unwrap())
            },
            |event| match event {
                Event::Page(..) => Err(failure.clone()),
                _ => Ok(()),
            },
        );
        assert_eq!(result, Err(failure));
        assert_eq!(stopped.load(Ordering::Acquire), 2);
    }
}

#[test]
fn a_worker_panic_cancels_blocked_peers_and_preserves_its_failure() {
    let result = ordered_with_capacity(
        vec![0, 1],
        16,
        None,
        |index, _, sink| {
            if index == 1 {
                panic!("injected worker failure");
            }
            while sink.page(index, &[json!(1)]).is_ok() {}
            Err::<(), _>(sink.error().unwrap())
        },
        |_| Ok(()),
    );
    assert_eq!(result, Err(ExecutionError::Concurrency));
}

#[test]
fn a_panicking_consumer_closes_queues_before_joining_workers() {
    let stopped = AtomicUsize::new(0);
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _ = ordered_with_capacity(
            vec![0, 1],
            16,
            None,
            |index, _, sink| {
                while sink.page(index, &[json!(1)]).is_ok() {}
                stopped.fetch_add(1, Ordering::AcqRel);
                Err::<(), _>(sink.error().unwrap())
            },
            |event| {
                if let Event::Page(..) = event {
                    panic!("injected consumer panic");
                }
                Ok(())
            },
        );
    }));
    assert!(result.is_err());
    assert_eq!(stopped.load(Ordering::Acquire), 2);
}

#[test]
fn queued_chunks_are_charged_to_the_budget_and_returned_on_every_path() {
    let budget = MemoryBudget::new(1024 * 1024);
    let mut taken = 0;
    ordered_with_capacity(
        vec![0, 1],
        64,
        Some(&budget),
        |index, _, sink| {
            for value in 0..50 {
                sink.page(index, &[json!({"n": value})])?;
            }
            Ok(index)
        },
        |event| {
            if let Event::Page(..) = event {
                taken += 1;
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(taken, 100);
    assert!(
        budget.metrics().peak_bytes > 0,
        "chunks were charged while queued"
    );
    assert_eq!(budget.used(), 0, "and returned when taken");
    // A consumer that stops leaves nothing charged either: queued chunks are dropped.
    let result = ordered_with_capacity(
        vec![0, 1],
        64,
        Some(&budget),
        |index, _, sink| {
            while sink.page(index, &[json!(1)]).is_ok() {}
            Err::<(), _>(sink.error().unwrap())
        },
        |event| match event {
            Event::Page(..) => Err(ExecutionError::Sink),
            _ => Ok(()),
        },
    );
    assert_eq!(result, Err(ExecutionError::Sink));
    assert_eq!(budget.used(), 0);
}

#[test]
fn only_the_worker_being_drained_is_the_head_of_the_delivery() {
    let later_saw_it_was_not_head = AtomicBool::new(false);
    let later_became_head = AtomicBool::new(false);
    ordered_with_capacity(
        vec![0, 1],
        1024,
        None,
        |index, _, sink| {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            if index == 1 {
                assert!(
                    !sink.delivery_head(),
                    "the consumer is still on the first queue"
                );
                later_saw_it_was_not_head.store(true, Ordering::Release);
                while !sink.delivery_head() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "never became the head"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
                later_became_head.store(true, Ordering::Release);
            } else {
                assert!(sink.delivery_head());
                while !later_saw_it_was_not_head.load(Ordering::Acquire) {
                    assert!(std::time::Instant::now() < deadline);
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(index)
        },
        |_| Ok(()),
    )
    .unwrap();
    assert!(later_became_head.load(Ordering::Acquire));
}

#[test]
fn an_indivisible_oversized_record_fails_without_queueing_it() {
    let mut emitted = 0;
    let result = ordered_with_capacity(
        vec![()],
        16,
        None,
        |_, _, sink| {
            sink.page(0, &[json!({"secret": "x".repeat(100)})])
                .map_err(|_| sink.error().unwrap())
        },
        |event| {
            if let Event::Page(..) = event {
                emitted += 1;
            }
            Ok(())
        },
    );
    assert_eq!(result, Err(ExecutionError::Budget));
    assert_eq!(emitted, 0);
}

#[test]
fn a_worker_with_a_panicking_payload_stops_delivery_and_joins_its_peer() {
    struct PanickingPayload;
    impl Drop for PanickingPayload {
        fn drop(&mut self) {
            panic!("panic payload destructor");
        }
    }

    let peer_stopped = AtomicBool::new(false);
    let result = ordered_with_capacity(
        vec![0, 1],
        16,
        None,
        |index, cancelled, sink| {
            if index == 1 {
                std::panic::panic_any(PanickingPayload);
            }
            while !cancelled.load(Ordering::Acquire) {
                if sink.page(index, &[json!(1)]).is_err() {
                    break;
                }
            }
            peer_stopped.store(true, Ordering::Release);
            Ok(())
        },
        |event| match event {
            Event::Complete(()) => panic!("cancelled peer must not complete"),
            Event::Page(..) | Event::Poll => Ok(()),
        },
    );
    assert_eq!(result, Err(ExecutionError::Concurrency));
    assert!(peer_stopped.load(Ordering::Acquire));
}
