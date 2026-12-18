use super::*;
use std::sync::atomic::AtomicBool;

/// A run cancellation that cannot be forked for threads: a stateful fixture.
struct Single;

impl CancellationPort for Single {
    fn is_cancelled(&self) -> bool {
        false
    }
}

fn batch<'a>(
    pool: &'a AtomicBool,
    first_failed: &'a AtomicUsize,
    external: Option<&'a dyn CancellationPort>,
) -> BatchCancellation<'a> {
    BatchCancellation {
        pool: PoolCancellation { pool, external },
        position: 2,
        first_failed,
    }
}

#[test]
fn the_downloads_of_a_worker_stop_when_the_batch_the_pool_or_the_run_stops() {
    let (pool, first_failed) = (AtomicBool::new(false), AtomicUsize::new(usize::MAX));
    let never = execution::NeverCancelled;
    let cancellation = batch(&pool, &first_failed, Some(&never));
    let fork = cancellation
        .fork_scoped()
        .expect("a worker with a forkable run cancellation forks it for its downloads");
    assert!(!fork.is_cancelled());
    // An earlier partition of the batch failed: this one's results are discarded.
    first_failed.store(1, Ordering::Release);
    assert!(fork.is_cancelled());
    // A later partition failed: this one still counts.
    first_failed.store(3, Ordering::Release);
    assert!(!fork.is_cancelled());
    pool.store(true, Ordering::Release);
    assert!(fork.is_cancelled());
}

#[test]
fn a_worker_forks_for_its_downloads_without_a_run_cancellation_and_not_with_one_that_cannot_fork() {
    let (pool, first_failed) = (AtomicBool::new(false), AtomicUsize::new(usize::MAX));
    assert!(batch(&pool, &first_failed, None).fork_scoped().is_some());
    // The files of a page stay on the worker's thread, as before, when the run's own signal
    // cannot be given to other threads.
    assert!(
        batch(&pool, &first_failed, Some(&Single))
            .fork_scoped()
            .is_none()
    );
}
