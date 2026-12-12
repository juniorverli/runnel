//! A property of the executor: the same input and the same cache give the same rows, whatever the
//! number of workers and however the calls interleave, and a cache that a first run filled gives
//! those rows again without paying for the results it holds.

mod common;

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::AtomicBool;

use common::fake::{self, Fake, error, request_tag};
use proptest::prelude::*;
use runnel_enrich::{
    Executor, MemoryCache, ModelErrorKind, ModelRequest, RunContext, RunOptions, RunOutcome,
    VirtualClock,
};

/// Whether the model fails this call for good. A pure function of the seed and what is asked, so
/// that every run of a case sees the same failures.
fn fails(seed: u64, request: &ModelRequest, one_in: u64) -> bool {
    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    request.operation.hash(&mut hasher);
    request_tag(request).hash(&mut hasher);
    hasher.finish().is_multiple_of(one_in)
}

fn run(
    seed: u64,
    one_in: u64,
    workers: u32,
    count: usize,
    cache: &MemoryCache,
) -> (RunOutcome, usize) {
    let fake = Fake::scripted(move |request, _| {
        fails(seed, request, one_in).then(|| Err(error(ModelErrorKind::Blocked)))
    });
    let mut block = fake::example_block();
    block.rate.max_concurrency = workers;
    let executor = Executor::new(
        &block,
        "memo_enrichment",
        fake::plans(&block),
        RunOptions::new("herbarium-memos-enriched", "2026-11-20T10:00:00Z"),
    )
    .unwrap();
    let cancel = AtomicBool::new(false);
    let clock = VirtualClock::new();
    let make = || fake.model();
    let ctx = RunContext {
        make_model: &make,
        cache,
        clock: &clock,
        spend: None,
        cancel: &cancel,
    };
    let outcome = executor.run(&fake::items(count), &ctx, &mut |_| Ok(()));
    (outcome, fake.call_count())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn the_same_input_and_cache_give_the_same_rows(
        seed in any::<u64>(),
        one_in in 2u64..8,
        count in 1usize..6,
        workers_a in 1u32..5,
        workers_b in 1u32..5,
    ) {
        let cache = MemoryCache::new();
        let (first, first_calls) = run(seed, one_in, workers_a, count, &cache);
        prop_assert_eq!(first.stop, None);
        prop_assert_eq!(first.rows.len(), count);
        prop_assert_eq!(first.stats.cache_hits, 0);

        // The same cache again: the same rows, and only the calls that failed are made again,
        // because a failure is not cached.
        let (second, second_calls) = run(seed, one_in, workers_b, count, &cache);
        prop_assert_eq!(&second.rows, &first.rows);
        prop_assert!(second_calls <= first_calls);
        prop_assert_eq!(second.stats.provider_calls as usize, second_calls);

        // An empty cache and another number of workers: the same rows again.
        let (third, _) = run(seed, one_in, workers_b, count, &MemoryCache::new());
        prop_assert_eq!(&third.rows, &first.rows);
    }

    #[test]
    fn a_warm_cache_makes_no_call_when_nothing_failed(
        seed in any::<u64>(),
        count in 1usize..6,
        workers in 1u32..5,
    ) {
        // One in 2^40 calls fails: none of them.
        let cache = MemoryCache::new();
        let (first, first_calls) = run(seed, 1 << 40, workers, count, &cache);
        prop_assert!(first.rows.iter().all(|r| r.status() == "succeeded"));
        let (second, second_calls) = run(seed, 1 << 40, workers, count, &cache);
        prop_assert_eq!(second_calls, 0);
        prop_assert_eq!(&second.rows, &first.rows);
        prop_assert_eq!(second.stats.cache_hits as usize, first_calls);
    }
}
