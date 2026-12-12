//! The executor's limits: AIMD concurrency, requests and tokens per minute on a virtual clock, the
//! USD and token caps, the circuit breaker, cancellation and the checkpoint callback.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::fake::{self, Fake, error, items};
use runnel_enrich::{
    Checkpoint, Clock, EnrichBlock, ExecItem, Executor, Level, LimitsConfig, MemoryCache,
    ModelErrorKind, RunContext, RunOptions, RunOutcome, StopReason, VirtualClock,
};

const ENRICHED_AT: &str = "2026-11-20T10:00:00Z";

struct Harness {
    clock: VirtualClock,
    cache: MemoryCache,
    cancel: Arc<AtomicBool>,
}

impl Harness {
    fn new() -> Self {
        Self {
            clock: VirtualClock::new(),
            cache: MemoryCache::new(),
            cancel: Arc::new(AtomicBool::new(false)),
        }
    }

    fn run(
        &self,
        block: &EnrichBlock,
        options: RunOptions,
        items: &[ExecItem],
        fake: &Fake,
        checkpoint: &mut (dyn FnMut(&Checkpoint) -> Result<(), String> + Send),
    ) -> RunOutcome {
        let executor =
            Executor::new(block, "memo_enrichment", fake::plans(block), options).expect("a plan");
        let make = || fake.model();
        let ctx = RunContext {
            make_model: &make,
            cache: &self.cache,
            clock: &self.clock,
            spend: None,
            cancel: &self.cancel,
        };
        executor.run(items, &ctx, checkpoint)
    }

    fn simple(&self, block: &EnrichBlock, items: &[ExecItem], fake: &Fake) -> RunOutcome {
        self.run(
            block,
            RunOptions::new("herbarium-memos-enriched", ENRICHED_AT),
            items,
            fake,
            &mut |_| Ok(()),
        )
    }
}

fn transcripts(concurrency: u32) -> EnrichBlock {
    let mut block = fake::only_operations(&["transcript"]);
    block.rate.max_concurrency = concurrency;
    block
}

#[test]
fn aimd_halves_the_concurrency_on_a_429_and_recovers_on_success() {
    let fake = Fake::scripted(|_, index| {
        (index == 0).then(|| {
            let mut limited = error(ModelErrorKind::RateLimited);
            limited.retry_after = Some(Duration::from_secs(2));
            Err(limited)
        })
    });
    let harness = Harness::new();
    let outcome = harness.simple(&transcripts(8), &items(24), &fake);
    assert_eq!(outcome.stop, None);
    assert_eq!(outcome.rows.len(), 24);
    assert!(outcome.rows.iter().all(|r| r.status() == "succeeded"));
    assert_eq!(outcome.stats.lowest_concurrency, 4, "a 429 halves 8");
    assert_eq!(
        outcome.stats.final_concurrency, 8,
        "the successes won it back"
    );
    assert!(
        harness.clock.now() >= Duration::from_secs(2),
        "the Retry-After was not waited"
    );
}

#[test]
fn aimd_never_runs_more_calls_than_its_limit() {
    let fake = Fake::new();
    *fake.0.overlap.lock().unwrap() = vec!["transcript".to_owned()];
    let harness = Harness::new();
    harness.simple(&transcripts(3), &items(9), &fake);
    assert!(fake.0.max_in_flight.load(Ordering::SeqCst) <= 3);
    assert!(fake.0.max_in_flight.load(Ordering::SeqCst) >= 2);
}

#[test]
fn requests_per_minute_are_respected_on_the_virtual_clock() {
    let fake = Fake::new();
    let mut block = transcripts(1);
    block.rate.requests_per_minute = 2;
    block.rate.tokens_per_minute = 100_000_000;
    let harness = Harness::new();
    let outcome = harness.simple(&block, &items(5), &fake);
    assert_eq!(outcome.rows.len(), 5);
    // Two at once, then one every thirty seconds: the fifth call is at 90 seconds.
    assert_eq!(harness.clock.now(), Duration::from_secs(90));
}

#[test]
fn tokens_per_minute_are_respected_on_the_virtual_clock() {
    let fake = Fake::new();
    let mut block = transcripts(1);
    block.rate.requests_per_minute = 100_000;
    // A call reserves its input and `max_output_tokens_per_item` (1000 here), which is more than
    // the bucket holds: each call takes the whole minute's budget, and the 100 tokens it used over
    // what it was charged are waited off as well (66 seconds a call).
    block.rate.tokens_per_minute = 1000;
    block.budget.as_mut().unwrap().max_output_tokens_per_item = Some(1000);
    let harness = Harness::new();
    let outcome = harness.simple(&block, &items(4), &fake);
    assert_eq!(outcome.rows.len(), 4);
    let waited = harness.clock.now();
    assert!(
        waited >= Duration::from_secs(3 * 60) && waited <= Duration::from_secs(3 * 70),
        "{waited:?}"
    );
}

/// A stage with a total of `max_tokens`, one call reserved at about 2250 tokens (1000 of input and
/// 1000 of the most output, estimated; the fake model answers with 1100 tokens).
fn limited(max_tokens: u64) -> EnrichBlock {
    let mut block = transcripts(1);
    let budget = block.budget.as_mut().unwrap();
    budget.max_tokens = Some(max_tokens);
    budget.max_output_tokens_per_item = Some(1000);
    block
}

#[test]
fn the_connection_limit_stops_the_run_before_the_call_that_would_pass_it() {
    let fake = Fake::new();
    let block = limited(4500);
    let harness = Harness::new();
    let outcome = harness.simple(&block, &items(5), &fake);
    assert_eq!(fake.call_count(), 2, "the third call would pass the limit");
    let Some(StopReason::TokenLimit(reached)) = &outcome.stop else {
        panic!("{:?}", outcome.stop);
    };
    assert_eq!(reached.level, Level::Connection);
    assert_eq!(reached.key, "enrich.budget.max_tokens");
    assert_eq!(reached.pointer, "/enrich/budget/max_tokens");
    assert_eq!(reached.limit, 4500);
    assert_eq!(
        reached.used,
        2 * fake::INPUT_TOKENS + 2 * fake::OUTPUT_TOKENS
    );
    assert!(
        reached.needed > 1000,
        "the refused call is named by what it may cost"
    );
    assert_eq!(outcome.rows.len(), 2);
    assert_eq!(
        outcome.stop.as_ref().and_then(StopReason::diagnostic_code),
        Some("ENR-TOKEN-LIMIT-REACHED")
    );
    // What was paid is in the cache, so the next run converges.
    assert_eq!(harness.cache.len(), 2);
}

#[test]
fn a_stage_pointer_gives_the_key_a_stage_id() {
    // The key a refusal names follows the pointer of the stage, so a stage id moves it with no
    // other change.
    let fake = Fake::new();
    let block = limited(100);
    let mut options = RunOptions::new("tickets-raw-enrich", ENRICHED_AT);
    options.limit_pointer = "/enrich/tickets-raw-enrich".to_owned();
    let outcome = Harness::new().run(&block, options, &items(1), &fake, &mut |_| Ok(()));
    let Some(StopReason::TokenLimit(reached)) = &outcome.stop else {
        panic!("{:?}", outcome.stop);
    };
    assert_eq!(reached.key, "enrich.tickets-raw-enrich.budget.max_tokens");
    assert_eq!(
        reached.pointer,
        "/enrich/tickets-raw-enrich/budget/max_tokens"
    );
    assert_eq!(fake.call_count(), 0, "no call is made over the limit");
}

#[test]
fn the_limit_counts_what_earlier_attempts_of_the_period_paid() {
    let fake = Fake::new();
    let block = limited(10_000);
    let mut options = RunOptions::new("herbarium-memos-enriched", ENRICHED_AT);
    options.period_tokens = 9_000;
    let harness = Harness::new();
    let outcome = harness.run(&block, options, &items(1), &fake, &mut |_| Ok(()));
    let Some(StopReason::TokenLimit(reached)) = &outcome.stop else {
        panic!("{:?}", outcome.stop);
    };
    assert_eq!((reached.used, reached.limit), (9_000, 10_000));
    assert_eq!(reached.remaining(), 1_000);
    assert_eq!(fake.call_count(), 0);
}

#[test]
fn a_cache_hit_is_free_under_the_limit() {
    // A cached result consumes no tokens against the stage's total, even when the
    // period has nothing left.
    let fake = Fake::new();
    let harness = Harness::new();
    harness.simple(&transcripts(1), &items(3), &fake);
    let block = limited(1);
    let mut options = RunOptions::new("herbarium-memos-enriched", ENRICHED_AT);
    options.period_tokens = 1;
    let outcome = harness.run(&block, options, &items(3), &fake, &mut |_| Ok(()));
    assert_eq!(outcome.stop, None);
    assert_eq!(outcome.stats.cache_hits, 3);
    assert_eq!(outcome.stats.input_tokens + outcome.stats.output_tokens, 0);
    assert_eq!(fake.call_count(), 3, "no call was repeated");
}

#[test]
fn a_window_larger_than_one_periods_limit_completes_over_several_periods() {
    // Each period pays up to its limit and stops; what it paid is cached and is counted
    // in its own period only; the run that finds everything answered completes the window.
    let fake = Fake::new();
    let harness = Harness::new();
    let block = limited(4500);
    let mut paid_in_period = Vec::new();
    let mut periods = 0;
    loop {
        periods += 1;
        let before = fake.call_count();
        // A new period starts with nothing paid: `period_tokens` is what that period's records say.
        let outcome = harness.simple(&block, &items(5), &fake);
        let made = fake.call_count() - before;
        paid_in_period.push(outcome.stats.input_tokens + outcome.stats.output_tokens);
        assert!(
            paid_in_period.last().copied().unwrap() <= 4500,
            "period {periods} passed its limit"
        );
        if outcome.stop.is_none() {
            assert_eq!(outcome.rows.len(), 5);
            break;
        }
        assert!(matches!(outcome.stop, Some(StopReason::TokenLimit(_))));
        assert!(outcome.rows.len() < 5, "a stopped run is a partial window");
        assert!(made > 0 && periods < 10, "the periods do not converge");
    }
    assert_eq!(periods, 3, "5 calls at 2 a period take 3 periods");
    assert_eq!(fake.call_count(), 5, "no item was paid twice");
}

#[test]
fn the_breaker_trips_after_n_consecutive_failures() {
    let fake = Fake::scripted(|_, _| Some(Err(error(ModelErrorKind::Unavailable))));
    let mut block = transcripts(1);
    block.rate.max_attempts = 4;
    let mut options = RunOptions::new("c", ENRICHED_AT);
    options.breaker_threshold = 5;
    let harness = Harness::new();
    let outcome = harness.run(&block, options, &items(10), &fake, &mut |_| Ok(()));
    assert_eq!(outcome.stop, Some(StopReason::CircuitOpen));
    assert_eq!(
        fake.call_count(),
        5,
        "the run went on after the breaker opened"
    );
    // The first item used its four attempts and is a retryable failure; the second item's first
    // attempt was the fifth failure.
    assert_eq!(outcome.rows.len(), 1);
}

#[test]
fn a_success_resets_the_failure_count() {
    let fake = Fake::scripted(|_, index| {
        (index % 3 != 2).then(|| Err(error(ModelErrorKind::Unavailable)))
    });
    let mut block = transcripts(1);
    block.rate.max_attempts = 4;
    let mut options = RunOptions::new("c", ENRICHED_AT);
    options.breaker_threshold = 3;
    let harness = Harness::new();
    let outcome = harness.run(&block, options, &items(4), &fake, &mut |_| Ok(()));
    assert_eq!(outcome.stop, None);
    assert_eq!(outcome.rows.len(), 4);
}

#[test]
fn an_item_error_from_a_healthy_provider_resets_the_failure_count() {
    // Two 503s, a 400 (the provider answered), two more 503s: never three in a row.
    let fake = Fake::scripted(|_, index| match index {
        0 | 1 | 3 | 4 => Some(Err(error(ModelErrorKind::Unavailable))),
        2 => Some(Err(error(ModelErrorKind::Permanent))),
        _ => None,
    });
    let mut block = transcripts(1);
    block.rate.max_attempts = 9;
    let mut options = RunOptions::new("c", ENRICHED_AT);
    options.breaker_threshold = 3;
    let harness = Harness::new();
    let outcome = harness.run(&block, options, &items(3), &fake, &mut |_| Ok(()));
    assert_eq!(outcome.stop, None);
}

#[test]
fn cancellation_stops_claiming_and_the_in_flight_result_is_still_cached() {
    let harness = Harness::new();
    let fake = Fake::scripted({
        let cancel = harness.cancel.clone();
        move |_, _| {
            cancel.store(true, Ordering::SeqCst);
            None
        }
    });
    let outcome = harness.simple(&transcripts(1), &items(5), &fake);
    assert_eq!(outcome.stop, Some(StopReason::Cancelled));
    assert_eq!(
        fake.call_count(),
        1,
        "the run claimed work after it was cancelled"
    );
    assert_eq!(harness.cache.len(), 1, "the in-flight result was lost");
    assert_eq!(
        outcome.rows.len(),
        1,
        "the item whose call finished has its row"
    );
}

#[test]
fn a_cancelled_item_that_was_half_done_keeps_its_cached_result_and_has_no_row() {
    let harness = Harness::new();
    let fake = Fake::scripted({
        let cancel = harness.cancel.clone();
        move |request, _| {
            if request.operation == "transcript" {
                cancel.store(true, Ordering::SeqCst);
            }
            None
        }
    });
    let block = fake::only_operations(&["transcript", "summary"]);
    let mut block = block;
    block.rate.max_concurrency = 1;
    let outcome = harness.simple(&block, &items(3), &fake);
    assert_eq!(outcome.stop, Some(StopReason::Cancelled));
    assert_eq!(fake.call_count(), 1);
    assert_eq!(harness.cache.len(), 1);
    assert!(outcome.rows.is_empty());
    // Resumed, the run pays for what is missing and nothing else.
    harness.cancel.store(false, Ordering::SeqCst);
    let fake_again = Fake::new();
    let outcome = harness.simple(&block, &items(3), &fake_again);
    assert_eq!(outcome.stop, None);
    assert_eq!(outcome.rows.len(), 3);
    assert_eq!(outcome.stats.cache_hits, 1);
    assert_eq!(fake_again.call_count(), 5);
}

#[test]
fn a_cancel_flag_set_after_all_work_was_claimed_is_not_a_cancellation() {
    let harness = Harness::new();
    let outcome = harness.simple(&transcripts(1), &items(2), &Fake::new());
    harness.cancel.store(true, Ordering::SeqCst);
    assert_eq!(outcome.stop, None);
}

#[test]
fn the_checkpoint_runs_after_each_item_with_the_progress() {
    let fake = Fake::new();
    let harness = Harness::new();
    let mut seen: Vec<Checkpoint> = Vec::new();
    let outcome = harness.run(
        &transcripts(1),
        RunOptions::new("c", ENRICHED_AT),
        &items(3),
        &fake,
        &mut |checkpoint| {
            seen.push(*checkpoint);
            Ok(())
        },
    );
    assert_eq!(outcome.rows.len(), 3);
    assert_eq!(seen.len(), 3);
    for (index, checkpoint) in seen.iter().enumerate() {
        assert_eq!(checkpoint.items_done, index as u64 + 1);
        assert_eq!(checkpoint.items_total, 3);
        assert_eq!(checkpoint.provider_calls, index as u64 + 1);
    }
    assert!(seen[2].cost_usd > seen[0].cost_usd);
}

#[test]
fn a_failing_checkpoint_stops_the_run() {
    let fake = Fake::new();
    let harness = Harness::new();
    let outcome = harness.run(
        &transcripts(1),
        RunOptions::new("c", ENRICHED_AT),
        &items(5),
        &fake,
        &mut |checkpoint| {
            if checkpoint.items_done == 2 {
                Err("the lease is lost".to_owned())
            } else {
                Ok(())
            }
        },
    );
    assert_eq!(
        outcome.stop,
        Some(StopReason::Checkpoint("the lease is lost".to_owned()))
    );
    assert_eq!(outcome.rows.len(), 2);
    assert_eq!(fake.call_count(), 2);
}

#[test]
fn workers_each_get_their_own_model() {
    let made = std::sync::atomic::AtomicUsize::new(0);
    let fake = Fake::new();
    let block = transcripts(3);
    let executor = Executor::new(
        &block,
        "memo_enrichment",
        fake::plans(&block),
        RunOptions::new("c", ENRICHED_AT),
    )
    .unwrap();
    let make = || {
        made.fetch_add(1, Ordering::SeqCst);
        fake.model()
    };
    let cache = MemoryCache::new();
    let clock = VirtualClock::new();
    let cancel = AtomicBool::new(false);
    let ctx = RunContext {
        make_model: &make,
        cache: &cache,
        clock: &clock,
        spend: None,
        cancel: &cancel,
    };
    executor.run(&items(6), &ctx, &mut |_| Ok(()));
    assert_eq!(made.load(Ordering::SeqCst), 3);
}

#[test]
fn the_run_cap_stops_the_run_before_the_call_that_would_pass_it() {
    let fake = Fake::new();
    let mut block = transcripts(1);
    block.limits = Some(LimitsConfig {
        max_calls_per_run: Some(2),
        ..LimitsConfig::default()
    });
    let harness = Harness::new();
    let outcome = harness.simple(&block, &items(5), &fake);
    assert_eq!(fake.call_count(), 2, "the third call would pass the cap");
    assert_eq!(outcome.stop, Some(StopReason::CallsExhausted(2)));
    assert_eq!(
        outcome.stop.as_ref().and_then(StopReason::diagnostic_code),
        Some("ENR-BUDGET-EXHAUSTED")
    );
    // The paid results are cached: the next run makes only the calls that are missing.
    assert_eq!(harness.cache.len(), 2);
}

#[test]
fn a_run_cap_counts_model_calls_and_a_cache_hit_is_free_under_it() {
    let fake = Fake::new();
    let block = transcripts(1);
    let harness = Harness::new();
    harness.simple(&block, &items(3), &fake);
    let mut capped = transcripts(1);
    capped.limits = Some(LimitsConfig {
        max_calls_per_run: Some(1),
        ..LimitsConfig::default()
    });
    let outcome = harness.simple(&capped, &items(3), &fake);
    assert_eq!(outcome.stop, None, "three cache hits pass a cap of one");
    assert_eq!(outcome.stats.cache_hits, 3);
    assert_eq!(fake.call_count(), 3);
}

#[test]
fn each_run_under_a_run_cap_makes_at_most_the_cap_and_the_last_one_finishes() {
    let fake = Fake::new();
    let mut block = transcripts(1);
    block.limits = Some(LimitsConfig {
        max_calls_per_run: Some(2),
        ..LimitsConfig::default()
    });
    let harness = Harness::new();
    let mut before = 0;
    let mut runs = 0;
    loop {
        runs += 1;
        let outcome = harness.simple(&block, &items(5), &fake);
        let made = fake.call_count();
        assert!(
            made - before <= 2,
            "run {runs} made {} calls",
            made - before
        );
        before = made;
        if outcome.stop.is_none() {
            assert_eq!(outcome.rows.len(), 5);
            break;
        }
        assert!(runs < 10, "the runs do not converge");
    }
    assert_eq!(runs, 3, "5 calls at 2 a run take 3 runs");
    assert_eq!(fake.call_count(), 5, "no item was paid twice");
}
