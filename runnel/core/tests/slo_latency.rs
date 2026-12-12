//! Offline evaluation of synthetic event-to-commit latencies in milliseconds.

/// Nearest-rank percentile over a nonempty sample, with percentile in 1..=100.
fn percentile_ms(samples: &[u64], percentile: usize) -> u64 {
    assert!(!samples.is_empty());
    assert!((1..=100).contains(&percentile));
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = (sorted.len() * percentile).div_ceil(100);
    sorted[rank - 1]
}

fn meets_slo(samples: &[u64], thresholds: &[(usize, u64)]) -> bool {
    !samples.is_empty()
        && thresholds
            .iter()
            .all(|&(percentile, limit_ms)| percentile_ms(samples, percentile) <= limit_ms)
}

#[test]
fn calculates_p50_p95_and_p99_from_unsorted_latencies() {
    let samples: Vec<_> = (1..=101).rev().collect();
    assert_eq!(percentile_ms(&samples, 50), 51);
    assert_eq!(percentile_ms(&samples, 95), 96);
    assert_eq!(percentile_ms(&samples, 99), 100);
    assert_eq!(percentile_ms(&[17], 99), 17);
}

#[test]
fn slo_passes_at_threshold_and_breaches_if_any_percentile_exceeds_it() {
    let thresholds = [(50, 10), (95, 20), (99, 30)];
    let mut samples = [10; 100];
    samples[94..98].fill(20);
    samples[98..].fill(30);
    assert!(meets_slo(&samples, &thresholds));

    for (index, latency_ms) in [(49, 11), (94, 21), (98, 31)] {
        let mut breached = samples;
        // Raise enough samples to move the target rank after sorting.
        for sample in &mut breached[index..] {
            *sample = (*sample).max(latency_ms);
        }
        assert!(!meets_slo(&breached, &thresholds), "rank {}", index + 1);
    }
    assert!(!meets_slo(&[], &thresholds));
}
