use super::*;

fn instance(mib: u64, cpus: u32) -> InstanceLimits {
    InstanceLimits {
        memory_bytes: mib * MIB,
        cpus,
    }
}

/// Instance MiB, CPUs, then the expected run budget and dedup buffer, in MiB.
#[test]
fn the_profile_table_gives_the_literal_defaults() {
    let rows: [(u64, u32, u64, u64); 15] = [
        (256, 1, 72, 32),
        (256, 2, 72, 32),
        (256, 4, 72, 32),
        (512, 1, 128, 64),
        (512, 2, 128, 64),
        (512, 4, 128, 64),
        (1024, 1, 256, 128),
        (1024, 2, 256, 128),
        (1024, 4, 256, 128),
        (2048, 1, 256, 256),
        (2048, 2, 256, 256),
        (2048, 4, 256, 256),
        (8192, 1, 256, 256),
        (8192, 2, 256, 256),
        (8192, 4, 256, 256),
    ];
    for (mib, cpus, run, dedup) in rows {
        let profile = ResourceProfile::for_instance(instance(mib, cpus));
        assert_eq!(
            profile,
            ResourceProfile {
                run_memory_bytes: (run * MIB) as usize,
                dedup_buffer_bytes: (dedup * MIB) as usize,
            },
            "instance {mib} MiB with {cpus} CPUs"
        );
    }
}

#[test]
fn every_instance_size_from_64_mib_to_64_gib_yields_a_valid_budget() {
    let mut mib = 64;
    while mib <= 64 * 1024 {
        for cpus in [1, 4] {
            ResourceLimits::for_instance(instance(mib, cpus))
                .validate()
                .unwrap_or_else(|error| panic!("{mib} MiB, {cpus} CPUs: {error:?}"));
        }
        mib += 7;
    }
    ResourceLimits::for_instance(instance(64 * 1024, 4))
        .validate()
        .unwrap();
}

#[test]
fn dedup_profiles_are_admitted_with_default_resources() {
    use crate::execution::MemoryBudget;
    let mut refused = Vec::new();
    for mib in [256, 512, 1024, 2048, 4096, 8192, 65536] {
        let instance = instance(mib, 2);
        let limits = ResourceLimits::for_instance(instance);
        let buffer = ResourceProfile::for_instance(instance)
            .dedup_buffer_for_run_budget(limits.memory_bytes);
        let head = 2 * (limits.batch_bytes + limits.record_bytes);
        let admitted = MemoryBudget::new(limits.memory_bytes)
            .try_acquire_leaving(buffer, head)
            .is_some();
        eprintln!(
            "{mib} MiB: budget={} MiB, dedup={} MiB, head={} MiB, admitted={admitted}",
            limits.memory_bytes / MIB as usize,
            buffer / MIB as usize,
            head / MIB as usize
        );
        if !admitted {
            refused.push(mib);
        }
    }
    assert!(refused.is_empty(), "refused instances: {refused:?}");
}

#[test]
fn the_run_budget_keeps_the_other_defaults() {
    let limits = ResourceLimits::for_instance(instance(512, 2));
    assert_eq!(limits.memory_bytes, 128 * MIB as usize);
    assert_eq!(
        ResourceLimits {
            memory_bytes: DEFAULT_MEMORY_BYTES,
            parent_cache_bytes: ResourceLimits::default().parent_cache_bytes,
            ..limits
        },
        ResourceLimits::default()
    );
}

#[test]
fn a_share_splits_the_memory_and_keeps_the_cpus() {
    assert_eq!(instance(512, 2).share(2), instance(256, 2));
    assert_eq!(instance(512, 2).share(0), instance(512, 2));
}
