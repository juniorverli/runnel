use super::*;
use clap::Parser;

#[derive(Parser)]
struct Probe {
    #[command(flatten)]
    resources: ResourceArgs,
}

fn parse(arguments: &[&str]) -> ResourceArgs {
    Probe::try_parse_from(std::iter::once("probe").chain(arguments.iter().copied()))
        .unwrap()
        .resources
}

const MIB: usize = 1024 * 1024;

const GIB: u64 = 1024 * 1024 * 1024;

fn instance(mib: u64) -> InstanceLimits {
    InstanceLimits {
        memory_bytes: mib * 1024 * 1024,
        cpus: 2,
    }
}

#[test]
fn unset_options_select_the_core_defaults() {
    // `limits` reads the host, so the default is checked for an instance that is not detected.
    let resources = parse(&[]);
    assert_eq!(
        resources.limits_with(None, 1).unwrap(),
        ResourceLimits::default()
    );
    assert!(resources.child_args(4).is_empty());
}

#[test]
fn a_detected_instance_sets_the_run_budget_and_an_explicit_option_wins() {
    let resources = parse(&[]);
    assert_eq!(
        resources.limits_with(Some(instance(512)), 1).unwrap(),
        ResourceLimits {
            memory_bytes: 128 * MIB,
            parent_cache_bytes: 128 * MIB,
            ..ResourceLimits::default()
        }
    );
    // Two runs on 512 MiB each get a 256 MiB share, whose run budget is the 72 MiB floor.
    assert_eq!(
        resources
            .limits_with(Some(instance(512)), 2)
            .unwrap()
            .memory_bytes,
        72 * MIB
    );
    let explicit = parse(&["--memory-limit-bytes", "134217728"]);
    assert_eq!(
        explicit
            .limits_with(Some(instance(1024)), 1)
            .unwrap()
            .memory_bytes,
        128 * MIB
    );
}

#[cfg(any(feature = "gcs", feature = "localfs"))]
#[test]
fn the_dedup_buffer_follows_the_instance_only_when_a_limit_is_detected() {
    // Without a detected instance the 64 MiB buffer default holds.
    assert_eq!(dedup_buffer_limit_with(None, 256 * MIB), None);
    assert_eq!(
        dedup_buffer_limit_with(Some(instance(512)), 128 * MIB),
        Some(64 * MIB)
    );
    assert_eq!(
        dedup_buffer_limit_with(Some(instance(1024)), 256 * MIB),
        Some(128 * MIB)
    );
    assert_eq!(
        dedup_buffer_limit_with(Some(instance(2048)), 256 * MIB),
        Some(192 * MIB)
    );
    assert_eq!(
        dedup_buffer_limit_with(Some(instance(2048)), 72 * MIB),
        Some(54 * MIB)
    );
}

#[cfg(any(feature = "gcs", feature = "localfs"))]
#[test]
fn the_dedup_spill_is_opt_in_with_a_default_cap() {
    use runnel_formats::DedupSpill;
    let os = |text: &str| Some(std::ffi::OsString::from(text));
    // Unset or empty: the in-memory merge, whatever the cap says.
    assert_eq!(dedup_spill_with(None, os("1024"), None), None);
    assert_eq!(dedup_spill_with(os(""), None, None), None);
    let spill = |max_bytes| {
        Some(DedupSpill {
            dir: "/mnt/spill".into(),
            max_bytes,
        })
    };
    assert_eq!(
        dedup_spill_with(os("/mnt/spill"), None, None),
        spill(DedupSpill::DEFAULT_MAX_BYTES)
    );
    assert_eq!(
        dedup_spill_with(os("/mnt/spill"), os(" "), None),
        spill(DedupSpill::DEFAULT_MAX_BYTES)
    );
    assert_eq!(
        dedup_spill_with(os("/mnt/spill"), os("4096"), None),
        spill(4096)
    );
    // A cap that is not a positive integer reaches the sink as 0, which it refuses.
    assert_eq!(
        dedup_spill_with(os("/mnt/spill"), os("4 GiB"), None),
        spill(0)
    );
    assert_eq!(dedup_spill_with(os("/mnt/spill"), os("-1"), None), spill(0));
}

/// A run whose environment names no spill directory spills under the system's temporary
/// directory, when that directory takes a new entry; otherwise the merge stays in memory.
#[cfg(any(feature = "gcs", feature = "localfs"))]
#[test]
fn the_default_spill_is_the_temporary_directory_when_it_can_be_written() {
    use runnel_formats::DedupSpill;
    let temp = std::env::temp_dir();
    assert_eq!(
        default_dedup_spill_with(temp.clone(), None, None),
        Some(DedupSpill {
            dir: temp.clone(),
            max_bytes: DedupSpill::DEFAULT_MAX_BYTES,
        })
    );
    // The cap follows the instance, and an explicit cap wins, as for a named directory.
    assert_eq!(
        default_dedup_spill_with(temp.clone(), None, Some(instance(512)))
            .map(|spill| spill.max_bytes),
        Some(128 * 1024 * 1024)
    );
    assert_eq!(
        default_dedup_spill_with(temp.clone(), Some("4096".into()), None)
            .map(|spill| spill.max_bytes),
        Some(4096)
    );
    // No directory, a relative one, or a file: no spill.
    assert_eq!(
        default_dedup_spill_with("/nonexistent/runnel-spill".into(), None, None),
        None
    );
    assert_eq!(
        default_dedup_spill_with("relative".into(), None, None),
        None
    );
    let file = temp.join(format!("runnel-spill-not-a-dir-{}", std::process::id()));
    std::fs::write(&file, b"").expect("file");
    assert_eq!(default_dedup_spill_with(file.clone(), None, None), None);
    let _ = std::fs::remove_file(file);
}

/// The spill directory may be backed by the instance's memory (Cloud Run's local filesystem is),
/// so a cap above what the instance can hold ends in a kill by the kernel, not in
/// `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED`. On the Linux gate at 512 MiB a 100,000-row merge held
/// 270 MiB of spill and peaked the cgroup at 433 MiB. The default cap is a quarter of the instance
/// memory when it is known, at most 1 GiB; a cap the operator sets is kept.
#[cfg(any(feature = "gcs", feature = "localfs"))]
#[test]
fn the_default_spill_cap_is_a_quarter_of_the_instance_and_an_explicit_cap_wins() {
    use runnel_formats::DedupSpill;
    let os = |text: &str| Some(std::ffi::OsString::from(text));
    let cap = |instance_mib, explicit: Option<&str>| {
        dedup_spill_with(
            os("/mnt/spill"),
            explicit.and_then(os),
            Some(instance(instance_mib)),
        )
        .map(|spill| spill.max_bytes)
    };
    let mib = 1024 * 1024;
    assert_eq!(cap(512, None), Some(128 * mib));
    assert_eq!(cap(1024, None), Some(256 * mib));
    // Never above the 1 GiB default, however large the instance.
    assert_eq!(cap(8192, None), Some(DedupSpill::DEFAULT_MAX_BYTES));
    // A disk-backed directory can hold more: the operator says so.
    assert_eq!(cap(512, Some("1073741824")), Some(1073741824));
}

#[test]
fn a_service_child_is_given_its_share_of_the_instance() {
    assert_eq!(
        child_environment_with(Some(instance(512)), 2),
        [(
            "RUNNEL_INSTANCE_MEMORY_BYTES".to_owned(),
            "268435456".to_owned()
        )]
    );
    assert!(child_environment_with(None, 2).is_empty());
}

#[test]
fn the_instance_override_is_decimal_bytes_from_64_mib_to_1_tib() {
    assert_eq!(parse_environment_memory("536870912\n"), Some(536_870_912));
    assert_eq!(parse_environment_memory("1048576"), None);
    assert_eq!(parse_environment_memory("2199023255552"), None);
    assert_eq!(parse_environment_memory("abc"), None);
    assert_eq!(parse_environment_memory(""), None);
}

#[test]
fn a_cgroup_limit_counts_only_when_it_is_a_real_limit() {
    let host = Some(16 * GIB);
    assert_eq!(parse_cgroup_limit("max\n", host), None);
    assert_eq!(parse_cgroup_limit("536870912\n", host), Some(536_870_912));
    assert_eq!(parse_cgroup_limit("536870912\n", None), Some(536_870_912));
    // At the host's memory: no limit below the machine.
    assert_eq!(parse_cgroup_limit("17179869184\n", host), None);
    // The cgroup v1 value for an unlimited controller, with and without a readable host.
    assert_eq!(parse_cgroup_limit("9223372036854771712\n", host), None);
    assert_eq!(parse_cgroup_limit("9223372036854771712\n", None), None);
    assert_eq!(parse_cgroup_limit("abc", host), None);
    assert_eq!(parse_cgroup_limit("", host), None);
}

#[test]
fn the_host_memory_is_the_mem_total_line_of_meminfo() {
    assert_eq!(
        parse_mem_total("MemTotal:       16384000 kB\nMemFree:  1 kB\n"),
        Some(16_384_000 * 1024)
    );
    assert_eq!(parse_mem_total("MemFree:  1 kB\n"), None);
}

#[test]
fn every_option_reaches_the_limits_it_names() {
    let config = serde_json::json!({"resources": {
        "batch_records": 500,
        "batch_bytes": 524288,
        "record_bytes": 4194304
    }});
    let resources = parse(&["--memory-limit-bytes", "268435456"]).with_connection_defaults(&config);
    assert_eq!(
        resources.limits(1).unwrap(),
        ResourceLimits {
            memory_bytes: 256 * MIB,
            batch_records: 500,
            batch_bytes: 512 * 1024,
            record_bytes: 4 * MIB,
            parent_cache_bytes: 256 * MIB,
        }
    );
}

#[test]
fn a_service_splits_the_process_memory_among_its_active_runs() {
    let config = serde_json::json!({"resources": {
        "batch_records": 250
    }});
    let resources = parse(&["--memory-limit-bytes", "536870912"]).with_connection_defaults(&config);
    assert_eq!(resources.limits(2).unwrap().memory_bytes, 256 * MIB);
    assert_eq!(
        resources.child_args(2),
        ["--memory-limit-bytes", "268435456"]
    );
}

#[test]
fn an_unusable_combination_is_refused_before_any_run_starts() {
    // Below the budget floor, and too small to hold a batch plus a record.
    assert!(
        parse(&["--memory-limit-bytes", "1048576"])
            .limits(1)
            .is_err()
    );
    assert!(
        parse(&["--memory-limit-bytes", "67108864"])
            .limits(1)
            .is_err()
    );
    // A share that is too small once divided among the runs.
    assert!(
        parse(&["--memory-limit-bytes", "268435456"])
            .validate(8)
            .is_err()
    );
    assert!(
        parse(&[])
            .with_connection_defaults(&serde_json::json!({"resources": {"batch_records": 0}}))
            .limits(1)
            .is_err()
    );
    assert!(
        parse(&[])
            .with_connection_defaults(&serde_json::json!({"resources": {"record_bytes": 0}}))
            .limits(1)
            .is_err()
    );
    assert!(
        parse(&["--memory-limit-bytes", "268435456"])
            .validate(2)
            .is_ok()
    );
}

#[test]
fn the_default_options_are_admitted_at_256_mib_and_an_oversized_record_limit_is_named() {
    let defaults = parse(&[]);
    let limits = defaults.limits_with(Some(instance(256)), 1).unwrap();
    assert_eq!(limits.memory_bytes, 72 * MIB);
    assert_eq!(defaults.invalid_message_with(Some(instance(256)), 1), None);
    // The record limit the default 72 MiB budget takes is 8 MiB; 16 MiB is refused, and the
    // sentence says which setting to lower and what the budget would have to be.
    let oversized_cfg = serde_json::json!({"resources": {"record_bytes": 16777216}});
    let oversized = parse(&[]).with_connection_defaults(&oversized_cfg);
    assert!(oversized.limits_with(Some(instance(256)), 1).is_err());
    let message = oversized
        .invalid_message_with(Some(instance(256)), 1)
        .unwrap();
    assert!(
        message.contains("lower resources.record_bytes to at most 8388608"),
        "{message}"
    );
    assert!(
        message.contains("raise --memory-limit-bytes to at least 142606336"),
        "{message}"
    );
    // The same record limit is usable once the memory is raised to what the sentence names.
    assert!(
        parse(&["--memory-limit-bytes", "142606336"])
            .with_connection_defaults(&oversized_cfg)
            .limits_with(Some(instance(256)), 1)
            .is_ok()
    );
    assert!(
        parse(&["--memory-limit-bytes", "1048576"])
            .invalid_message_with(None, 1)
            .unwrap()
            .contains("--memory-limit-bytes")
    );
}

#[test]
fn the_transform_stage_holds_a_quarter_of_the_instance_for_each_buffer() {
    assert_eq!(transform_memory_bytes_with(None), 1 << 30);
    assert_eq!(
        transform_memory_bytes_with(Some(instance(512))),
        128 * 1024 * 1024
    );
    assert_eq!(
        transform_memory_bytes_with(Some(instance(2048))),
        512 * 1024 * 1024
    );
}

#[test]
fn the_peak_resident_set_is_read_from_the_kernels_status_text() {
    let status = "Name:\trunnel\nVmPeak:\t  99999 kB\nVmHWM:\t  123456 kB\nVmRSS:\t  100 kB\n";
    assert_eq!(parse_peak_rss_kib(status), Some(123_456));
    assert_eq!(parse_peak_rss_kib("VmRSS:\t 5 kB\n"), None);
    assert_eq!(parse_peak_rss_kib("VmHWM:\t lots kB\n"), None);
    #[cfg(target_os = "linux")]
    assert!(peak_rss_kib().is_some_and(|kib| kib > 0));
}

#[cfg(not(target_os = "linux"))]
#[test]
fn linux_memory_probes_are_unavailable_on_other_platforms() {
    assert_eq!(cgroup_memory_limit(), None);
    assert_eq!(peak_rss_kib(), None);
}

#[test]
fn a_configured_memory_total_replaces_the_flag_and_is_split_among_the_runs() {
    let config = serde_json::json!({"resources": {"batch_records": 500}});
    let flagged = parse(&["--memory-limit-bytes", "134217728"]).with_connection_defaults(&config);
    let configured = flagged.with_memory_limit_bytes(1024 * MIB);
    let limits = configured.limits_with(Some(instance(4096)), 4).unwrap();
    assert_eq!(limits.memory_bytes, 256 * MIB);
    assert_eq!(limits.batch_records, 500);
    assert_eq!(
        configured.child_args(4),
        ["--memory-limit-bytes".to_owned(), (256 * MIB).to_string()]
    );
}

#[test]
fn parent_cache_setting_sets_the_bound_and_defaults_to_the_smaller_of_512_mib_and_the_budget() {
    // Unset: 512 MiB, or the run's budget when that is smaller. A 4 GiB instance's run budget is
    // capped at 256 MiB, so the cache is 256 MiB there.
    assert_eq!(
        parse(&[])
            .limits_with(Some(instance(4096)), 1)
            .unwrap()
            .parent_cache_bytes,
        256 * MIB
    );
    assert_eq!(
        parse(&[])
            .limits_with(Some(instance(512)), 1)
            .unwrap()
            .parent_cache_bytes,
        128 * MIB
    );
    // Set via Connection: the bound, shared among runs as the memory budget is.
    let set = parse(&["--memory-limit-bytes", "4294967296"]).with_connection_defaults(
        &serde_json::json!({"resources": {"parent_cache_bytes": 1073741824}}),
    );
    assert_eq!(set.limits(2).unwrap().parent_cache_bytes, 512 * MIB);
    assert_eq!(set.child_args(2), ["--memory-limit-bytes", "2147483648"]);
    // Refused when it is past the memory budget it must fit in.
    assert!(
        parse(&["--memory-limit-bytes", "1073741824"])
            .with_connection_defaults(
                &serde_json::json!({"resources": {"parent_cache_bytes": 2147483648_u64}})
            )
            .limits(1)
            .is_err()
    );
}

#[test]
fn connection_resources_set_batching_and_ignore_memory_limit_bytes() {
    let config = serde_json::json!({"resources": {
        "memory_limit_bytes": 134217728,
        "batch_records": 2000,
        "batch_bytes": 1048576,
        "record_bytes": 8388608,
        "parent_cache_bytes": 67108864
    }});
    let resources = parse(&[]).with_connection_defaults(&config);
    let actual = resources.limits_with(None, 1).unwrap();
    // memory_limit_bytes in the Connection is ignored; default 256 MiB applies.
    assert_eq!(actual.memory_bytes, 256 * MIB);
    assert_eq!(actual.batch_records, 2000);
    assert_eq!(actual.parent_cache_bytes, 64 * MIB);
    let shared = resources.limits_with(None, 2).unwrap();
    assert_eq!(shared.memory_bytes, 256 * MIB);
    assert_eq!(shared.parent_cache_bytes, 32 * MIB);
    let shared_flagged = parse(&["--memory-limit-bytes", "268435456"])
        .with_connection_defaults(&config)
        .limits_with(None, 2)
        .unwrap();
    assert_eq!(shared_flagged.memory_bytes, 128 * MIB);
    assert_eq!(shared_flagged.parent_cache_bytes, 32 * MIB);
}
