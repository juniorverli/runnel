//! The memory-envelope options shared across the workspace CLIs.
//!
//! Every figure is an estimate of retained heap (see `runnel_core::execution::ResourceLimits`),
//! never process memory. An unset option keeps the core default.
use runnel_core::execution::{
    DEFAULT_PARENT_CACHE_BYTES, ExecutionError, ExecutionPlan, InstanceLimits, ResourceLimits,
};

/// Names the memory of the instance the process runs in, in decimal bytes. A service sets it
/// for each `runnel run` child to that child's share.
const INSTANCE_MEMORY_ENV: &str = runnel_core::product::env::INSTANCE_MEMORY_BYTES;

/// The cgroup files that name the instance memory, in the order they are read: v2, then v1.
#[cfg(target_os = "linux")]
const CGROUP_V2_MEMORY_MAX: &str = "/sys/fs/cgroup/memory.max";
#[cfg(target_os = "linux")]
const CGROUP_V1_MEMORY_LIMIT: &str = "/sys/fs/cgroup/memory/memory.limit_in_bytes";
#[cfg(target_os = "linux")]
const HOST_MEMORY_FILE: &str = "/proc/meminfo";

/// The smallest and largest instance memory a limit may name (64 MiB to 1 TiB).
const MIN_INSTANCE_BYTES: u64 = 64 * runnel_core::execution::MIB;
const MAX_INSTANCE_BYTES: u64 = 1024 * runnel_core::execution::MIB * 1024;

/// The memory and CPUs of the instance this process runs in, or `None` when no limit is known.
/// A usable environment override takes precedence over Linux cgroup discovery.
pub fn instance_limits() -> Option<InstanceLimits> {
    let memory_bytes = std::env::var(INSTANCE_MEMORY_ENV)
        .ok()
        .and_then(|text| parse_environment_memory(&text))
        .or_else(cgroup_memory_limit)?;
    let cpus = std::thread::available_parallelism().map_or(1, |cpus| cpus.get() as u32);
    Some(InstanceLimits { memory_bytes, cpus })
}

#[cfg(target_os = "linux")]
fn cgroup_memory_limit() -> Option<u64> {
    let host = std::fs::read_to_string(HOST_MEMORY_FILE)
        .ok()
        .and_then(|text| parse_mem_total(&text));
    [CGROUP_V2_MEMORY_MAX, CGROUP_V1_MEMORY_LIMIT]
        .into_iter()
        .find_map(|path| parse_cgroup_limit(&std::fs::read_to_string(path).ok()?, host))
}

#[cfg(not(target_os = "linux"))]
fn cgroup_memory_limit() -> Option<u64> {
    None
}

/// The instance memory the environment names, when it is a usable size (64 MiB to 1 TiB).
fn parse_environment_memory(text: &str) -> Option<u64> {
    let bytes: u64 = text.trim().parse().ok()?;
    (MIN_INSTANCE_BYTES..=MAX_INSTANCE_BYTES)
        .contains(&bytes)
        .then_some(bytes)
}

/// The limit a cgroup file states. `max`, an empty or unparsable file, a value under 64 MiB, and
/// a value at or above the host's memory mean no limit. Without a readable host, a value above
/// 1 TiB is the cgroup v1 figure for an unlimited controller and means none too.
#[cfg(any(target_os = "linux", test))]
fn parse_cgroup_limit(text: &str, host_memory_bytes: Option<u64>) -> Option<u64> {
    let bytes: u64 = text.trim().parse().ok()?;
    let ceiling = host_memory_bytes.unwrap_or(MAX_INSTANCE_BYTES);
    (MIN_INSTANCE_BYTES..=MAX_INSTANCE_BYTES)
        .contains(&bytes)
        .then_some(bytes)
        .filter(|bytes| *bytes < ceiling)
}

/// `MemTotal` of `/proc/meminfo`, in bytes.
#[cfg(any(target_os = "linux", test))]
fn parse_mem_total(text: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let kib: u64 = line
            .strip_prefix("MemTotal:")?
            .trim()
            .strip_suffix("kB")?
            .trim()
            .parse()
            .ok()?;
        Some(kib * 1024)
    })
}

/// The environment that gives a `runnel run` child its share of the instance memory. Empty when
/// no instance limit is known.
pub fn child_environment(runs: u32) -> Vec<(String, String)> {
    child_environment_with(instance_limits(), runs)
}

fn child_environment_with(instance: Option<InstanceLimits>, runs: u32) -> Vec<(String, String)> {
    instance.map_or_else(Vec::new, |limits| {
        vec![(
            INSTANCE_MEMORY_ENV.to_owned(),
            limits.share(runs).memory_bytes.to_string(),
        )]
    })
}

/// The memory budget of a transform stage: a quarter of the instance memory for each of the
/// buffered origin rows, one query's working memory and the buffered outputs, which are never all at
/// their limit together. Without a known instance limit the stage keeps 1 GiB for each.
pub fn transform_memory_bytes() -> u64 {
    transform_memory_bytes_with(instance_limits())
}

/// `transform_memory_bytes` for an instance given by the caller.
fn transform_memory_bytes_with(instance: Option<InstanceLimits>) -> u64 {
    instance.map_or(1 << 30, |limits| limits.memory_bytes / 4)
}

/// The dedup buffer for the instance and actual run budget, or `None` when no instance limit
/// is known, so the caller uses the budget-sized writer default.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
pub fn dedup_buffer_limit(run_memory_bytes: usize) -> Option<usize> {
    dedup_buffer_limit_with(instance_limits(), run_memory_bytes)
}

/// `dedup_buffer_limit` for an instance given by the caller, so the derivation is testable without a
/// host.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
fn dedup_buffer_limit_with(
    instance: Option<InstanceLimits>,
    run_memory_bytes: usize,
) -> Option<usize> {
    instance.map(|limits| {
        runnel_core::execution::ResourceProfile::for_instance(limits)
            .dedup_buffer_for_run_budget(run_memory_bytes)
    })
}

/// Names the local directory the deduplicating modes spill their merge to, and a derived run its
/// rows. Unset or empty leaves the system's temporary directory ([`default_dedup_spill`]). A
/// runtime setting: never part of a document or of an output's identity.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
const DEDUP_SPILL_DIR_ENV: &str = runnel_core::product::env::DEDUP_SPILL_DIR;
/// The most bytes one run's spill files may hold at once, in decimal bytes.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
const DEDUP_SPILL_MAX_BYTES_ENV: &str = runnel_core::product::env::DEDUP_SPILL_MAX_BYTES;

/// The dedup spill the environment names, or `None` when it names none.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
pub fn dedup_spill() -> Option<runnel_formats::DedupSpill> {
    dedup_spill_with(
        std::env::var_os(DEDUP_SPILL_DIR_ENV),
        std::env::var_os(DEDUP_SPILL_MAX_BYTES_ENV),
        instance_limits(),
    )
}

/// The dedup spill of a run whose environment names no directory: the system's temporary
/// directory, with the default cap. `None` when that directory cannot be written, and the merge
/// then stays in memory.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
pub fn default_dedup_spill() -> Option<runnel_formats::DedupSpill> {
    default_dedup_spill_with(
        std::env::temp_dir(),
        std::env::var_os(DEDUP_SPILL_MAX_BYTES_ENV),
        instance_limits(),
    )
}

/// `default_dedup_spill` for values given by the caller. The directory is used only when it is
/// absolute, exists and takes a new file.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
fn default_dedup_spill_with(
    dir: std::path::PathBuf,
    max_bytes: Option<std::ffi::OsString>,
    instance: Option<InstanceLimits>,
) -> Option<runnel_formats::DedupSpill> {
    if !dir.is_absolute() || !std::fs::metadata(&dir).is_ok_and(|found| found.is_dir()) {
        return None;
    }
    // One name for each probe, so that two runs of one process do not refuse each other.
    static PROBES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let probe = dir.join(format!(
        "runnel-spill-probe-{}-{}",
        std::process::id(),
        PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir(&probe).ok()?;
    let _ = std::fs::remove_dir(&probe);
    dedup_spill_with(Some(dir.into_os_string()), max_bytes, instance)
}

/// The spill cap when none is set: a quarter of the instance memory when it is known (the spill
/// directory may be backed by that memory, as Cloud Run's is, so a cap past what the instance can
/// hold ends in a kill instead of `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED`), at most the 1 GiB default.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
fn default_spill_cap(instance: Option<InstanceLimits>) -> u64 {
    instance.map_or(runnel_formats::DedupSpill::DEFAULT_MAX_BYTES, |limits| {
        (limits.memory_bytes / 4).min(runnel_formats::DedupSpill::DEFAULT_MAX_BYTES)
    })
}

/// `dedup_spill` for values given by the caller. An unset or empty cap is the default (see
/// [`default_spill_cap`]); a cap that is not a positive integer becomes 0, which the sink refuses as
/// unusable when the run starts.
#[cfg(any(feature = "gcs", feature = "localfs", feature = "object"))]
fn dedup_spill_with(
    dir: Option<std::ffi::OsString>,
    max_bytes: Option<std::ffi::OsString>,
    instance: Option<InstanceLimits>,
) -> Option<runnel_formats::DedupSpill> {
    let dir = dir.filter(|dir| !dir.is_empty())?;
    let max_bytes = match max_bytes.as_ref().map(|text| text.to_string_lossy()) {
        None => default_spill_cap(instance),
        Some(text) if text.trim().is_empty() => default_spill_cap(instance),
        Some(text) => text.trim().parse().unwrap_or(0),
    };
    Some(runnel_formats::DedupSpill {
        dir: dir.into(),
        max_bytes,
    })
}

/// The four batching resource flags removed in favour of the Pipeline's `resources` block,
/// paired with the Pipeline key that replaces each flag.
pub const REMOVED_RESOURCE_FLAGS: &[(&str, &str)] = &[
    ("--batch-records", "resources.batch_records"),
    ("--batch-bytes", "resources.batch_bytes"),
    ("--record-bytes", "resources.record_bytes"),
    ("--parent-cache-bytes", "resources.parent_cache_bytes"),
];

#[derive(clap::Args, Clone, Default)]
pub struct ResourceArgs {
    /// Estimated heap one run may retain at once, in bytes [default a quarter of the instance
    /// memory, 72 to 256 MiB; 256 MiB when no instance limit is known; at most 64 GiB].
    /// It must be at least 8 times the batch and record sizes together (72 MiB with their
    /// defaults). It is not process memory: leave room for the allocator, TLS and destination
    /// engines. When one process runs several runs at once, this budget is divided among them.
    #[arg(long)]
    memory_limit_bytes: Option<usize>,
    /// Most records in a batch handed to the destination (from Pipeline `resources.batch_records`).
    #[arg(skip)]
    batch_records: Option<usize>,
    /// Estimated bytes at which a batch is handed on (from Pipeline `resources.batch_bytes`).
    #[arg(skip)]
    batch_bytes: Option<usize>,
    /// Most estimated bytes one record may retain (from Pipeline `resources.record_bytes`).
    #[arg(skip)]
    record_bytes: Option<usize>,
    /// Most estimated heap bytes the parent-stream rows a run holds at once may take
    /// (from Pipeline `resources.parent_cache_bytes`).
    #[arg(skip)]
    parent_cache_bytes: Option<usize>,
}

impl ResourceArgs {
    /// Read the Pipeline's validated batching `resources` (`batch_records`, `batch_bytes`,
    /// `record_bytes`, `parent_cache_bytes`). `memory_limit_bytes` is a process flag only and is
    /// never read from the Pipeline.
    pub fn with_pipeline_defaults(mut self, pipeline: &serde_json::Value) -> Self {
        let read = |name: &str| {
            pipeline
                .get("resources")?
                .get(name)?
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
        };
        self.batch_records = read("batch_records");
        self.batch_bytes = read("batch_bytes");
        self.record_bytes = read("record_bytes");
        self.parent_cache_bytes = read("parent_cache_bytes");
        self
    }
    /// The limits these options select for one of `runs` runs sharing the process: the core
    /// default for what is unset, the memory split evenly. Refused when no run could use them.
    fn limits(&self, runs: u32) -> Result<ResourceLimits, ExecutionError> {
        self.limits_with(instance_limits(), runs)
    }

    /// `limits` for an instance given by the caller, so the derivation is testable without a host.
    fn limits_with(
        &self,
        instance: Option<InstanceLimits>,
        runs: u32,
    ) -> Result<ResourceLimits, ExecutionError> {
        let limits = self.resolved(instance, runs);
        limits.validate()?;
        Ok(limits)
    }

    /// The limits the options select, before they are checked.
    fn resolved(&self, instance: Option<InstanceLimits>, runs: u32) -> ResourceLimits {
        let default = instance.map_or_else(ResourceLimits::default, |limits| {
            ResourceLimits::for_instance(limits.share(runs))
        });
        let memory_bytes = self
            .memory_limit_bytes
            .map_or(default.memory_bytes, |total| total / runs as usize);
        ResourceLimits {
            memory_bytes,
            batch_records: self.batch_records.unwrap_or(default.batch_records),
            batch_bytes: self.batch_bytes.unwrap_or(default.batch_bytes),
            record_bytes: self.record_bytes.unwrap_or(default.record_bytes),
            parent_cache_bytes: self
                .parent_cache_bytes
                .map_or(DEFAULT_PARENT_CACHE_BYTES.min(memory_bytes), |total| {
                    total / runs as usize
                }),
        }
    }

    /// The sentence that names the setting to change when these options are refused for one of
    /// `runs` runs, `None` when they are usable.
    pub(crate) fn invalid_message(&self, runs: u32) -> Option<String> {
        self.invalid_message_with(instance_limits(), runs)
    }

    fn invalid_message_with(&self, instance: Option<InstanceLimits>, runs: u32) -> Option<String> {
        self.resolved(instance, runs)
            .invalid()
            .map(runnel_core::execution::InvalidResources::message)
    }

    /// The same options with the process's total run memory set to `bytes`, as a configuration
    /// file names it in place of `--memory-limit-bytes`.
    pub fn with_memory_limit_bytes(self, bytes: usize) -> Self {
        Self {
            memory_limit_bytes: Some(bytes),
            ..self
        }
    }

    /// Check the options for a process that runs `runs` of them at once.
    pub fn validate(&self, runs: u32) -> Result<(), ExecutionError> {
        self.limits(runs).map(|_| ())
    }

    /// Put the limits in force for `plan`, leaving it unchanged when they are refused.
    pub fn apply(&self, plan: &mut ExecutionPlan, runs: u32) -> Result<(), ExecutionError> {
        plan.set_resources(self.limits(runs)?)
    }

    /// The flags that give a `runnel run` or `runnel-transform run` child its share of a process running
    /// `runs` of them. Only `--memory-limit-bytes` is forwarded; batching resources come from the
    /// Pipeline document.
    pub fn child_args(&self, runs: u32) -> Vec<String> {
        let mut args = Vec::new();
        if let Some(total) = self.memory_limit_bytes {
            args.extend([
                "--memory-limit-bytes".into(),
                (total / runs as usize).to_string(),
            ]);
        }
        args
    }
}

/// The process's peak resident set in KiB, as the kernel counted it (`VmHWM`): the figure to
/// set beside the estimates above, never in place of them. Returns `None` outside Linux or when
/// the kernel status is unavailable.
pub fn peak_rss_kib() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        parse_peak_rss_kib(&std::fs::read_to_string("/proc/self/status").ok()?)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(any(target_os = "linux", test))]
fn parse_peak_rss_kib(status: &str) -> Option<u64> {
    status.lines().find_map(|line| {
        line.strip_prefix("VmHWM:")?
            .trim()
            .strip_suffix("kB")?
            .trim()
            .parse()
            .ok()
    })
}

#[cfg(test)]
#[path = "../tests/unit/resources/tests.rs"]
mod tests;
