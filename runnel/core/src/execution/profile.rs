//! Run defaults derived from the memory and CPUs of the instance a process runs in.
//!
//! Pure functions: the CLI reads the instance and passes it in, so nothing here does I/O.
//! Every figure is an estimate of retained heap (see [`ResourceLimits`]), never process memory,
//! and none of them is measured here: the hosted Linux gate is the measurement (see
//! `docs/operations/memory-sizing.md`).

use super::memory::{DEFAULT_MEMORY_BYTES, DEFAULT_PARENT_CACHE_BYTES, ResourceLimits};

/// One mebibyte in bytes.
pub const MIB: u64 = 1024 * 1024;

/// The memory and CPUs of an instance, or of one run's share of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstanceLimits {
    /// The memory the instance allows the process, in bytes.
    pub memory_bytes: u64,
    /// The CPUs the process may use, at least 1.
    pub cpus: u32,
}

impl InstanceLimits {
    /// The share one of `runs` runs sharing this instance gets: an even split of the memory,
    /// the same CPUs. `runs` of 0 counts as 1.
    pub fn share(self, runs: u32) -> Self {
        Self {
            memory_bytes: self.memory_bytes / u64::from(runs.max(1)),
            cpus: self.cpus,
        }
    }
}

/// The run budget floor, in MiB: the smallest budget `ResourceLimits::validate` accepts with the
/// default batch and record sizes, 8 x (1 MiB batch + 8 MiB record).
const RUN_FLOOR_MIB: u64 = 72;
/// The run budget ceiling, in MiB: today's default, so instances of 1 GiB and up keep it.
const RUN_CEILING_MIB: u64 = DEFAULT_MEMORY_BYTES as u64 / MIB;
/// The dedup buffer floor, in MiB: the smallest buffer that still admits a useful number of rows.
const DEDUP_FLOOR_MIB: u64 = 16;
/// The dedup buffer ceiling, in MiB: `MAX_BUFFER_LIMIT` of `runnel-formats`.
const DEDUP_CEILING_MIB: u64 = 256;
/// The defaults one instance selects, one field per consumer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceProfile {
    /// The [`ResourceLimits::memory_bytes`] default: the run budget.
    pub run_memory_bytes: usize,
    /// The instance-derived ceiling for the destination buffer of deduplicating modes.
    pub dedup_buffer_bytes: usize,
}

impl ResourceProfile {
    /// The dedup buffer for this instance and the actual run budget. Resource validation keeps
    /// the reader's head reserve to at most one quarter of the budget. Capping the instance
    /// ceiling at the remaining three quarters admits every validated batch and record size.
    pub fn dedup_buffer_for_run_budget(&self, run_memory_bytes: usize) -> usize {
        self.dedup_buffer_bytes
            .min(run_memory_bytes - run_memory_bytes / 4)
    }

    /// The profile of an instance with `limits`. The memory is taken in whole MiB, rounded down,
    /// and every figure is a multiple of 1 MiB.
    ///
    /// * Run budget: a quarter of the memory, between 72 MiB and 256 MiB. A quarter leaves the
    ///   rest of the instance to the process, the allocator, TLS and the destination engines. The
    ///   256 MiB ceiling is today's default. The 2026-10-29 cgroup measurements (local Docker, not
    ///   the hosted gate) reached 277.7 MiB with a 256 MiB budget and 42.0 MiB with 16 MiB, so the
    ///   peak fits about 26 MiB plus 0.98 times the budget: 128 MiB predicts about 151 MiB.
    /// * Dedup buffer: an eighth of the memory, between 16 MiB and 256 MiB. At 512 MiB that is
    ///   the 64 MiB the buffer always had (`DEFAULT_BUFFER_LIMIT`), and 256 MiB is its maximum.
    pub fn for_instance(limits: InstanceLimits) -> Self {
        let mib = limits.memory_bytes / MIB;
        Self {
            run_memory_bytes: mib_bytes((mib / 4).clamp(RUN_FLOOR_MIB, RUN_CEILING_MIB)) as usize,
            dedup_buffer_bytes: mib_bytes((mib / 8).clamp(DEDUP_FLOOR_MIB, DEDUP_CEILING_MIB))
                as usize,
        }
    }
}

fn mib_bytes(mib: u64) -> u64 {
    mib * MIB
}

impl ResourceLimits {
    /// The limits of a process on an instance with `limits`: the core defaults, except that the
    /// memory budget is the instance's run budget.
    pub fn for_instance(limits: InstanceLimits) -> Self {
        let memory_bytes = ResourceProfile::for_instance(limits).run_memory_bytes;
        Self {
            memory_bytes,
            parent_cache_bytes: DEFAULT_PARENT_CACHE_BYTES.min(memory_bytes),
            ..Self::default()
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/profile/tests.rs"]
mod tests;
