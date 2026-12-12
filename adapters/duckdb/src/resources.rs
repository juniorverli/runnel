//! Resource limits for the embedded DuckDB engine: validated offline, applied to the
//! connections the destination actually writes through.
//!
//! The engine's own defaults are 80% of the machine's RAM, one thread per core and spilling
//! under the database's directory, which leaves a small instance no room for the extractor.
//! Unset fields keep those defaults; set fields are enforced. The memory limit bounds only
//! the engine's buffer manager: allocations the engine makes outside it, and the extractor's
//! own pages, come on top (see [`Resources::memory_outside_engine_estimate`]).
use duckdb::{Config, Connection, Error};
use runnel_core::execution::{InstanceLimits, MIB};
use serde_json::{Map, Value};

use crate::sql_literal;

/// The engine allowance outside its buffer manager, in MiB: a fixed part plus a per-thread part.
const OUTSIDE_ENGINE_FIXED_MIB: i64 = OUTSIDE_ENGINE_FIXED_BYTES as i64 / MIB as i64;
const OUTSIDE_ENGINE_PER_THREAD_MIB: i64 = OUTSIDE_ENGINE_BYTES_PER_THREAD as i64 / MIB as i64;
/// The engine runs at most this many threads by default, and never fewer than one.
const MAX_DEFAULT_THREADS: u32 = 4;
/// A thread is shed while the memory limit at that thread count falls under this, in MiB.
const MIN_LIMIT_PER_THREAD_MIB: i64 = 64;
/// The engine's memory limit never falls under this, in MiB: the smallest its settings accept.
const FLOOR_MIB: i64 = 16;

const MIN_MEMORY_LIMIT_BYTES: u64 = 16 * 1024 * 1024;
const MAX_THREADS: u64 = 256;
const MIN_TEMP_DIRECTORY_BYTES: u64 = 1024 * 1024;

/// Memory the engine allocates beyond its buffer manager's limit, per thread: scratch for
/// vectors, hash tables of one pipeline and the appender's chunk. Measured loosely; an
/// allowance, not a bound.
const OUTSIDE_ENGINE_BYTES_PER_THREAD: u64 = 32 * 1024 * 1024;
/// The engine's own fixed allocations outside its buffer manager (catalog, parser, ART
/// indexes of the control tables).
const OUTSIDE_ENGINE_FIXED_BYTES: u64 = 64 * 1024 * 1024;

/// The settings parsed from a destination's `memory_limit_bytes`, `threads`,
/// `temp_directory` and `max_temp_directory_bytes` fields.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Resources {
    /// DuckDB's `memory_limit`, in bytes.
    pub memory_limit_bytes: Option<u64>,
    /// DuckDB's `threads`.
    pub threads: Option<u32>,
    /// DuckDB's `temp_directory`: where it spills what does not fit the memory limit.
    pub temp_directory: Option<String>,
    /// DuckDB's `max_temp_directory_size`, in bytes.
    pub max_temp_directory_bytes: Option<u64>,
}

/// The engine defaults an instance selects: its memory limit, thread count and temp cap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EngineDefaults {
    /// The engine's `memory_limit`, in bytes.
    pub memory_limit_bytes: u64,
    /// The engine's `threads`.
    pub threads: u32,
    /// The engine's `max_temp_directory_size`, in bytes.
    pub max_temp_bytes: u64,
}

impl EngineDefaults {
    /// The defaults of an instance with `limits`: a third of the memory is the engine's total;
    /// the memory limit is that third less the fixed and per-thread allowances outside the buffer
    /// manager, so the estimated total is at most the third. Threads start at the CPU count,
    /// clamped to 1 to 4, and drop one at a time while the limit would fall under 64 MiB. The
    /// limit never goes under 16 MiB. The temp cap is an eighth of the memory, at least 1 MiB.
    pub fn for_instance(limits: InstanceLimits) -> Self {
        let mib = limits.memory_bytes / MIB;
        let third = i64::try_from(mib / 3).unwrap_or(i64::MAX);
        let limit_at = |threads: u32| {
            third - OUTSIDE_ENGINE_FIXED_MIB - OUTSIDE_ENGINE_PER_THREAD_MIB * i64::from(threads)
        };
        let mut threads = limits.cpus.clamp(1, MAX_DEFAULT_THREADS);
        while threads > 1 && limit_at(threads) < MIN_LIMIT_PER_THREAD_MIB {
            threads -= 1;
        }
        let limit = limit_at(threads).max(FLOOR_MIB);
        Self {
            memory_limit_bytes: u64::try_from(limit).unwrap_or(u64::MAX).saturating_mul(MIB),
            threads,
            max_temp_bytes: (mib / 8).max(1).saturating_mul(MIB),
        }
    }
}

impl Resources {
    /// Whether any setting is set.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// The settings this destination runs under on an instance with `limits`: every field the
    /// document set is kept; every unset one takes the engine defaults (`temp_directory` stays
    /// unset, so spill goes beside the database). The result is runtime settings only; it is
    /// never written back into the destination document or its identity.
    pub fn with_instance_defaults(&self, limits: InstanceLimits) -> Self {
        let defaults = EngineDefaults::for_instance(limits);
        Self {
            memory_limit_bytes: self
                .memory_limit_bytes
                .or(Some(defaults.memory_limit_bytes)),
            threads: self.threads.or(Some(defaults.threads)),
            temp_directory: self.temp_directory.clone(),
            max_temp_directory_bytes: self
                .max_temp_directory_bytes
                .or(Some(defaults.max_temp_bytes)),
        }
    }

    /// Parse the resource fields of a destination object; `Err` carries the JSON pointer of
    /// the first invalid field.
    pub(crate) fn parse(object: &Map<String, Value>) -> Result<Self, String> {
        let integer = |field: &str, min: u64, max: u64| match object.get(field) {
            None => Ok(None),
            Some(value) => value
                .as_u64()
                .filter(|value| (min..=max).contains(value))
                .map(Some)
                .ok_or_else(|| format!("/{field}")),
        };
        let temp_directory = match object.get("temp_directory") {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|path| {
                        !path.trim().is_empty()
                            && path.len() <= 4096
                            && !path.contains('\0')
                            && !path.contains("://")
                            && !path.starts_with("file:")
                    })
                    .map(str::to_owned)
                    .ok_or_else(|| "/temp_directory".to_owned())?,
            ),
        };
        Ok(Self {
            memory_limit_bytes: integer("memory_limit_bytes", MIN_MEMORY_LIMIT_BYTES, u64::MAX)?,
            threads: integer("threads", 1, MAX_THREADS)?
                .map(|threads| u32::try_from(threads).expect("bounded by MAX_THREADS")),
            temp_directory,
            max_temp_directory_bytes: integer(
                "max_temp_directory_bytes",
                MIN_TEMP_DIRECTORY_BYTES,
                u64::MAX,
            )?,
        })
    }

    /// The settings as `(DuckDB option, value)` pairs, in the text DuckDB parses them from.
    fn settings(&self) -> Vec<(&'static str, String)> {
        let mut settings = Vec::new();
        if let Some(bytes) = self.memory_limit_bytes {
            settings.push(("memory_limit", format!("{bytes}B")));
        }
        if let Some(threads) = self.threads {
            settings.push(("threads", threads.to_string()));
        }
        if let Some(directory) = &self.temp_directory {
            settings.push(("temp_directory", directory.clone()));
        }
        if let Some(bytes) = self.max_temp_directory_bytes {
            settings.push(("max_temp_directory_size", format!("{bytes}B")));
        }
        settings
    }

    /// A connection configuration that opens with these settings in force, so nothing runs
    /// under the engine defaults first.
    pub(crate) fn connection_config(&self) -> Result<Config, Error> {
        self.settings()
            .into_iter()
            .try_fold(Config::default(), |config, (option, value)| {
                config.with(option, value)
            })
    }

    /// Put the settings in force on an open connection. Used for a connection the caller
    /// opened itself; idempotent for one opened with [`Self::connection_config`].
    pub fn apply(&self, connection: &Connection) -> Result<(), Error> {
        for (option, value) in self.settings() {
            connection.execute_batch(&format!("SET {option} = '{}';", sql_literal(&value)))?;
        }
        Ok(())
    }

    /// The memory the engine may use beyond `memory_limit_bytes`, as an allowance for the
    /// capacity planning of a process around it. `None` when no memory limit is set, because
    /// the engine's 80%-of-RAM default is then the real bound and no estimate is honest.
    pub fn memory_outside_engine_estimate(&self) -> Option<u64> {
        self.memory_limit_bytes?;
        // Unset, the engine runs one thread per core.
        let threads = self.threads.map_or_else(
            || std::thread::available_parallelism().map_or(1, |cores| cores.get() as u64),
            u64::from,
        );
        Some(OUTSIDE_ENGINE_FIXED_BYTES.saturating_add(threads * OUTSIDE_ENGINE_BYTES_PER_THREAD))
    }

    /// The memory the engine may take in all: its limit plus the allowance outside it.
    pub fn memory_total_estimate(&self) -> Option<u64> {
        Some(
            self.memory_limit_bytes?
                .saturating_add(self.memory_outside_engine_estimate()?),
        )
    }
}

/// The settings a connection is actually running under, as the engine reports them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectiveResources {
    pub memory_limit: String,
    pub threads: i64,
    pub temp_directory: String,
    pub max_temp_directory_size: String,
}

impl EffectiveResources {
    pub fn read(connection: &Connection) -> Result<Self, Error> {
        let setting = |name: &str| -> Result<String, Error> {
            connection.query_row(
                "SELECT value FROM duckdb_settings() WHERE name = ?",
                [name],
                |row| row.get(0),
            )
        };
        Ok(Self {
            memory_limit: setting("memory_limit")?,
            threads: connection.query_row(
                "SELECT CAST(value AS BIGINT) FROM duckdb_settings() WHERE name = 'threads'",
                [],
                |row| row.get(0),
            )?,
            temp_directory: setting("temp_directory")?,
            max_temp_directory_size: setting("max_temp_directory_size")?,
        })
    }
}

#[cfg(test)]
#[path = "../tests/unit/resources/tests.rs"]
mod tests;
