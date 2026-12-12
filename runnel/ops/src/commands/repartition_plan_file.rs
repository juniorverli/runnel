//! Strict, size-limited local maintenance plan files.
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

use serde::{Serialize, de::DeserializeOwned};

// Cap both the serialized inventory and the allocation used to read it.
const MAX_PLAN_BYTES: usize = 4 * 1024 * 1024;

pub(super) fn write_new<T: Serialize>(path: &Path, plan: &T) -> Result<(), &'static str> {
    write_new_with(path, plan, |file, bytes| {
        file.write_all(bytes).and_then(|()| file.sync_all())
    })
}

fn write_new_with<T: Serialize>(
    path: &Path,
    plan: &T,
    write: impl FnOnce(&mut File, &[u8]) -> std::io::Result<()>,
) -> Result<(), &'static str> {
    let bytes = serde_json::to_vec(plan).map_err(|_| "repartition_plan_invalid")?;
    if bytes.len() > MAX_PLAN_BYTES {
        return Err("repartition_plan_too_large");
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let temporary = parent.join(format!(".runnel-plan-{}.tmp", uuid::Uuid::new_v4()));
    let mut file = options
        .open(&temporary)
        .map_err(|_| "repartition_plan_write_failed")?;
    // A hard link publishes the already-synced file atomically and fails if the
    // destination exists. The sibling keeps both names on the same filesystem.
    let result = write(&mut file, &bytes).and_then(|()| std::fs::hard_link(&temporary, path));
    drop(file);
    let _ = std::fs::remove_file(&temporary);
    result.map_err(|_| "repartition_plan_write_failed")
}

pub(super) fn read<T: DeserializeOwned + Serialize>(path: &Path) -> Result<T, &'static str> {
    let file = std::fs::File::open(path).map_err(|_| "repartition_plan_read_failed")?;
    let mut bytes = Vec::new();
    file.take((MAX_PLAN_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| "repartition_plan_read_failed")?;
    if bytes.len() > MAX_PLAN_BYTES {
        return Err("repartition_plan_too_large");
    }
    // Core's strict parser rejects duplicate keys, unlike serde_json's default.
    let value = runnel_core::parse_strict_json(&bytes).map_err(|_| "repartition_plan_invalid")?;
    let plan: T = serde_json::from_value(value.clone()).map_err(|_| "repartition_plan_invalid")?;
    if serde_json::to_value(&plan).map_err(|_| "repartition_plan_invalid")? != value {
        return Err("repartition_plan_invalid");
    }
    Ok(plan)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/repartition_plan_file/tests.rs"]
mod tests;
