//! A bounded local secret file: a JSON object from reference to `{"version", "value"}`.
//!
//! Each entry is stored under its reference and under its pinned version. A version key and a
//! reference key that name one entry must hold the same value. Limits: a 1 MiB file, 256
//! entries, and values of at most 65,536 bytes.

use crate::execution::{ExecutionError, SecretValue, validate_pin};
use std::{collections::BTreeMap, fs::File, io::Read, path::Path};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalEntry {
    version: String,
    value: String,
}

struct LocalEntries(BTreeMap<String, LocalEntry>);
impl<'de> serde::Deserialize<'de> for LocalEntries {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;
        impl<'de> serde::de::Visitor<'de> for EntriesVisitor {
            type Value = LocalEntries;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a bounded unambiguous secret reference map")
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut entries = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, LocalEntry>()? {
                    if entries.len() >= 256 || entries.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("invalid reference map"));
                    }
                }
                Ok(LocalEntries(entries))
            }
        }
        deserializer.deserialize_map(EntriesVisitor)
    }
}

/// The entries of a local secret file, keyed by reference and by pinned version.
#[derive(Clone, Default)]
pub struct LocalSecrets(BTreeMap<String, SecretValue>);

impl LocalSecrets {
    /// Read and validate the file at `path`. Any violation fails the whole file.
    pub fn read(path: &Path) -> Result<Self, ExecutionError> {
        const MAX_FILE: u64 = 1_048_576;
        let metadata = std::fs::metadata(path).map_err(|_| ExecutionError::Secret)?;
        if !metadata.is_file() || metadata.len() > MAX_FILE {
            return Err(ExecutionError::Secret);
        }
        let file = File::open(path).map_err(|_| ExecutionError::Secret)?;
        let mut bytes = Vec::new();
        file.take(MAX_FILE + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| ExecutionError::Secret)?;
        if bytes.len() as u64 > MAX_FILE {
            return Err(ExecutionError::Secret);
        }
        let entries = serde_json::from_slice::<LocalEntries>(&bytes)
            .map_err(|_| ExecutionError::Secret)?
            .0;
        let mut secrets = BTreeMap::new();
        for (reference, entry) in entries {
            let version = &entry.version;
            let value = &entry.value;
            if value.is_empty() || value.len() > 65_536 {
                return Err(ExecutionError::Secret);
            }
            validate_pin(&reference, version)?;
            let secret = SecretValue {
                version: version.clone(),
                value: value.clone(),
            };
            if let Some(existing) = secrets.insert(version.to_owned(), secret.clone())
                && (existing.value != secret.value || existing.version != secret.version)
            {
                return Err(ExecutionError::Secret);
            }
            if let Some(existing) = secrets.insert(reference.clone(), secret.clone())
                && (existing.value != secret.value || existing.version != secret.version)
            {
                return Err(ExecutionError::Secret);
            }
        }
        Ok(Self(secrets))
    }

    /// The entry stored under `reference`, which is either a reference or a pinned version.
    pub fn get(&self, reference: &str) -> Option<&SecretValue> {
        self.0.get(reference)
    }

    /// Whether an entry is stored under `reference`.
    pub fn contains(&self, reference: &str) -> bool {
        self.0.contains_key(reference)
    }
}
