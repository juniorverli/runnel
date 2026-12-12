use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const OSS_URL: &str = "https://connectors.airbyte.com/files/registries/v0/oss_registry.json";
const CLOUD_URL: &str = "https://connectors.airbyte.com/files/registries/v0/cloud_registry.json";
const CACHE_FORMAT: &str = "runnel-airbyte-registry-cache/v2";

#[derive(Clone, Debug)]
pub struct FetchOptions {
    pub cache_dir: PathBuf,
    pub max_bytes: u64,
    pub timeout_secs: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CachedRegistry {
    pub key: String,
    pub url: String,
    pub observed_at: String,
    pub byte_len: u64,
    pub sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct CacheIndex {
    format: String,
    snapshot: String,
    registries: Vec<CachedRegistry>,
}

pub fn fetch_registries(options: &FetchOptions) -> Result<String, String> {
    if options.max_bytes == 0 || options.timeout_secs == 0 {
        return Err("byte limit and timeout must be positive".into());
    }
    fs::create_dir_all(&options.cache_dir)
        .map_err(|error| format!("create cache directory: {error}"))?;
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(options.timeout_secs))
        .user_agent(concat!(
            "runnel-airbyte-catalog/",
            env!("CARGO_PKG_VERSION")
        ))
        .build()
        .map_err(|error| format!("build HTTP client: {error}"))?;
    let snapshot = format!(
        "snapshot-{}-{}",
        Utc::now().timestamp_nanos_opt().unwrap_or_default(),
        std::process::id()
    );
    let staging = options.cache_dir.join(format!(".{snapshot}.tmp"));
    let final_dir = options.cache_dir.join(&snapshot);
    fs::create_dir(&staging).map_err(|error| format!("create staging snapshot: {error}"))?;
    let fetched = (|| {
        let fetched = [
            fetch_one(&client, "oss", OSS_URL, options.max_bytes)?,
            fetch_one(&client, "cloud", CLOUD_URL, options.max_bytes)?,
        ];
        for (metadata, bytes) in &fetched {
            write_atomic(
                &staging.join(format!("{}_registry.json", metadata.key)),
                bytes,
            )?;
        }
        Ok::<_, String>(fetched.map(|(metadata, _)| metadata))
    })();
    let registries = match fetched {
        Ok(registries) => registries,
        Err(error) => {
            let _ = fs::remove_dir_all(&staging);
            return Err(error);
        }
    };
    if let Err(error) = fs::rename(&staging, &final_dir) {
        let _ = fs::remove_dir_all(&staging);
        return Err(format!("publish registry snapshot: {error}"));
    }
    let index = CacheIndex {
        format: CACHE_FORMAT.into(),
        snapshot,
        registries: registries.into(),
    };
    let index_path = options.cache_dir.join("fetch.json");
    if let Err(error) = write_json_atomic(&index_path, &index) {
        let _ = fs::remove_dir_all(&final_dir);
        return Err(error);
    }
    Ok(format!(
        "cached OSS and Cloud registries at {}",
        options.cache_dir.display()
    ))
}

fn fetch_one(
    client: &reqwest::blocking::Client,
    key: &str,
    url: &str,
    max_bytes: u64,
) -> Result<(CachedRegistry, Vec<u8>), String> {
    let mut response = client
        .get(url)
        .send()
        .map_err(|error| format!("fetch {key} registry: {error}"))?
        .error_for_status()
        .map_err(|error| format!("fetch {key} registry: {error}"))?;
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes)
    {
        return Err(format!("{key} registry exceeds {max_bytes} byte limit"));
    }
    let mut bytes = Vec::new();
    response
        .by_ref()
        .take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| format!("read {key} registry: {error}"))?;
    if bytes.len() as u64 > max_bytes {
        return Err(format!("{key} registry exceeds {max_bytes} byte limit"));
    }
    serde_json::from_slice::<serde_json::Value>(&bytes)
        .map_err(|error| format!("{key} registry is not valid JSON: {error}"))?;
    let sha256 = hex::encode(Sha256::digest(&bytes));
    Ok((
        CachedRegistry {
            key: key.into(),
            url: url.into(),
            observed_at: Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
            byte_len: bytes.len() as u64,
            sha256,
        },
        bytes,
    ))
}

pub fn load_cache(
    cache_dir: &Path,
) -> Result<(Vec<CachedRegistry>, Vec<serde_json::Value>), String> {
    let index_bytes = fs::read(cache_dir.join("fetch.json"))
        .map_err(|error| format!("read cache index: {error}"))?;
    let index: CacheIndex = serde_json::from_slice(&index_bytes)
        .map_err(|error| format!("parse cache index: {error}"))?;
    if index.format != CACHE_FORMAT {
        return Err(format!("unsupported cache format {}", index.format));
    }
    if !index.snapshot.starts_with("snapshot-")
        || index.snapshot.contains(['/', '\\'])
        || index.snapshot.contains("..")
    {
        return Err("cache index contains an invalid snapshot path".into());
    }
    let mut seen = std::collections::BTreeSet::new();
    if index
        .registries
        .iter()
        .any(|entry| !seen.insert(entry.key.as_str()))
        || seen != ["oss", "cloud"].into_iter().collect()
    {
        return Err("cache index must contain exactly one OSS and one Cloud registry".into());
    }
    let mut registries = Vec::new();
    let mut roots = Vec::new();
    for expected in ["oss", "cloud"] {
        let expected_url = match expected {
            "oss" => OSS_URL,
            "cloud" => CLOUD_URL,
            _ => unreachable!(),
        };
        let metadata = index
            .registries
            .iter()
            .find(|entry| entry.key == expected)
            .ok_or_else(|| format!("cache is missing {expected} registry metadata"))?;
        if metadata.url != expected_url {
            return Err(format!(
                "cached {expected} registry has an unexpected provenance URL"
            ));
        }
        let path = cache_dir
            .join(&index.snapshot)
            .join(format!("{expected}_registry.json"));
        let bytes = fs::read(&path)
            .map_err(|error| format!("read cached {} registry: {error}", path.display()))?;
        let digest = hex::encode(Sha256::digest(&bytes));
        if digest != metadata.sha256 || bytes.len() as u64 != metadata.byte_len {
            return Err(format!(
                "cached {expected} registry does not match fetch.json"
            ));
        }
        let mut root: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| format!("parse cached {expected} registry: {error}"))?;
        for message in crate::licence::keep_mit(&mut root) {
            eprintln!("airbyte-catalog: {message}");
        }
        registries.push(metadata.clone());
        roots.push(root);
    }
    Ok((registries, roots))
}

fn write_json_atomic(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(value).map_err(|error| error.to_string())?;
    write_atomic(path, &bytes)
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let temp_path = temp_path(path);
    let result = (|| {
        let mut file = File::create(&temp_path)
            .map_err(|error| format!("create {}: {error}", temp_path.display()))?;
        file.write_all(bytes)
            .map_err(|error| format!("write {}: {error}", temp_path.display()))?;
        file.sync_all()
            .map_err(|error| format!("sync {}: {error}", temp_path.display()))?;
        fs::rename(&temp_path, path)
            .map_err(|error| format!("rename {}: {error}", path.display()))?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp_path);
    }
    result
}

fn temp_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("cache");
    path.with_file_name(format!(".{name}.{}.tmp", std::process::id()))
}
