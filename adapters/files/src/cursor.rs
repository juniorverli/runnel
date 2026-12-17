//! The consumer cursor of one stream: which objects, by name and generation, the stream consumed.
//!
//! An object store gives no order in which a name can only appear later: a writer can put an object
//! whose update time is older than objects already consumed (a copy that keeps its time, a slow
//! upload, a clock that runs behind). A high-water mark would skip it. So the cursor is the set of the
//! consumed objects themselves, each as a 128-bit identity: the first 16 bytes of the SHA-256 of its
//! name and generation. A rewrite of a name has another generation, so it has another identity and is
//! read again. Only objects still listed are kept, so the set never holds more than the prefix does.
//!
//! The set does not fit the 16 KiB sync token. It is kept in source-job records, the bounded,
//! pipeline-scoped control records the commit protocol gives a source under its run lease
//! ([`LeaseSupervisor::read_source_job_record`]): every read and compare-and-swap renews the lease
//! first and is bounded by it, so an instance whose lease ran out cannot write after another took over.
//! The set is split into up to [`MAX_SHARDS`] shards by identity, each shard one record. The token
//! holds the SHA-256 of each shard's bytes (and of the stream's column schema), so it stays small and
//! names exactly one version of each record's content.
//!
//! A record holds at most two versions, each under the SHA-256 of its bytes: the one the committed token
//! names, and the one this run writes. A run writes its version before its commit; the token that
//! names it is the run's cursor candidate, committed with the run. A run that fails commits no token,
//! so the committed token still names the version it named, which the record still holds: nothing is
//! consumed. The next run drops the stale version when it writes its own.
//!
//! The bound: a stream lists at most [`MAX_LISTED_OBJECTS`] objects; more fail the run before any
//! object is read. A record is at most 64 KiB, two versions of at most about 1,500 identities each; the
//! shard count grows with the set (a shard holds 1,024 identities on average), so 128 shards hold the
//! largest set with a wide margin. The token of 128 shards is about 8.7 KiB.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use base64::Engine;
use chrono::{DateTime, Utc};
use runnel_core::execution::{ExecutionError, LeaseSupervisor, MAX_SOURCE_JOB_RECORD_BYTES};
use serde_json::{Map, Value, json};

/// The most objects one stream's prefix may list.
pub const MAX_LISTED_OBJECTS: usize = 100_000;
/// The most shards one stream's set is split into.
pub const MAX_SHARDS: usize = 128;
/// The identities a shard holds on average, which sets the shard count.
const SHARD_TARGET: usize = 1_024;
/// The bytes of one identity.
const ID_BYTES: usize = 16;
/// The token's schema version.
pub const TOKEN_VERSION: u64 = 1;
/// The record's format version.
const RECORD_VERSION: u64 = 1;
/// The longest one record read or write may take.
const RECORD_TIMEOUT: Duration = Duration::from_secs(30);

/// The identity of one object generation.
pub type ObjectId = [u8; ID_BYTES];

/// A record as read: its generation and its versions, by digest.
type Record = (u64, Map<String, Value>);

/// The identity of `generation` of the object `name`.
pub fn object_id(name: &str, generation: u64) -> ObjectId {
    let digest = runnel_core::digest::sha256_hex(format!("{name}\0{generation}"));
    let mut id = [0_u8; ID_BYTES];
    hex::decode_to_slice(&digest[..ID_BYTES * 2], &mut id)
        .expect("a SHA-256 digest is lowercase hexadecimal");
    id
}

/// What a committed token names: the digest of each shard and of the column schema.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Token {
    pub objects: u64,
    pub shards: Vec<String>,
    pub schema: Option<String>,
}

impl Token {
    /// The token as the committed `sync_token` state's text.
    pub fn text(&self) -> String {
        let mut token = json!({"v": TOKEN_VERSION, "objects": self.objects, "shards": self.shards});
        if let Some(schema) = &self.schema {
            token["schema"] = json!(schema);
        }
        token.to_string()
    }

    /// The token a committed state carries. Anything else is a corrupt cursor.
    pub fn parse(state: &Value) -> Result<Self, ExecutionError> {
        let token: Value = state
            .get("token")
            .and_then(Value::as_str)
            .and_then(|text| serde_json::from_str(text).ok())
            .ok_or(ExecutionError::SourceCursorInvalid)?;
        let digest = |value: &Value| {
            value
                .as_str()
                .filter(|text| runnel_core::digest::is_lowercase_sha256_hex(text))
                .map(str::to_owned)
        };
        let shards = token
            .get("shards")
            .and_then(Value::as_array)
            .filter(|shards| (1..=MAX_SHARDS).contains(&shards.len()))
            .and_then(|shards| shards.iter().map(digest).collect::<Option<Vec<_>>>());
        let schema = match token.get("schema") {
            None => Some(None),
            Some(value) => digest(value).map(Some),
        };
        match (
            token.get("v").and_then(Value::as_u64),
            token.get("objects").and_then(Value::as_u64),
            shards,
            schema,
        ) {
            (Some(TOKEN_VERSION), Some(objects), Some(shards), Some(schema)) => Ok(Self {
                objects,
                shards,
                schema,
            }),
            _ => Err(ExecutionError::SourceCursorInvalid),
        }
    }

    /// The committed state that carries this token.
    pub fn state(&self) -> Value {
        json!({"state_type": "sync_token", "token": self.text()})
    }
}

/// The records of one stream, read and written under the run's lease.
pub struct Records<'a, 'l> {
    lease: &'a mut (dyn LeaseSupervisor + 'l),
    stream: &'a str,
    now: DateTime<Utc>,
}

impl<'a, 'l> Records<'a, 'l> {
    pub fn new(
        lease: &'a mut (dyn LeaseSupervisor + 'l),
        stream: &'a str,
        now: DateTime<Utc>,
    ) -> Self {
        Self { lease, stream, now }
    }

    fn shard_key(&self, index: usize) -> String {
        runnel_core::digest::sha256_hex(format!("runnel-files:consumed:v1:{}:{index}", self.stream))
    }

    fn schema_key(&self) -> String {
        runnel_core::digest::sha256_hex(format!("runnel-files:schema:v1:{}", self.stream))
    }

    /// The set `token` names. A missing or altered record is a corrupt cursor.
    pub fn read_set(&mut self, token: &Token) -> Result<BTreeSet<ObjectId>, ExecutionError> {
        let mut set = BTreeSet::new();
        for (index, digest) in token.shards.iter().enumerate() {
            let key = self.shard_key(index);
            let bytes = self.read_version(&key, digest)?;
            if bytes.len() % ID_BYTES != 0 {
                return Err(ExecutionError::SourceCursorInvalid);
            }
            for chunk in bytes.chunks(ID_BYTES) {
                let mut id = [0_u8; ID_BYTES];
                id.copy_from_slice(chunk);
                set.insert(id);
            }
        }
        if set.len() as u64 != token.objects {
            return Err(ExecutionError::SourceCursorInvalid);
        }
        Ok(set)
    }

    /// The column schema `token` names, when it names one.
    pub fn read_schema(&mut self, token: &Token) -> Result<Option<Vec<u8>>, ExecutionError> {
        match &token.schema {
            None => Ok(None),
            Some(digest) => {
                let key = self.schema_key();
                self.read_version(&key, digest).map(Some)
            }
        }
    }

    /// Writes `set` and `schema` beside the versions `committed` names, and returns the token that
    /// names what was written. A schema too large for a record is not kept: an idle run of the stream
    /// then has no columns to type an empty relation with.
    pub fn write(
        &mut self,
        set: &BTreeSet<ObjectId>,
        schema: Option<&[u8]>,
        committed: Option<&Token>,
    ) -> Result<Token, ExecutionError> {
        let shards = shard(set);
        let mut digests = Vec::with_capacity(shards.len());
        for (index, bytes) in shards.iter().enumerate() {
            let keep = committed
                .and_then(|token| token.shards.get(index))
                .map(String::as_str);
            let key = self.shard_key(index);
            digests.push(self.write_version(&key, bytes, keep)?);
        }
        let schema = match schema.filter(|bytes| fits_one_version(bytes.len())) {
            None => None,
            Some(bytes) => {
                let keep = committed.and_then(|token| token.schema.as_deref());
                let key = self.schema_key();
                Some(self.write_version(&key, bytes, keep)?)
            }
        };
        Ok(Token {
            objects: set.len() as u64,
            shards: digests,
            schema,
        })
    }

    /// Writes `bytes` as a version of the first shard's record, as [`Records::write`] does.
    #[cfg(test)]
    pub fn write_raw_for_test(&mut self, bytes: &[u8]) -> Result<String, ExecutionError> {
        let key = self.shard_key(0);
        self.write_version(&key, bytes, None)
    }

    fn read_record(&mut self, key: &str) -> Result<Option<Record>, ExecutionError> {
        let Some((generation, bytes)) =
            self.lease
                .read_source_job_record(key, self.now, RECORD_TIMEOUT)?
        else {
            return Ok(None);
        };
        let record: Value =
            serde_json::from_slice(&bytes).map_err(|_| ExecutionError::SourceCursorInvalid)?;
        match (
            record.get("v").and_then(Value::as_u64),
            record.get("versions").and_then(Value::as_object),
        ) {
            (Some(RECORD_VERSION), Some(versions)) => Ok(Some((generation, versions.clone()))),
            _ => Err(ExecutionError::SourceCursorInvalid),
        }
    }

    fn read_version(&mut self, key: &str, digest: &str) -> Result<Vec<u8>, ExecutionError> {
        let (_, versions) = self
            .read_record(key)?
            .ok_or(ExecutionError::SourceCursorInvalid)?;
        let bytes = versions
            .get(digest)
            .and_then(Value::as_str)
            .and_then(|text| base64::engine::general_purpose::STANDARD.decode(text).ok())
            .ok_or(ExecutionError::SourceCursorInvalid)?;
        if runnel_core::digest::sha256_hex(&bytes) != digest {
            return Err(ExecutionError::SourceCursorInvalid);
        }
        Ok(bytes)
    }

    /// Writes `bytes` as a version of the record `key`, keeping the version `keep` names when the
    /// record holds it, and returns the version's digest. Nothing is written when the record already
    /// holds that version.
    fn write_version(
        &mut self,
        key: &str,
        bytes: &[u8],
        keep: Option<&str>,
    ) -> Result<String, ExecutionError> {
        let digest = runnel_core::digest::sha256_hex(bytes);
        let (generation, versions) = match self.read_record(key)? {
            Some((generation, versions)) => (Some(generation), versions),
            None => (None, Map::new()),
        };
        if versions.contains_key(&digest) {
            return Ok(digest);
        }
        let mut kept: BTreeMap<String, Value> = versions
            .into_iter()
            .filter(|(version, _)| keep == Some(version.as_str()))
            .collect();
        kept.insert(
            digest.clone(),
            json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
        );
        let record = serde_json::to_vec(&json!({"v": RECORD_VERSION, "versions": kept}))
            .map_err(|_| ExecutionError::SourceJobControl)?;
        if record.len() > MAX_SOURCE_JOB_RECORD_BYTES {
            super::refuse(
                "RNL-FILES-PREFIX-TOO-LARGE",
                super::step::CURSOR_WRITE,
                "/streams",
                "The consumed objects of a stream do not fit the bounded cursor records, so the run stopped before it committed.",
                None,
            );
            return Err(ExecutionError::Budget);
        }
        self.lease.compare_and_swap_source_job_record(
            key,
            generation,
            record,
            self.now,
            RECORD_TIMEOUT,
        )?;
        Ok(digest)
    }
}

/// Whether one version of `bytes` bytes fits a record beside another of the same size.
fn fits_one_version(bytes: usize) -> bool {
    // Base64 is 4 characters for 3 bytes; each version also carries its 64-character key and quotes.
    let encoded = bytes.div_ceil(3) * 4 + 72;
    encoded * 2 + 32 <= MAX_SOURCE_JOB_RECORD_BYTES
}

/// The shard count of a set of `objects` identities: a power of two, so a shard holds about
/// [`SHARD_TARGET`] identities, at most [`MAX_SHARDS`].
pub fn shard_count(objects: usize) -> usize {
    objects
        .div_ceil(SHARD_TARGET)
        .max(1)
        .next_power_of_two()
        .min(MAX_SHARDS)
}

/// The bytes of each shard: its identities in order. An identity's shard is its first four bytes
/// modulo the shard count.
pub fn shard(set: &BTreeSet<ObjectId>) -> Vec<Vec<u8>> {
    let count = shard_count(set.len());
    let mut shards = vec![Vec::new(); count];
    for id in set {
        let at = u32::from_be_bytes([id[0], id[1], id[2], id[3]]) as usize % count;
        shards[at].extend_from_slice(id);
    }
    shards
}
