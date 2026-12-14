//! Scripted ports for tests that run a manifest against a fake HTTP transport.
//! No network, no real time: the clock starts at a fixed instant and only moves when the
//! engine sleeps.
use chrono::{DateTime, Utc};
use runnel_core::execution::{
    Clock, ExecutionError, HttpResponse, RecordSink, SecretPort, SecretValue,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

/// The fixed instant every test run starts at.
pub const NOW: &str = "2026-10-30T00:00:00Z";

/// A clock that starts at [`NOW`] and advances only by the delays the engine sleeps.
#[derive(Default)]
pub struct Time(pub Duration);

impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(NOW)
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::from_std(self.0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, delay: Duration) {
        self.0 += delay;
    }
}

/// Serves one synthetic value for every pinned reference.
pub struct Secrets;

impl SecretPort for Secrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        let (secret, _) = resource.rsplit_once("/versions/").unwrap();
        Ok(SecretValue {
            version: format!("{secret}/versions/1"),
            value: "synthetic".into(),
        })
    }
}

/// Collects every delivered row per stream index, in delivery order.
#[derive(Default)]
pub struct Rows(pub BTreeMap<usize, Vec<Value>>);

impl RecordSink for Rows {
    fn page(&mut self, stream: usize, rows: &[Value]) -> Result<(), ExecutionError> {
        self.0.entry(stream).or_default().extend_from_slice(rows);
        Ok(())
    }
}

/// A JSON reply with the given status.
pub fn reply(status: u16, body: Value) -> HttpResponse {
    HttpResponse {
        status,
        headers: BTreeMap::new(),
        body: serde_json::to_vec(&body).unwrap(),
    }
}

static NEXT_DIRECTORY: AtomicUsize = AtomicUsize::new(0);

/// A temporary directory that holds the documents of one test and removes itself on drop.
/// Each instance has its own directory because tests of one process run in parallel.
pub struct Documents(PathBuf);

impl Documents {
    /// Registers the secret reference syntax and the object destination first: the engine pins
    /// every secret on access, and tests of one process run in any order.
    pub fn new() -> Self {
        super::register_objects();
        let directory = std::env::temp_dir().join(format!(
            "runnel-core-scripted-{}-{}-{}",
            std::process::id(),
            module_path!().replace("::", "-"),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&directory).unwrap();
        Self(directory)
    }

    /// Writes `document` as `<name>.json` and returns its path.
    pub fn write(&self, name: &str, document: &Value) -> PathBuf {
        let path = self.0.join(format!("{name}.json"));
        std::fs::write(&path, serde_json::to_vec(document).unwrap()).unwrap();
        // Runnel runs Runnel manifests only: a source written in the Airbyte declarative format is
        // converted with the importer after it is written.
        #[cfg(feature = "airbyte-import")]
        if name == "source" {
            convert_source(&path);
        }
        path
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

/// Rewrites the source file at `path` as a Runnel manifest when it is in the declarative format.
#[cfg(feature = "airbyte-import")]
pub fn convert_source(path: &Path) {
    let document = runnel_core::documents::read_document_value(path, "source").unwrap();
    let declarative = document["type"] == "DeclarativeSource"
        || (document.get("kind").is_none()
            && document.get("version").is_some()
            && (document.get("spec").is_some() || document.get("definitions").is_some()));
    if !declarative {
        return;
    }
    let converted = runnel_core::native_manifest::import_airbyte_file(path, "fixture-source")
        .unwrap_or_else(|failure| panic!("{} does not convert: {failure:?}", path.display()));
    std::fs::write(path, serde_json::to_vec(&converted).unwrap()).unwrap();
}

impl Drop for Documents {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
