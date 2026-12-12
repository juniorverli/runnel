//! Builds a Connection bundle for tests that construct a manifest and separate connection
//! and destination settings. Every fixture goes through the same loader as the CLI.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use runnel_core::documents::{CONNECTION_OWNED_DESTINATION_FIELDS, read_document_value};
use runnel_core::{LoadPorts, LoadScope, ValidatedConfiguration, ValidationFailure};
use serde_json::json;

#[path = "native.rs"]
pub(crate) mod native;

static NEXT_BUNDLE: AtomicU64 = AtomicU64::new(0);

pub(crate) struct ConnectionFixture {
    directory: PathBuf,
    pub(crate) connection: PathBuf,
}

impl ConnectionFixture {
    /// Composes a bundle: the manifest is copied to `manifests/<id>/manifest.yaml`, the settings
    /// become the Connection, the source values among them move to its `source` block, and the
    /// destination settings are split into the `destination` block and the `output` block.
    pub(crate) fn new(
        manifest: &Path,
        settings: &Path,
        destination: &Path,
    ) -> Result<Self, ValidationFailure> {
        Self::compose(manifest, settings, destination, false)
    }

    /// As [`Self::new`], for a manifest that names files in the directories beside it: they are
    /// copied beside the manifest of the bundle, symbolic links as links.
    pub(crate) fn with_siblings(
        manifest: &Path,
        settings: &Path,
        destination: &Path,
    ) -> Result<Self, ValidationFailure> {
        Self::compose(manifest, settings, destination, true)
    }

    fn compose(
        manifest: &Path,
        settings: &Path,
        destination: &Path,
        siblings: bool,
    ) -> Result<Self, ValidationFailure> {
        let mut connection = read_document_value(settings, "connection")?;
        let destination = read_document_value(destination, "destination")?;

        let directory = std::env::temp_dir().join(format!(
            "runnel-fixture-{}-{}",
            std::process::id(),
            NEXT_BUNDLE.fetch_add(1, Ordering::Relaxed),
        ));
        let manifests = directory.join("manifests").join(SOURCE_ID);
        let connections = directory.join("connections").join("fixture");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::create_dir_all(&connections).unwrap();
        let fixture = Self {
            connection: connections.join("connection.json"),
            directory,
        };
        publish_manifest(manifest, &manifests.join("manifest.yaml"));
        // A manifest may name files beside it: the directories beside a manifest that a test wrote
        // in a directory of its own move with it. A manifest of the repository has none to move.
        if siblings {
            for entry in std::fs::read_dir(manifest.parent().unwrap())
                .unwrap()
                .flatten()
            {
                if entry.file_type().unwrap().is_dir() {
                    copy_tree(&entry.path(), &manifests.join(entry.file_name()));
                }
            }
        }

        let mut source = json!({ "manifest": SOURCE_ID });
        let mut block = json!({});
        if let Some(fields) = connection.as_object_mut() {
            for field in ["config", "secrets", "budget_group", "network"] {
                if let Some(value) = fields.remove(field) {
                    source[field] = value;
                }
            }
            fields.insert("api_version".into(), json!("runnel/v1"));
            fields.insert("kind".into(), json!("connection"));
            for (field, value) in destination.as_object().into_iter().flatten() {
                match field.as_str() {
                    "api_version" | "kind" | "id" => {}
                    "type" => block["manifest"] = value.clone(),
                    field if CONNECTION_OWNED_DESTINATION_FIELDS.contains(&field) => {
                        fields.entry("output").or_insert_with(|| json!({}))[field] = value.clone();
                    }
                    field if field.ends_with("_secret") => block["secrets"][field] = value.clone(),
                    field => block["config"][field] = value.clone(),
                }
            }
            fields.insert("source".into(), source);
            fields.insert("destination".into(), block);
        }
        std::fs::write(
            &fixture.connection,
            serde_json::to_vec(&connection).unwrap(),
        )
        .unwrap();
        Ok(fixture)
    }
}

/// The id the fixture's manifest takes in its bundle.
const SOURCE_ID: &str = "fixture-source";

/// Puts the manifest of a test into the bundle. Runnel runs Runnel manifests only, so a fixture
/// written in the Airbyte declarative format is converted with the importer on the way, in a build
/// that has it; a fixture that cannot be converted stops the test with the importer's diagnostic.
fn publish_manifest(manifest: &Path, target: &Path) {
    std::fs::copy(manifest, target).unwrap();
    native::nativize_as(target, SOURCE_ID);
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let (path, target) = (entry.path(), to.join(entry.file_name()));
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            copy_tree(&path, &target);
        } else if kind.is_symlink() {
            #[cfg(unix)]
            std::os::unix::fs::symlink(std::fs::read_link(&path).unwrap(), &target).unwrap();
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}

impl Drop for ConnectionFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

pub(crate) fn load(
    manifest: &Path,
    settings: &Path,
    destination: &Path,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let fixture = ConnectionFixture::new(manifest, settings, destination)?;
    runnel_core::load_connection(&fixture.connection, LoadScope::All, None)
}

/// As [`load`], with the directories beside the manifest (see [`ConnectionFixture::with_siblings`]).
pub(crate) fn load_with_siblings(
    manifest: &Path,
    settings: &Path,
    destination: &Path,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let fixture = ConnectionFixture::with_siblings(manifest, settings, destination)?;
    runnel_core::load_connection(&fixture.connection, LoadScope::All, None)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn load_with_ports(
    manifest: &Path,
    settings: &Path,
    destination: &Path,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
    limits: &runnel_core::execution::Limits,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let fixture = ConnectionFixture::new(manifest, settings, destination)?;
    runnel_core::load_connection(
        &fixture.connection,
        LoadScope::All,
        Some(LoadPorts {
            http,
            secrets,
            clock,
            limits,
        }),
    )
}
