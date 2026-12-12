//! Bounded, private snapshots of bucket-hosted connection documents.
use std::path::{Component, Path, PathBuf};
#[cfg(feature = "cloud-control")]
use std::time::Duration;

#[cfg(any(feature = "cloud-control", test))]
use serde_json::Value;

#[cfg(any(feature = "cloud-control", test))]
const MAX_BYTES: usize = 16 * 1024 * 1024;
#[cfg(feature = "cloud-control")]
const TIMEOUT: Duration = Duration::from_secs(30);

/// Why a bucket-hosted configuration was refused: a reason in text, or a destination type that no
/// command supports over Cloud Storage configuration.
#[derive(Debug)]
pub(super) enum Refusal {
    Reason(&'static str),
    #[cfg(any(feature = "cloud-control", test))]
    DestinationType(String),
}

impl From<&'static str> for Refusal {
    fn from(reason: &'static str) -> Self {
        Self::Reason(reason)
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reason(reason) => f.write_str(reason),
            #[cfg(any(feature = "cloud-control", test))]
            Self::DestinationType(destination_type) => f.write_str(
                &runnel_core::diagnostic_registry::with_hint(super::destination_type_refusal(
                    destination_type,
                ))
                .to_string(),
            ),
        }
    }
}

/// A private directory retained for as long as the service or run uses its files.
pub(super) struct Snapshot {
    root: PathBuf,
    pub(super) connection: PathBuf,
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn digest_matches(bytes: &[u8], pin: Option<&str>) -> bool {
    let actual = runnel_core::digest::sha256_hex(bytes);
    super::connection_digest_matches(&actual, pin)
}

/// Check the manifest a local Connection names too, after offline loading and before dynamic
/// discovery: `RUNNEL_MANIFEST_SHA256`, when set, is the digest of the manifest bytes.
pub(super) fn local_manifest_pin_matches(manifest: &[u8]) -> bool {
    local_manifest_pin_matches_with(
        manifest,
        std::env::var("RUNNEL_MANIFEST_SHA256").ok().as_deref(),
    )
}

fn local_manifest_pin_matches_with(manifest: &[u8], pin: Option<&str>) -> bool {
    pin.is_none_or(|pin| digest_matches(manifest, Some(pin)))
}

#[cfg(any(feature = "cloud-control", test))]
fn parse(bytes: &[u8]) -> Result<Value, &'static str> {
    if bytes.len() > MAX_BYTES {
        return Err("configuration object exceeds 16 MiB");
    }
    runnel_core::parse_config_yaml(bytes).map_err(|_| "invalid configuration document")
}

/// The object of a Connection under `_runnel/config/connections/`, with `.` and `..` resolved; a
/// name that leaves that folder, or is the folder itself, is refused.
fn normalize(object: &str) -> Result<PathBuf, &'static str> {
    if object.contains('\\') || object.contains(':') {
        return Err("invalid configuration object link");
    }
    let mut result = PathBuf::new();
    for component in Path::new(object).components() {
        match component {
            Component::Normal(name) => result.push(name),
            Component::ParentDir if result.pop() => (),
            _ => return Err("invalid configuration object link"),
        }
    }
    let config_root = runnel_core::commit::hidden_area::config_root("");
    let root = Path::new(&config_root).join(super::config_dir::CONNECTIONS);
    if !result
        .strip_prefix(&root)
        .is_ok_and(|relative| !relative.as_os_str().is_empty())
    {
        return Err("configuration object link is outside its permitted prefix");
    }
    Ok(result)
}

fn uri(path: &Path) -> Result<Option<(String, PathBuf)>, &'static str> {
    let text = path.to_str().ok_or("invalid connection URI")?;
    let Some(rest) = text.strip_prefix("gs://") else {
        return Ok(None);
    };
    let (bucket, object) = rest.split_once('/').ok_or("invalid connection URI")?;
    if bucket.is_empty()
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err("invalid connection bucket");
    }
    let object = normalize(object)?;
    Ok(Some((bucket.to_owned(), object)))
}

#[cfg(any(feature = "cloud-control", test))]
fn build<F>(
    path: &Path,
    connection_pin: Option<&str>,
    manifest_pin: Option<&str>,
    mut read: F,
) -> Result<Option<Snapshot>, Refusal>
where
    F: FnMut(&str, &str) -> Result<Vec<u8>, &'static str>,
{
    let Some((bucket, connection_path)) = uri(path)? else {
        return Ok(None);
    };
    let fetch = |read: &mut F, object: &Path| -> Result<Vec<u8>, &'static str> {
        let name = object.to_str().ok_or("invalid configuration object link")?;
        let bytes = read(&bucket, name)?;
        if bytes.len() > MAX_BYTES {
            return Err("configuration object exceeds 16 MiB");
        }
        Ok(bytes)
    };
    let connection_bytes = fetch(&mut read, &connection_path)?;
    if !digest_matches(&connection_bytes, connection_pin) {
        return Err("RUNNEL_CONNECTION_CONFIG_SHA256 does not match the connection bytes".into());
    }
    let connection = parse(&connection_bytes)?;
    // A Connection holds its source and destination in blocks. The retired form, which linked a
    // Source and a Destination document, is refused before anything else is fetched.
    if !connection.get("source").is_some_and(Value::is_object) {
        return Err(RETIRED_FORM.into());
    }
    let mut documents = vec![(connection_path.clone(), connection_bytes)];
    documents.extend(blocks_documents(
        &connection,
        &connection_path,
        manifest_pin,
        |object| fetch(&mut read, object),
    )?);
    write_snapshot(documents, connection_path).map(Some)
}

/// The refusal of a bucket Connection in the retired three-document form.
#[cfg(any(feature = "cloud-control", test))]
const RETIRED_FORM: &str = "Source and Destination documents no longer exist: the connection must hold source and destination blocks that name each manifest by id; create it with runnel connection create";

/// The objects a Connection with `source` and `destination` blocks needs besides itself: its source
/// manifest, at `<bundle>/manifests/<id>/manifest.yaml`, where the bundle is the parent of the
/// nearest `connections` folder above the Connection object. The destination manifest is compiled
/// into the binary, so nothing is fetched for it; only a destination served over Cloud Storage
/// control is accepted.
#[cfg(any(feature = "cloud-control", test))]
fn blocks_documents(
    connection: &Value,
    connection_path: &Path,
    manifest_pin: Option<&str>,
    mut fetch: impl FnMut(&Path) -> Result<Vec<u8>, &'static str>,
) -> Result<Vec<(PathBuf, Vec<u8>)>, Refusal> {
    let block_id = |block: &str| {
        connection
            .get(block)
            .and_then(|value| value.get("manifest"))
            .and_then(Value::as_str)
            .filter(|id| runnel_core::valid_document_id(id))
            .ok_or(match block {
                "source" => "connection source must name a manifest by id",
                _ => "connection destination must name a manifest by id",
            })
    };
    let destination_id = block_id("destination")?;
    let connector = runnel_core::destinations::catalog_entry(destination_id)
        .ok_or("connection destination names no destination manifest of this binary")?
        .connector;
    // Refused before anything is fetched: only the Cloud Storage control types are served.
    if !super::keeps_control_in_cloud_storage(&connector) {
        return Err(Refusal::DestinationType(connector));
    }
    let source_id = block_id("source")?;
    let bundle = connection_path
        .parent()
        .and_then(|directory| {
            directory.ancestors().find(|directory| {
                directory
                    .file_name()
                    .is_some_and(|name| name == "connections")
            })
        })
        .and_then(Path::parent)
        .ok_or("connection must be stored in a connections folder of its bundle")?;
    let object = bundle
        .join("manifests")
        .join(source_id)
        .join("manifest.yaml");
    let bytes = fetch(&object)?;
    if !digest_matches(&bytes, manifest_pin) {
        return Err("RUNNEL_MANIFEST_SHA256 does not match the manifest bytes".into());
    }
    Ok(vec![(object, bytes)])
}

/// Writes the fetched objects under a private directory, read-only, and returns it.
#[cfg(any(feature = "cloud-control", test))]
fn write_snapshot(
    documents: Vec<(PathBuf, Vec<u8>)>,
    connection_path: PathBuf,
) -> Result<Snapshot, Refusal> {
    let root = std::env::temp_dir().join(format!("runnel-config-{}", uuid::Uuid::new_v4()));
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .create(&root)
        .map_err(|_| "cannot create private configuration snapshot")?;
    let snapshot = Snapshot {
        connection: root.join(connection_path),
        root,
    };
    for (object, bytes) in documents {
        let file = snapshot.root.join(object);
        std::fs::create_dir_all(file.parent().ok_or("invalid configuration object")?)
            .map_err(|_| "cannot create configuration snapshot")?;
        std::fs::write(&file, bytes).map_err(|_| "cannot write configuration snapshot")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o400))
                .map_err(|_| "cannot protect configuration snapshot")?;
        }
    }
    Ok(snapshot)
}

pub(super) fn load(path: &Path) -> Result<Option<Snapshot>, Refusal> {
    #[cfg(feature = "cloud-control")]
    {
        use runnel_gcs_client::StorageClient;
        let mut client = runnel_gcs_client::GoogleStorageClient::default();
        build(
            path,
            std::env::var("RUNNEL_CONNECTION_CONFIG_SHA256")
                .ok()
                .as_deref(),
            std::env::var("RUNNEL_MANIFEST_SHA256").ok().as_deref(),
            |bucket, object| {
                client
                    .read_latest_bounded(bucket, object, MAX_BYTES, TIMEOUT)
                    .map_err(|_| "cannot read configuration object from bucket")?
                    .map(|object| object.bytes)
                    .ok_or("configuration object was not found in bucket")
            },
        )
    }
    #[cfg(not(feature = "cloud-control"))]
    {
        if uri(path)?.is_some() {
            return Err(Refusal::Reason(
                "gs:// configuration needs a build with the gcp feature",
            ));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const CONNECTION_KEY: &str = "_runnel/config/connections/pokeapi.yaml";
    const MANIFEST_KEY: &str = "_runnel/config/manifests/pokeapi/manifest.yaml";

    /// A Connection with blocks: its source manifest is fetched by id from `manifests/<id>/`, and the
    /// destination manifest, compiled into the binary, is not fetched at all.
    fn blocks_fixture(destination: &str) -> BTreeMap<String, Vec<u8>> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let connection = serde_json::json!({
            "api_version": "runnel/v1",
            "kind": "connection",
            "id": "pokeapi-example",
            "source": {"manifest": "pokeapi", "config": {"page_size": 200}},
            "destination": {
                "manifest": destination,
                "config": {"bucket": "example", "format": "parquet"},
            },
            "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}],
            "output": {"prefix": "pokeapi/", "write_mode": "overwrite"},
        });
        BTreeMap::from([
            (
                "_runnel/config/connections/pokeapi.yaml".into(),
                serde_json::to_vec(&connection).unwrap(),
            ),
            (
                "_runnel/config/manifests/pokeapi/manifest.yaml".into(),
                std::fs::read(root.join("sources/pokeapi/manifest.yaml")).unwrap(),
            ),
        ])
    }

    fn snapshot(
        objects: &BTreeMap<String, Vec<u8>>,
        connection_pin: Option<&str>,
        manifest_pin: Option<&str>,
    ) -> Result<Snapshot, Refusal> {
        build(
            Path::new("gs://example/_runnel/config/connections/pokeapi.yaml"),
            connection_pin,
            manifest_pin,
            |bucket, object| {
                assert_eq!(bucket, "example");
                objects.get(object).cloned().ok_or("missing object")
            },
        )?
        .ok_or(Refusal::Reason("missing snapshot"))
    }

    #[test]
    fn a_destination_type_without_cloud_storage_control_is_refused() {
        let objects = blocks_fixture("s3");
        let Err(refusal) = snapshot(&objects, None, None) else {
            panic!("an s3 destination was accepted as a Cloud Storage configuration");
        };
        assert!(matches!(&refusal, Refusal::DestinationType(t) if t == "s3"));
        let text = refusal.to_string();
        assert!(
            text.contains("RNL-DESTINATION-OPERATION-UNSUPPORTED"),
            "{text}"
        );
        assert!(text.contains("\"destination_type\":\"s3\""), "{text}");
    }

    #[test]
    fn pins_are_checked_and_snapshot_survives_bucket_mutation() {
        let mut objects = blocks_fixture("gcs");
        let connection_pin = runnel_core::digest::sha256_hex(&objects[CONNECTION_KEY]);
        let manifest_pin = runnel_core::digest::sha256_hex(&objects[MANIFEST_KEY]);
        let mut reads = Vec::new();
        let error = build(
            Path::new("gs://example/_runnel/config/connections/pokeapi.yaml"),
            Some("bad"),
            None,
            |_, object| {
                reads.push(object.to_owned());
                objects.get(object).cloned().ok_or("missing object")
            },
        );
        assert!(error.is_err());
        assert_eq!(reads, [CONNECTION_KEY]);
        assert!(snapshot(&objects, Some(&connection_pin), Some("bad")).is_err());
        let saved = snapshot(&objects, Some(&connection_pin), Some(&manifest_pin)).unwrap();
        let before = std::fs::read(&saved.connection).unwrap();
        objects.insert(CONNECTION_KEY.into(), b"changed".to_vec());
        assert_eq!(std::fs::read(&saved.connection).unwrap(), before);
        let root = saved.root.clone();
        drop(saved);
        assert!(!root.exists());
    }

    #[cfg(all(feature = "gcs", feature = "http"))]
    #[test]
    fn local_and_bucket_manifest_bytes_have_identical_identity() {
        crate::register_destinations().unwrap();
        let objects = blocks_fixture("gcs");
        let bucket_snapshot = snapshot(&objects, None, None).unwrap();
        let local = snapshot(&objects, None, None).unwrap();
        let from_bucket = runnel_core::load_connection(
            &bucket_snapshot.connection,
            runnel_core::LoadScope::All,
            None,
        )
        .unwrap();
        let from_local =
            runnel_core::load_connection(&local.connection, runnel_core::LoadScope::All, None)
                .unwrap();
        let image_source =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/pokeapi/manifest.yaml");
        assert_eq!(
            from_bucket.source_bytes,
            std::fs::read(image_source).unwrap()
        );
        assert_eq!(
            from_bucket.report.source_sha256,
            from_local.report.source_sha256
        );
        assert_eq!(
            from_bucket.plan.cursor_identity(),
            from_local.plan.cursor_identity()
        );
        assert_eq!(from_bucket.output_identity, from_local.output_identity);
    }

    #[test]
    fn the_local_pin_checks_the_manifest_bytes() {
        let bytes = b"manifest bytes";
        let matching = runnel_core::digest::sha256_hex(bytes);
        assert!(local_manifest_pin_matches_with(bytes, None));
        assert!(local_manifest_pin_matches_with(bytes, Some(&matching)));
        assert!(!local_manifest_pin_matches_with(bytes, Some("bad")));
    }

    #[test]
    fn a_connection_in_the_retired_form_is_refused_before_anything_else_is_read() {
        let mut objects = blocks_fixture("gcs");
        let mut connection: Value = serde_json::from_slice(&objects[CONNECTION_KEY]).unwrap();
        connection["source"] = Value::String("../sources/pokeapi.yaml".into());
        connection["destination"] = Value::String("../destinations/pokeapi.yaml".into());
        objects.insert(
            CONNECTION_KEY.into(),
            serde_json::to_vec(&connection).unwrap(),
        );
        let refused = build(
            Path::new("gs://example/_runnel/config/connections/pokeapi.yaml"),
            None,
            None,
            |_, object| match object {
                CONNECTION_KEY => objects.get(object).cloned().ok_or("missing object"),
                other => panic!("{other} was read"),
            },
        );
        let Err(Refusal::Reason(reason)) = refused else {
            panic!("the retired form was accepted");
        };
        assert!(reason.contains("runnel connection create"), "{reason}");
    }

    #[test]
    fn snapshot_yaml_preserves_literal_keys_and_rejects_duplicate_keys() {
        let document = b"config: {\"$serde_json::private::Number\": \"1\"}\n";
        assert_eq!(
            parse(document).unwrap()["config"],
            serde_json::json!({"$serde_json::private::Number": "1"})
        );
        assert!(parse(b"source: a\nsource: a\n").is_err());
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn a_snapshot_loads_as_the_bundle_it_copies() {
        let objects = blocks_fixture("gcs");
        let snapshot = snapshot(&objects, None, None).unwrap();
        crate::register_destinations().unwrap();
        let loaded =
            runnel_core::load_connection(&snapshot.connection, runnel_core::LoadScope::All, None);
        if cfg!(feature = "http") {
            assert!(loaded.is_ok());
        } else {
            let errors = loaded.err().expect("the HTTP adapter is absent").0;
            assert_eq!(errors.len(), 1);
            assert_eq!(errors[0].code, "RNL-TYPE-NOT-COMPILED");
        }
    }

    #[test]
    fn a_connection_object_is_scoped_to_the_connections_folder() {
        assert_eq!(
            normalize("_runnel/config/connections/pokeapi/connection.yaml").unwrap(),
            Path::new("_runnel/config/connections/pokeapi/connection.yaml")
        );
        // Only `_runnel/config/connections/` holds a Connection.
        assert!(normalize("_runnel/connection/pokeapi.yaml").is_err());
        assert!(normalize("_runnel/config/connections").is_err());
        assert!(normalize("_runnel/config/manifests/pokeapi/manifest.yaml").is_err());
        assert!(normalize("_runnel/control/run-manifests/run.json").is_err());
        assert!(
            uri(Path::new(
                "gs://example/_runnel/config/connections/../../other.yaml"
            ))
            .is_err()
        );
    }

    #[test]
    fn a_manifest_id_cannot_leave_the_manifests_folder() {
        let mut objects = blocks_fixture("gcs");
        let mut connection: Value = serde_json::from_slice(&objects[CONNECTION_KEY]).unwrap();
        connection["source"]["manifest"] = Value::String("../../outside".into());
        objects.insert(
            CONNECTION_KEY.into(),
            serde_json::to_vec(&connection).unwrap(),
        );
        assert!(matches!(
            snapshot(&objects, None, None),
            Err(Refusal::Reason(_))
        ));
    }

    #[test]
    fn u2_t4_a_snapshot_of_a_connection_with_blocks_fetches_the_manifest_by_id() {
        let objects = blocks_fixture("gcs");
        let mut fetched = Vec::new();
        let snapshot = build(
            Path::new("gs://example/_runnel/config/connections/pokeapi.yaml"),
            None,
            None,
            |bucket, object| {
                assert_eq!(bucket, "example");
                fetched.push(object.to_owned());
                objects.get(object).cloned().ok_or("missing object")
            },
        )
        .unwrap()
        .expect("a gs:// connection is snapshotted");
        assert_eq!(
            fetched,
            [
                "_runnel/config/connections/pokeapi.yaml",
                "_runnel/config/manifests/pokeapi/manifest.yaml"
            ],
            "the connection, then the one manifest; no destination document"
        );
        let manifest = snapshot
            .connection
            .parent()
            .and_then(Path::parent)
            .unwrap()
            .join("manifests/pokeapi/manifest.yaml");
        assert_eq!(
            std::fs::read(manifest).unwrap(),
            objects["_runnel/config/manifests/pokeapi/manifest.yaml"],
            "the manifest lands where the loader resolves the id"
        );
    }

    #[test]
    fn a_snapshot_of_a_connection_with_blocks_keeps_its_refusals() {
        // The manifest pin applies to the manifest bytes.
        let objects = blocks_fixture("gcs");
        let wrong = "0".repeat(64);
        let refused = build(
            Path::new("gs://example/_runnel/config/connections/pokeapi.yaml"),
            None,
            Some(&wrong),
            |_, object| objects.get(object).cloned().ok_or("missing object"),
        );
        assert!(
            matches!(refused, Err(Refusal::Reason(reason)) if reason.contains("MANIFEST_SHA256"))
        );
        // A destination that Cloud Storage control does not serve is refused before the manifest is read.
        let objects = blocks_fixture("duckdb");
        let refused = build(
            Path::new("gs://example/_runnel/config/connections/pokeapi.yaml"),
            None,
            None,
            |_, object| match object {
                "_runnel/config/connections/pokeapi.yaml" => {
                    objects.get(object).cloned().ok_or("missing object")
                }
                other => panic!("{other} was read"),
            },
        );
        assert!(matches!(refused, Err(Refusal::DestinationType(kind)) if kind == "duckdb"));
        // A destination manifest the binary does not compile in is refused by id.
        let objects = blocks_fixture("no-such-destination");
        let refused = build(
            Path::new("gs://example/_runnel/config/connections/pokeapi.yaml"),
            None,
            None,
            |_, object| objects.get(object).cloned().ok_or("missing object"),
        );
        assert!(matches!(refused, Err(Refusal::Reason(_))));
    }
}
