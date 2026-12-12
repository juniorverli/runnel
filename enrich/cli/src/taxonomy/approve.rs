//! `runnel-enrich taxonomy approve`: from an edited draft to the approved taxonomy file.
//!
//! In order: the draft is read and checked (an invalid edit is refused, and so is a taxonomy that is
//! already approved); the connection is checked offline and its smart classification selected; the
//! file in the configuration repository, if there is one, must be an older version of the same
//! taxonomy; the draft is stamped (`status: approved`, `approved.by`, `approved.at`); when the
//! classification reclassifies on a version change the backfill stub is written ([`super::backfill`]),
//! and the approved file is written last, atomically, so a refusal or a failed write leaves the old
//! file as it was.

use runnel_runtime::exit::EXIT_SUCCESS;
use std::path::{Path, PathBuf};

use runnel_enrich::{Diagnostic, Taxonomy, VersionChange};
use runnel_runtime::result::Console;
use serde_json::json;

use super::{Documents, backfill, failed, refuse, select};
use crate::validate::{self, Failure};

/// The largest draft the command reads, in bytes: the limit of the files `validate` reads.
const MAX_FILE_BYTES: u64 = 256 * 1024;

#[derive(clap::Args, Clone)]
pub struct ApproveArgs {
    #[command(flatten)]
    pub documents: Documents,
    /// The classification the taxonomy is for, when the connection has several with a taxonomy file.
    #[arg(long)]
    pub operation: Option<String>,
    /// The draft to approve, as edited. It stays where it is.
    #[arg(long, value_name = "FILE")]
    pub draft: PathBuf,
    /// Who approves: written to `approved.by`.
    #[arg(long, value_name = "NAME")]
    pub by: String,
    /// The approved file to write. Default: the taxonomy file the connection names.
    #[arg(long, value_name = "FILE")]
    pub out: Option<PathBuf>,
    /// Print the result as JSON.
    #[arg(long)]
    pub json: bool,
}

fn unreadable(path: &Path, reason: &str) -> Failure {
    Failure(vec![
        Diagnostic::new(
            "ENR-TAXONOMY-FILE-UNREADABLE",
            "taxonomy",
            "",
            "A taxonomy file cannot be read.",
        )
        .with_detail(format!("{}: {reason}", path.display())),
    ])
}

/// The taxonomy in the file at `path`: an invalid one is the failure, with `path` in each detail.
fn read(path: &Path) -> Result<Taxonomy, Failure> {
    let metadata = std::fs::metadata(path).map_err(|e| unreadable(path, &e.kind().to_string()))?;
    if !metadata.is_file() {
        return Err(unreadable(path, "not a file"));
    }
    if metadata.len() > MAX_FILE_BYTES {
        return Err(unreadable(path, "larger than 256 KiB"));
    }
    let text =
        std::fs::read_to_string(path).map_err(|e| unreadable(path, &e.kind().to_string()))?;
    runnel_enrich::parse_taxonomy_yaml(&text).map_err(|found| {
        Failure(
            found
                .into_iter()
                .map(|d| d.with_detail(format!("in {}", path.display())))
                .collect(),
        )
    })
}

fn write_failed(path: &Path, reason: &str) -> Diagnostic {
    Diagnostic::new(
        "ENR-TAXONOMY-WRITE-FAILED",
        "taxonomy",
        "",
        "A taxonomy or backfill file could not be written.",
    )
    .with_detail(format!("{}: {reason}", path.display()))
}

/// Checks that the file at `out`, when there is one, is an older version of the same taxonomy.
fn check_out(out: &Path, draft: &Taxonomy) -> Result<(), Failure> {
    if !out.exists() {
        return Ok(());
    }
    let current = read(out)?;
    if current.name != draft.name {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-TAXONOMY-NAME-MISMATCH",
                "taxonomy",
                "/name",
                "The approved taxonomy file in the configuration repository has another name than the draft.",
            )
            .with_detail(format!("the file is {}, the draft {}", current.name, draft.name)),
        ]));
    }
    if current.version >= draft.version {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-TAXONOMY-VERSION-NOT-NEWER",
                "taxonomy",
                "/version",
                "The approved taxonomy file already holds this version or a newer one.",
            )
            .with_detail(format!(
                "{}: the file has version {}, the draft {}",
                draft.name, current.version, draft.version
            )),
        ]));
    }
    Ok(())
}

/// Writes `text` to `path` through a temporary file in the same directory, so a reader never sees
/// half of it.
fn write_atomic(path: &Path, text: &str) -> Result<(), String> {
    let kind = |e: std::io::Error| e.kind().to_string();
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(kind)?;
    }
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".enrich-tmp");
    let temporary = PathBuf::from(temporary);
    std::fs::write(&temporary, text).map_err(kind)?;
    std::fs::rename(&temporary, path).map_err(|e| {
        let _ = std::fs::remove_file(&temporary);
        e.kind().to_string()
    })
}

/// Writes `text` to `path` unless a file is there. Whether this call wrote it.
fn write_new(path: &Path, text: &str) -> Result<bool, String> {
    use std::io::Write;
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => file
            .write_all(text.as_bytes())
            .map(|()| true)
            .map_err(|e| e.kind().to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e.kind().to_string()),
    }
}

/// The destination block of the Connection document, as the person wrote it, which a stub beside
/// the document repeats.
fn destination_block(documents: &Documents) -> Option<serde_json::Value> {
    let text = std::fs::read_to_string(documents.connection.as_ref()?).ok()?;
    let document: serde_json::Value = serde_saphyr::from_str(&text).ok()?;
    document
        .get("destination")
        .filter(|block| block.is_object())
        .cloned()
}

/// The `manifests` directory of the bundle that holds the Connection in `directory`: the one
/// beside the nearest directory named `connections` at or above it.
fn manifests_of(directory: &Path) -> Option<PathBuf> {
    let absolute = std::path::absolute(directory).ok()?;
    let connections = absolute.ancestors().find(|ancestor| {
        ancestor
            .file_name()
            .is_some_and(|name| name == "connections")
    })?;
    Some(connections.parent()?.join("manifests"))
}

/// Runs the command on `console` and returns its exit code. See the module documentation.
pub fn execute(args: &ApproveArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let draft = match read(&args.draft) {
        Ok(draft) => draft,
        Err(failure) => return refuse(console, json, &failure),
    };
    let valid = match validate::check(&args.documents.validate_args()) {
        Ok(valid) => valid,
        Err(failure) => return refuse(console, json, &failure),
    };
    let target = match select(&valid.block, args.operation.as_deref(), Some(&draft.name)) {
        Ok(target) => target,
        Err(failure) => return refuse(console, json, &failure),
    };
    let directory = valid
        .loaded
        .connection_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("."));
    let out = args
        .out
        .clone()
        .unwrap_or_else(|| directory.join(target.file));
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let approved = match runnel_enrich::approve_taxonomy(&draft, &args.by, &at) {
        Ok(approved) => approved,
        Err(found) => return refuse(console, json, &Failure(found)),
    };
    if let Err(failure) = check_out(&out, &draft) {
        return refuse(console, json, &failure);
    }

    let mut files = Vec::new();
    let mut backfill_id = None;
    if target.classification.on_version_change != VersionChange::NewItemsOnly {
        let destination = destination_block(&args.documents);
        let stub = match backfill::stub(&valid, &target, &approved, destination.as_ref()) {
            Ok(stub) => stub,
            Err(diagnostic) => return failed(console, json, diagnostic),
        };
        let Some(manifests) = manifests_of(&directory) else {
            return failed(
                console,
                json,
                write_failed(
                    &directory,
                    "the connection is not in a `connections` directory",
                ),
            );
        };
        let manifest = manifests.join(&stub.connection_id).join("manifest.yaml");
        for (path, text) in [
            (
                directory.join(format!("{}.yaml", stub.connection_id)),
                &stub.connection,
            ),
            (manifest, &stub.manifest),
        ] {
            if let Some(parent) = path.parent()
                && let Err(error) = std::fs::create_dir_all(parent)
            {
                return failed(
                    console,
                    json,
                    write_failed(&path, &error.kind().to_string()),
                );
            }
            match write_new(&path, text) {
                Ok(written) => {
                    files.push(json!({"path": path.display().to_string(), "written": written}))
                }
                Err(reason) => return failed(console, json, write_failed(&path, &reason)),
            }
        }
        backfill_id = Some(stub.connection_id);
    }
    if let Err(reason) = write_atomic(&out, &approved.to_yaml()) {
        return failed(console, json, write_failed(&out, &reason));
    }
    let by = approved.approved.as_ref().map_or("", |a| a.by.as_str());
    if json {
        console.out(
            &json!({
                "status": "approved",
                "name": approved.name,
                "version": approved.version,
                "approved_by": by,
                "approved_at": at,
                "file": out.display().to_string(),
                "backfill": backfill_id.as_ref().map(|id| json!({"connection_id": id, "files": files})),
            })
            .to_string(),
        );
        return EXIT_SUCCESS;
    }
    console.out(&format!(
        "Approved {}@{} as {by}: {}",
        approved.name,
        approved.version,
        out.display()
    ));
    if let Some(id) = &backfill_id {
        console.out(&format!("Backfill connection stub: {id}"));
        for file in &files {
            let state = if file["written"] == true {
                "written"
            } else {
                "kept"
            };
            console.out(&format!(
                "  {} ({state})",
                file["path"].as_str().unwrap_or("")
            ));
        }
    }
    EXIT_SUCCESS
}
