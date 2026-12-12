//! `runnel manifest import`: convert a manifest written in another format to a Runnel manifest.
#[cfg(feature = "airbyte-import")]
use std::path::Path;
use std::path::PathBuf;

#[derive(Clone, clap::ValueEnum)]
enum ImportFormat {
    Airbyte,
    // An OpenAPI 3 document: a draft manifest of its GET operations, derived offline.
    Openapi,
}

#[derive(clap::Args)]
pub(crate) struct ImportArgs {
    /// Format of the input.
    #[arg(long, value_enum)]
    from: ImportFormat,
    /// Path to the file to convert.
    input: PathBuf,
    /// The `id` of the manifest written: a lowercase letter, then lowercase letters, digits,
    /// hyphens or underscores, at most 64 characters. Defaults to the name of the input file, or
    /// to the name of its directory when the file is named `manifest`.
    #[arg(long, value_parser = manifest_id)]
    id: Option<String>,
    /// Write the manifest YAML to this path instead of stdout.
    #[arg(short = 'o', long, visible_alias = "output")]
    out: Option<PathBuf>,
    /// Emit a JSON report to stderr, keeping stdout available for YAML.
    #[arg(long)]
    report_json: bool,
}

/// Accepts a manifest `id` as the manifest schema defines it.
fn manifest_id(value: &str) -> Result<String, String> {
    let mut characters = value.chars();
    let valid = value.len() <= 64
        && characters.next().is_some_and(|c| c.is_ascii_lowercase())
        && characters
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'));
    if valid {
        Ok(value.to_owned())
    } else {
        Err("a manifest id is a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters".to_owned())
    }
}

#[cfg(feature = "airbyte-import")]
/// The `id` an import without `--id` gives its manifest: the name of the input file without its
/// extension, or the name of its directory when the file is named `manifest`. `None` when neither
/// names the manifest.
fn default_id(input: &Path) -> Option<String> {
    let generic = |name: &str| name.eq_ignore_ascii_case("manifest");
    let stem = input.file_stem()?.to_str()?;
    if !generic(stem) {
        return Some(stem.to_owned());
    }
    // A bare `manifest.yaml` has no directory in its path: ask the file system for it.
    let absolute = std::fs::canonicalize(input).ok()?;
    let directory = absolute.parent()?.file_name()?.to_str()?;
    (!generic(directory)).then(|| directory.to_owned())
}

pub(super) fn run(args: ImportArgs) -> Result<(), String> {
    let report = |message: String| report_error(&args, message);
    match args.from {
        ImportFormat::Openapi => import_openapi(&args).map_err(report),
        ImportFormat::Airbyte => import_foreign_format(&args),
    }
}

fn report_error(args: &ImportArgs, message: String) -> String {
    if args.report_json {
        serde_json::json!({"status": "error", "message": message}).to_string()
    } else {
        message
    }
}

/// This build leaves the importer out: the format is refused before the input is read.
#[cfg(not(feature = "airbyte-import"))]
fn import_foreign_format(args: &ImportArgs) -> Result<(), String> {
    Err(report_error(
        args,
        "RNL-TYPE-NOT-COMPILED: the Airbyte importer is not compiled into this build. Rebuild with the airbyte-import feature."
            .to_owned(),
    ))
}

#[cfg(feature = "airbyte-import")]
fn import_foreign_format(args: &ImportArgs) -> Result<(), String> {
    let report = |message: String| report_error(args, message);
    let id = match args.id.clone().or_else(|| default_id(&args.input)) {
        Some(id) => id,
        None => {
            return Err(report(
                "RNL-IMPORT-ID-REQUIRED: the input file and its directory do not name the manifest; pass --id."
                    .to_owned(),
            ));
        }
    };
    let imported = runnel_core::native_manifest::import_airbyte_file(&args.input, &id);
    let manifest = imported.map_err(|failure| {
        if args.report_json {
            serde_json::json!({"status": "error", "diagnostics": failure.0}).to_string()
        } else {
            failure.to_string()
        }
    })?;
    let output = (|| {
        let yaml = super::serialize_yaml_clean(&manifest)?;
        if runnel_core::parse_config_yaml(yaml.as_bytes())
            .as_ref()
            .ok()
            != Some(&manifest)
        {
            return Err("RNL-MANIFEST-SERIALIZE-FAILED: the YAML written did not preserve the imported manifest.".to_owned());
        }
        super::write_or_print_manifest(&args.input, args.out.as_deref(), false, &yaml)
    })();
    output.map_err(report)?;
    if args.report_json {
        eprintln!(
            "{}",
            serde_json::json!({
                "status": "ok",
                "id": manifest["id"],
                "streams": manifest["streams"].as_array().unwrap().len(),
            })
        );
    }
    Ok(())
}

/// Derive a draft manifest from an OpenAPI 3 document, offline. What the draft could not carry over
/// goes to stderr, one `openapi gap:` line each, so stdout stays the manifest.
fn import_openapi(args: &ImportArgs) -> Result<(), String> {
    let (id, bytes, gaps) = super::openapi::bootstrap_manifest(&args.input, args.id.as_deref())?;
    for gap in &gaps {
        eprintln!("openapi gap: {gap}");
    }
    let yaml = String::from_utf8(bytes).map_err(|_| "the draft manifest is not text".to_owned())?;
    super::write_or_print_manifest(&args.input, args.out.as_deref(), false, &yaml)?;
    if args.report_json {
        eprintln!(
            "{}",
            serde_json::json!({"status": "ok", "id": id, "gaps": gaps.len()})
        );
    }
    Ok(())
}
