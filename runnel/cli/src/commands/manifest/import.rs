//! `runnel manifest import`: derive a draft Runnel manifest from an OpenAPI 3 document.
use std::path::PathBuf;

#[derive(Clone, clap::ValueEnum)]
enum ImportFormat {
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

pub(super) fn run(args: ImportArgs) -> Result<(), String> {
    let report = |message: String| report_error(&args, message);
    match args.from {
        ImportFormat::Openapi => import_openapi(&args).map_err(report),
    }
}

fn report_error(args: &ImportArgs, message: String) -> String {
    if args.report_json {
        serde_json::json!({"status": "error", "message": message}).to_string()
    } else {
        message
    }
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
