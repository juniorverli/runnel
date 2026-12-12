//! `openapi-streams`: write the generated streams into a manifest, or check that it is current.
use clap::Parser;
use openapi_streams::select::Skip;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(
    name = "openapi-streams",
    about = "Generate manifest streams for the GET collection endpoints of an OpenAPI document"
)]
struct Cli {
    /// The OpenAPI or Swagger document, as JSON (a local file; this tool never fetches).
    #[arg(long)]
    spec: PathBuf,
    /// The curation file with the allow and deny lists.
    #[arg(long)]
    curation: PathBuf,
    /// The manifest to update between its generated-block markers.
    #[arg(long)]
    manifest: PathBuf,
    /// Write nothing; fail when the manifest differs from what would be written.
    #[arg(long)]
    check: bool,
    /// Also list every skipped GET operation with its reason.
    #[arg(long)]
    list_skipped: bool,
}

fn read(path: &PathBuf) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))
}

fn run(cli: &Cli) -> Result<bool, Vec<String>> {
    let spec = read(&cli.spec).map_err(|error| vec![error])?;
    let curation = String::from_utf8(read(&cli.curation).map_err(|error| vec![error])?)
        .map_err(|_| vec!["the curation file is not UTF-8".to_owned()])?;
    let manifest = String::from_utf8(read(&cli.manifest).map_err(|error| vec![error])?)
        .map_err(|_| vec!["the manifest is not UTF-8".to_owned()])?;
    let generated = openapi_streams::generate(&spec, &curation, &manifest)?;
    print!("{}", openapi_streams::report(&generated.selection));
    if cli.list_skipped {
        for (path, skip) in &generated.selection.skipped {
            let detail = match skip {
                Skip::RequiredParameter(name) => format!(" ({name})"),
                Skip::Denied(reason) => format!(" ({reason})"),
                _ => String::new(),
            };
            println!("skip {path}: {}{detail}", skip.label());
        }
    }
    let current = generated.manifest == manifest;
    if cli.check {
        return Ok(current);
    }
    if !current {
        std::fs::write(&cli.manifest, generated.manifest)
            .map_err(|error| vec![format!("{}: {error}", cli.manifest.display())])?;
    }
    Ok(true)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(&cli) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => {
            eprintln!(
                "{} is not current; run without --check",
                cli.manifest.display()
            );
            ExitCode::FAILURE
        }
        Err(errors) => {
            for error in errors {
                eprintln!("error: {error}");
            }
            ExitCode::from(2)
        }
    }
}
