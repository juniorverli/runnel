//! `runnel inspect`: inspect a manifest or run record YAML/JSON file.
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Args;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};

#[derive(Args)]
pub(crate) struct InspectArgs {
    /// Path to a manifest, pipeline, or run record YAML/JSON file.
    #[arg(long, value_name = "PATH")]
    file: PathBuf,
}

pub(crate) fn inspect(args: InspectArgs, global_json: bool) -> ExitCode {
    let json = global_json;
    let Ok(bytes) = std::fs::read(&args.file) else {
        eprintln!(
            "RNL-INSPECT-READ-FAILED: cannot read {}",
            args.file.display()
        );
        return ExitCode::from(EXIT_NOT_STARTED);
    };
    let text = String::from_utf8_lossy(&bytes);
    let value: serde_json::Value = match serde_saphyr::from_str(&text) {
        Ok(v) => v,
        // The parser error can quote the document, which can hold a credential.
        Err(_) => {
            eprintln!("RNL-INSPECT-PARSE-FAILED: Document could not be parsed.");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    if value.get("kind").and_then(|v| v.as_str()) == Some("pipeline") {
        return inspect_pipeline(&args.file, json);
    }
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        let kind = value
            .get("kind")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        println!("kind: {kind}");
        if let Some(streams) = value.get("streams").and_then(|v| v.as_array()) {
            println!("streams: {}", streams.len());
            for s in streams {
                if let Some(name) = s.get("name").and_then(|v| v.as_str()) {
                    println!("  - {name}");
                }
            }
        }
        print_run_progress(&value);
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// What a run record says its run moved, in text. A record without `run_progress` was written
/// before the field existed, or by a destination that does not keep it: it prints nothing,
/// because its progress is unknown and `progress: false` would claim more.
fn print_run_progress(value: &serde_json::Value) {
    let Some(progress) = value.get("run_progress").and_then(|progress| {
        serde_json::from_value::<runnel_core::run_progress::RunProgress>(progress.clone()).ok()
    }) else {
        return;
    };
    println!("progress: {}", progress.progress);
    for stream in &progress.streams {
        println!("  - {}: {}", stream.stream, stream.reason.as_str());
    }
    for stream in &progress.empty {
        println!("Empty at the source: {stream}");
    }
}

/// A Pipeline goes through the loader, which refuses a literal credential, and only a redacted
/// summary is printed: the document itself is never echoed.
fn inspect_pipeline(file: &std::path::Path, json: bool) -> ExitCode {
    match super::load_pipeline(Some(file)) {
        Ok(loaded) => {
            let selected = loaded.report.selected_streams;
            // The config the load checked and a run reads: the manifest's `config_normalization`
            // applied, every value its schema marks secret redacted. A secret itself is a
            // reference; only the names of the references are shown.
            let config = &loaded.normalized_config;
            let secrets = secret_names(&loaded.pipeline_bytes);
            if json {
                let mut summary =
                    serde_json::json!({"kind": "pipeline", "selected_streams": selected});
                if !config.is_null() {
                    summary["config"] = config.clone();
                }
                if !secrets.is_empty() {
                    summary["secrets"] = serde_json::json!(secrets);
                }
                if !loaded.plan.quality().is_empty() {
                    summary["quality"] = super::quality::configured(&loaded);
                }
                println!("{summary}");
            } else {
                println!("kind: pipeline");
                println!("streams: {selected}");
                if !config.is_null() {
                    println!(
                        "config (normalized): {}",
                        serde_json::to_string(config).unwrap_or_default()
                    );
                }
                if !secrets.is_empty() {
                    println!("secrets: {}", secrets.join(", "));
                }
                for (stream, checks) in loaded
                    .plan
                    .quality()
                    .describe()
                    .as_object()
                    .into_iter()
                    .flatten()
                {
                    println!("quality {stream}: {checks}");
                }
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else {
                eprint!("{}", failure.stderr_text());
            }
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The names the Pipeline gives its secret references, never the references themselves.
fn secret_names(pipeline_bytes: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(pipeline_bytes);
    serde_saphyr::from_str::<serde_json::Value>(&text)
        .ok()
        .and_then(|pipeline| {
            pipeline
                .get("secrets")
                .and_then(serde_json::Value::as_object)
                .map(|secrets| secrets.keys().cloned().collect())
        })
        .unwrap_or_default()
}
