//! Native destination-role operations.
use clap::Subcommand;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::PathBuf, process::ExitCode};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct DestinationArgs {
    #[command(subcommand)]
    command: DestinationCommand,
}

#[derive(Subcommand)]
enum DestinationCommand {
    /// List the destinations compiled into the catalog, and whether this build can run each.
    List,
    /// Describe one destination: its write modes, formats and every value its config_schema asks for.
    Describe {
        /// A destination id `destination list` shows.
        #[arg(value_name = "ID")]
        id: String,
    },
    /// Check access to the destination a Pipeline names, without publishing records.
    Check {
        /// The Pipeline document; the destination block it carries is the one checked.
        #[arg(long, required_unless_present = "destination")]
        pipeline: Option<PathBuf>,
        #[arg(long, default_value_t = 30)]
        timeout_seconds: u64,
        // Removed: a Destination document of its own. The hidden flag takes what an old invocation
        // gave, so it is refused with the new path and not with a usage error.
        #[arg(long, hide = true)]
        destination: Option<PathBuf>,
    },
    /// Removed: `runnel destination describe <id>` prints what a destination accepts.
    #[command(hide = true, disable_help_flag = true)]
    Spec {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

pub(crate) fn run(args: DestinationArgs, json: bool) -> ExitCode {
    match args.command {
        DestinationCommand::Spec { .. } => {
            super::moved("destination spec", "runnel destination describe <id>")
        }
        DestinationCommand::List => finish(list(json)),
        DestinationCommand::Describe { id } => finish(describe(&id, json)),
        DestinationCommand::Check {
            destination: Some(_),
            ..
        } => super::moved(
            "destination check --destination",
            "runnel destination check --pipeline <file>",
        ),
        DestinationCommand::Check {
            pipeline,
            timeout_seconds,
            ..
        } => match check_destination(
            pipeline.as_deref(),
            std::time::Duration::from_secs(timeout_seconds),
        ) {
            Ok(()) => {
                println!("{{\"status\":\"SUCCEEDED\"}}");
                ExitCode::from(EXIT_SUCCESS)
            }
            Err(refusal) => {
                eprint!("{}", runnel_core::diagnostic_stderr_text_of_lines(&refusal));
                ExitCode::from(EXIT_NOT_STARTED)
            }
        },
    }
}

fn finish(result: Result<(), String>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(line) => {
            eprint!("{}", runnel_core::diagnostic_stderr_text_of_lines(&line));
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The stability the manifest of `entry` declares, `stable` or `experimental`. A manifest that
/// declares none reads as `experimental`: the schema requires the field, so this is a defect of the
/// build, and the safe word is the one that does not promise.
fn stability_of(entry: &runnel_core::destinations::CatalogEntry) -> &'static str {
    match entry
        .manifest
        .get("stability")
        .and_then(serde_json::Value::as_str)
    {
        Some("stable") => "stable",
        _ => "experimental",
    }
}

/// Whether this build can run the destination type, and the Cargo feature to rebuild with when it
/// cannot (`None` when no feature provides it).
pub(crate) fn availability(destination_type: &str) -> (bool, Option<String>) {
    if runnel_core::destinations::registered(destination_type).is_some() {
        return (true, None);
    }
    let feature = runnel_core::destinations::not_compiled(destination_type).and_then(|message| {
        let mut parts = message.split('`');
        parts.next()?;
        parts.next().map(str::to_owned)
    });
    (false, feature)
}

fn list(json: bool) -> Result<(), String> {
    let entries: Vec<_> = runnel_core::destinations::catalog_ids()
        .into_iter()
        .filter_map(runnel_core::destinations::catalog_entry)
        .collect();
    if json {
        let destinations: Vec<serde_json::Value> = entries
            .iter()
            .map(|entry| {
                let (available, feature) = availability(&entry.connector);
                let mut item = serde_json::json!({
                    "id": entry.id,
                    "destination_type": entry.connector,
                    "available": available,
                    "stability": stability_of(entry),
                });
                if let Some(feature) = feature {
                    item["feature"] = serde_json::json!(feature);
                }
                item
            })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(
                &serde_json::json!({"schema_version": 1, "destinations": destinations})
            )
            .expect("a destination list serializes")
        );
        return Ok(());
    }
    println!("ID\tDESTINATION TYPE\tAVAILABLE\tSTABILITY");
    for entry in &entries {
        let (available, feature) = availability(&entry.connector);
        let state = match (available, feature) {
            (true, _) => "yes".to_owned(),
            (false, Some(feature)) => format!("no (cargo feature {feature})"),
            (false, None) => "no".to_owned(),
        };
        println!(
            "{}\t{}\t{state}\t{}",
            entry.id,
            entry.connector,
            stability_of(entry)
        );
    }
    Ok(())
}

fn describe(id: &str, json: bool) -> Result<(), String> {
    use super::values::{Role, text_of, values_of};
    let entry = runnel_core::destinations::catalog_entry(id).ok_or_else(|| {
        runnel_core::diagnostic_text_line(
            "RNL-MANIFEST-NOT-FOUND",
            "destination",
            "No destination has this id: run `runnel destination list` to see the ids.",
            "",
        )
    })?;
    let schema = entry
        .manifest
        .get("config_schema")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let values = values_of(&schema, Role::Destination);
    let (available, feature) = availability(&entry.connector);
    let list = |key: &str| {
        entry
            .manifest
            .get(key)
            .cloned()
            .unwrap_or(serde_json::json!([]))
    };
    let flag = |key: &str| {
        entry
            .manifest
            .get(key)
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    };
    if json {
        let mut described = serde_json::json!({
            "schema_version": 1,
            "role": "destination",
            "id": entry.id,
            "destination_type": entry.connector,
            "available": available,
            "stability": stability_of(&entry),
            "write_modes": list("write_modes"),
            "formats": list("formats"),
            "dual_source": flag("dual_source"),
            "cdc_supported": flag("cdc_supported"),
            "schema_drift": entry.manifest.get("schema_drift").cloned().unwrap_or(serde_json::Value::Null),
            "values": values.iter().map(|value| value.to_json()).collect::<Vec<_>>(),
        });
        if let Some(feature) = feature {
            described["feature"] = serde_json::json!(feature);
        }
        // The schema of the Destination document, for a validator or an agent that checks a
        // document before writing it; only a destination this build compiles has one.
        if let Some(specification) = runnel_core::destinations::specification(&entry.connector) {
            described["specification"] = specification;
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&described).expect("a destination description serializes")
        );
        return Ok(());
    }
    let words = |key: &str| {
        list(key)
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    };
    println!(
        "destination {} (type {}, {})",
        entry.id,
        entry.connector,
        match (available, &feature) {
            (true, _) => "available".to_owned(),
            (false, Some(feature)) => format!("not available: cargo feature {feature}"),
            (false, None) => "not available".to_owned(),
        }
    );
    println!("\nstability: {}", stability_of(&entry));
    println!("write modes: {}", words("write_modes"));
    println!("formats: {}", words("formats"));
    println!("dual source: {}", flag("dual_source"));
    println!("cdc supported: {}", flag("cdc_supported"));
    println!("\nvalues:");
    if values.is_empty() {
        println!("  none: the manifest asks for no value");
    }
    for value in &values {
        print!("{}", text_of(value));
    }
    Ok(())
}

/// Check access to the destination of a Pipeline. The Pipeline is loaded as `validate` loads
/// it, so its values are checked against both manifests before the adapter is asked; the adapter
/// then checks the merged destination and publishes nothing.
pub(crate) fn check_destination(
    pipeline: Option<&std::path::Path>,
    timeout: std::time::Duration,
) -> Result<(), String> {
    if timeout.is_zero() {
        return Err("RNL-DESTINATION-CHECK-DEADLINE".to_owned());
    }
    let loaded = super::load_pipeline(pipeline)
        .map_err(|failure| failure.to_string().trim_end().to_owned())?;
    let destination: serde_json::Value = serde_json::from_slice(&loaded.destination_bytes)
        .map_err(|_| "RNL-DESTINATION-CONFIG-INVALID".to_owned())?;
    let runtime = runnel_core::destinations::runtime(&loaded.destination_type)
        .ok_or_else(|| "RNL-DESTINATION-TYPE-UNAVAILABLE".to_owned())?;
    // Built only when the runtime asks for it; a runtime that needs no secrets never builds it.
    let secrets = || -> Result<Box<dyn runnel_core::execution::SecretBackend>, &'static str> {
        super::composition::secrets()
            .map(|secrets| Box::new(secrets) as _)
            .map_err(|_| "RNL-SECRET-BACKEND-UNAVAILABLE")
    };
    runtime
        .check(&destination, &secrets, timeout)
        .map_err(str::to_owned)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/destination/tests.rs"]
mod tests;
