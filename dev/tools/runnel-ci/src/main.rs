use clap::{Parser, Subcommand};
use runnel_ci::{
    memory, memory_report, postman, provider_conformance, smoke,
    support::{self, Result},
};
use std::{
    fs,
    io::{self, Read},
    path::PathBuf,
};

#[derive(Parser)]
#[command(about = "Runnel CI evidence gates and release fixture helpers")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Plan provider conformance or run bounded host-only fixture scenarios.
    ProviderConformance {
        #[command(subcommand)]
        kind: ProviderKind,
    },
    /// Validate cgroup evidence. Exit 0 pass, 1 evidence failure, 2 invalid arguments.
    Memory {
        evidence: PathBuf,
        #[arg(long)]
        limit_mib: u64,
        #[arg(long)]
        margin_mib: Option<u64>,
        #[arg(long, default_value_t = 40)]
        pages: u64,
    },
    /// Print the release numbers page (markdown) from memory `summary.json` files.
    MemoryReport {
        #[arg(long = "evidence", required = true)]
        evidence: Vec<PathBuf>,
        #[arg(long = "binary")]
        binary: Vec<String>,
        #[arg(long)]
        release: String,
        #[arg(long = "run-url")]
        run_url: String,
    },
    /// Validate exact Postman harnesses, cases, requests and clean shutdown.
    Postman {
        evidence: PathBuf,
        expected: PathBuf,
    },
    /// Print a validated loopback address from a listening event, or nothing yet.
    PostmanAddress { events: PathBuf },
    /// Require one selected test to run and pass, with zero failed or ignored.
    VerifyHarness { log: PathBuf },
    /// Locate exactly one compiler-artifact executable in Cargo JSON output.
    CargoExecutable {
        #[arg(long)]
        target: String,
        #[arg(long)]
        log: Option<PathBuf>,
        #[arg(long)]
        copy_to: Option<PathBuf>,
        #[arg(long)]
        workspace_root: Option<PathBuf>,
    },
    /// Print a dotted JSON field from a file, or stdin when file is '-'.
    JsonGet {
        file: String,
        field: String,
        #[arg(long)]
        optional: bool,
    },
    /// Serialize a smoke scenario without interpolating JSON in shell.
    SmokeRecord {
        scenario: String,
        status: String,
        detail: String,
    },
    SmokeEvidence {
        rows: PathBuf,
        output: PathBuf,
        owner: String,
        scenarios: String,
    },
    /// Read-only discovery of smoke-owned table identities; never deletes resources.
    SmokeOwnedTables {
        project: String,
        dataset: String,
        location: String,
        prefix: String,
        bucket: String,
        owner: String,
        #[arg(default_value = "all")]
        selection: String,
    },
    /// Write loopback-only smoke documents.
    SmokeDocuments {
        work: PathBuf,
        port: u16,
        bucket: String,
        prefix: String,
        project: String,
        dataset: String,
        location: String,
        table_prefix: String,
    },
    /// Serve fixed fixture data over loopback TLS; no provider client.
    SmokeServer { work: PathBuf },
}
#[derive(Subcommand)]
enum ProviderKind {
    Host {
        #[arg(long, required = true)]
        scenario: Vec<String>,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        evidence: Option<PathBuf>,
    },
    Native {
        #[arg(long)]
        provider: String,
        #[arg(long, required = true)]
        scenario: Vec<String>,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        evidence: Option<PathBuf>,
    },
}
fn run(command: Command) -> Result<bool> {
    match command {
        Command::ProviderConformance { kind } => match kind {
            ProviderKind::Host {
                scenario,
                dry_run,
                evidence,
            } => {
                let plan = provider_conformance::host_plan(&scenario)?;
                if dry_run {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&plan).map_err(|e| e.to_string())?
                    );
                    Ok(true)
                } else {
                    let evidence =
                        evidence.ok_or("provider conformance refused: --evidence is required")?;
                    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
                    provider_conformance::run_host(&root, &scenario, &evidence)
                }
            }
            ProviderKind::Native {
                provider,
                scenario,
                dry_run,
                evidence,
            } => {
                let env = std::env::vars_os()
                    .filter_map(|(key, value)| {
                        Some((key.into_string().ok()?, value.into_string().ok()?))
                    })
                    .collect();
                let plan = provider_conformance::native_plan(&provider, &scenario, &env)?;
                if dry_run {
                    if evidence.is_some() {
                        return Err(
                            "provider conformance refused: dry-run does not write evidence".into(),
                        );
                    }
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&plan).map_err(|e| e.to_string())?
                    );
                    Ok(true)
                } else {
                    provider_conformance::execute_native_disabled()
                }
            }
        },
        Command::Memory {
            evidence,
            limit_mib,
            margin_mib,
            pages,
        } => memory::verify(
            &evidence,
            limit_mib,
            margin_mib,
            pages,
            include_str!("../../../scripts/memory-gate-workloads.tsv"),
        ),
        Command::MemoryReport {
            evidence,
            binary,
            release,
            run_url,
        } => {
            print!(
                "{}",
                memory_report::from_files(&evidence, &binary, &release, &run_url)?
            );
            Ok(true)
        }
        Command::Postman { evidence, expected } => postman::verify(&evidence, &expected),
        Command::VerifyHarness { log } => {
            let passed = postman::exact_harness(&support::read(&log)?);
            if !passed {
                eprintln!(
                    "exactly one selected test must run and pass; zero failed/ignored required"
                );
            }
            Ok(passed)
        }
        Command::PostmanAddress { events } => {
            if let Some(address) = postman::address(&events)? {
                println!("{address}");
            }
            Ok(true)
        }
        Command::CargoExecutable {
            target,
            log,
            copy_to,
            workspace_root,
        } => {
            let mut input = String::new();
            if let Some(log) = log {
                input = support::read(&log)?;
            } else {
                io::stdin()
                    .read_to_string(&mut input)
                    .map_err(|e| e.to_string())?;
            }
            let mut paths = Vec::new();
            for line in input.lines() {
                let message: serde_json::Value = match serde_json::from_str(line) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                if message["reason"] == "compiler-artifact"
                    && message["target"]["name"] == target
                    && let Some(path) = message["executable"].as_str()
                {
                    let path = if let (Some(root), Some(relative)) =
                        (&workspace_root, path.strip_prefix("/workspace/"))
                    {
                        root.join(relative)
                    } else {
                        path.into()
                    };
                    if !paths.contains(&path) {
                        paths.push(path);
                    }
                }
            }
            if paths.len() != 1 {
                return Err(format!(
                    "expected exactly one `{target}` executable in build output, found {}",
                    paths.len()
                ));
            }
            if let Some(destination) = copy_to {
                fs::copy(&paths[0], destination).map_err(|e| e.to_string())?;
            } else {
                println!("{}", paths[0].display());
            }
            Ok(true)
        }
        Command::JsonGet {
            file,
            field,
            optional,
        } => {
            let value = if file == "-" {
                support::stdin_json()
            } else {
                support::json(&PathBuf::from(file))
            };
            match value.and_then(|v| {
                support::field(&v, &field)
                    .map(support::display)
                    .ok_or_else(|| format!("missing JSON field {field}"))
            }) {
                Ok(value) => println!("{value}"),
                Err(_) if optional => (),
                Err(error) => return Err(error),
            }
            Ok(true)
        }
        Command::SmokeRecord {
            scenario,
            status,
            detail,
        } => {
            println!(
                "{}",
                serde_json::json!({"scenario":scenario,"status":status,"detail":detail})
            );
            Ok(true)
        }
        Command::SmokeEvidence {
            rows,
            output,
            owner,
            scenarios,
        } => {
            smoke::evidence(&rows, &output, &owner, &scenarios)?;
            Ok(true)
        }
        Command::SmokeOwnedTables {
            project,
            dataset,
            location,
            prefix,
            bucket,
            owner,
            selection,
        } => {
            for table in smoke::owned_tables(
                &project, &dataset, &location, &prefix, &bucket, &owner, &selection,
            )? {
                println!("{table}");
            }
            Ok(true)
        }
        Command::SmokeDocuments {
            work,
            port,
            bucket,
            prefix,
            project,
            dataset,
            location,
            table_prefix,
        } => {
            smoke::documents(
                &work,
                port,
                &bucket,
                &prefix,
                &project,
                &dataset,
                &location,
                &table_prefix,
            )?;
            Ok(true)
        }
        Command::SmokeServer { work } => {
            smoke::serve(&work)?;
            Ok(true)
        }
    }
}
fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    match run(cli.command) {
        Ok(true) => std::process::ExitCode::SUCCESS,
        Ok(false) => std::process::ExitCode::from(1),
        Err(error) => {
            eprintln!("runnel-ci: {error}");
            std::process::ExitCode::from(if error.starts_with("provider conformance refused:") {
                64
            } else if error.starts_with("invalid memory arguments:") {
                2
            } else {
                1
            })
        }
    }
}
