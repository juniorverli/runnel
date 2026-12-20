//! Companion executable lookup and verification (design P4).
//!
//! Every Runnel binary resolves another Runnel executable in the same order:
//! 1. The absolute path in `RUNNEL_<TOOL>_BIN` (`RUNNEL_BIN`, `RUNNEL_OPS_BIN`,
//!    `RUNNEL_TRANSFORM_BIN`, `RUNNEL_ENRICH_BIN`). When set, it is the only candidate.
//! 2. An executable file of the tool's name in the directory of the calling executable.
//!
//! `PATH` is never searched. Before running a companion with user documents, [`verify`] probes
//! `<tool> --version --json` and requires the same product and package version.
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Command;

/// Diagnostic code for an executable that fails the `--version --json` identity check.
pub const INCOMPATIBLE: &str = "RNL-COMPANION-INCOMPATIBLE";

/// A Runnel executable resolved by [`locate`] and verified by [`verify`].
#[derive(Clone, Copy, Debug)]
pub struct Tool {
    /// Environment variable holding an explicit absolute path to the executable.
    pub bin_env: &'static str,
    /// Executable base name (without platform suffix) and expected `product` identity.
    pub name: &'static str,
    /// Known subcommands of the tool, for suggesting direct invocations.
    pub subcommands: &'static [&'static str],
    /// Install guidance when no executable is found.
    pub install: &'static str,
}

/// The `runnel` extraction binary.
pub const RUNNEL: Tool = Tool {
    bin_env: runnel_core::product::env::BIN,
    name: runnel_core::product::binary::CLI,
    subcommands: &[],
    install: "Install `runnel` from the same release beside this executable, or set RUNNEL_BIN to its absolute path.",
};

/// The `runnel-ops` operator binary.
pub const RUNNEL_OPS: Tool = Tool {
    bin_env: runnel_core::product::env::OPS_BIN,
    name: runnel_core::product::binary::OPS,
    subcommands: &[
        "attachments",
        "export",
        "flat-parts",
        "gc",
        "history",
        "repartition",
        "completions",
        "help",
    ],
    install: "Install `runnel-ops` from the same release beside `runnel`, or set RUNNEL_OPS_BIN to its absolute path.",
};

/// Runnel Transform, the transform companion.
pub const TRANSFORM: Tool = Tool {
    bin_env: runnel_core::product::env::TRANSFORM_BIN,
    name: runnel_core::product::binary::TRANSFORM,
    subcommands: &["run", "serve", "develop", "validate", "completions", "help"],
    install: "Install `runnel-transform` from the same release beside `runnel`, or set RUNNEL_TRANSFORM_BIN to its absolute path.",
};

/// Runnel Enrich, the enrichment companion.
pub const ENRICH: Tool = Tool {
    bin_env: runnel_core::product::env::ENRICH_BIN,
    name: runnel_core::product::binary::ENRICH,
    subcommands: &[
        "run",
        "plan",
        "validate",
        "cache",
        "taxonomy",
        "completions",
        "help",
    ],
    install: "Install `runnel-enrich` from the same release beside `runnel`, or set RUNNEL_ENRICH_BIN to its absolute path.",
};

/// Where [`locate`] found the executable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocationSource {
    /// Explicit absolute path from `Tool::bin_env`.
    Env,
    /// Sibling file in the directory of the calling executable.
    Beside,
}

/// A resolved companion executable and how it was found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub path: PathBuf,
    pub source: LocationSource,
}

/// Locate `tool` using the current process's environment and executable path. Never searches `PATH`.
pub fn installed(tool: &Tool) -> Result<Located, String> {
    locate(
        tool,
        std::env::var_os(tool.bin_env),
        std::env::current_exe().ok().as_deref(),
    )
}

/// Locate `tool` from an explicit environment variable value or beside `current_exe`.
///
/// An environment variable that is set and non-empty is the only candidate: a relative or
/// non-executable path fails instead of falling back. `PATH` is never searched.
pub fn locate(
    tool: &Tool,
    env: Option<OsString>,
    current_exe: Option<&Path>,
) -> Result<Located, String> {
    if let Some(value) = env.filter(|value| !value.is_empty()) {
        let named = PathBuf::from(&value);
        if !named.is_absolute() {
            return Err(format!(
                "{} is {}, which is not an absolute path. Set it to the absolute path of the `{}` executable, or unset it to search beside the calling executable.\n",
                tool.bin_env,
                named.display(),
                tool.name
            ));
        }
        if !is_executable(&named) {
            return Err(format!(
                "{} names {}, which is not an executable file. Fix the path, or unset {} to search beside the calling executable.\n{}\n",
                tool.bin_env,
                named.display(),
                tool.bin_env,
                tool.install
            ));
        }
        return Ok(Located {
            path: named,
            source: LocationSource::Env,
        });
    }

    let file = file_name(tool);
    let beside = current_exe
        .and_then(Path::parent)
        .map(|dir| dir.join(&file));
    if let Some(beside) = beside.as_ref().filter(|candidate| is_executable(candidate)) {
        return Ok(Located {
            path: beside.clone(),
            source: LocationSource::Beside,
        });
    }

    let beside_text = beside.map_or_else(
        || "the directory of this executable is unknown".to_owned(),
        |path| path.display().to_string(),
    );
    Err(format!(
        "the `{}` executable was not found. Searched, in order:\n  1. {}: not set\n  2. beside caller: {beside_text}\n{}\n",
        tool.name, tool.bin_env, tool.install
    ))
}

/// Build a `Command` for a companion executable with serve authentication tokens stripped.
pub fn companion_command(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
    runnel_core::serve_auth::remove_serve_variables(&mut command);
    command
}

#[derive(serde::Deserialize)]
struct Identity {
    product: String,
    version: String,
}

/// Probe `program --version --json` and require the expected product and package version.
pub fn verify(tool: &Tool, program: &Path) -> Result<String, String> {
    let version = env!("CARGO_PKG_VERSION");
    let reason = match companion_command(program)
        .args(["--version", "--json"])
        .output()
    {
        Ok(output) if output.status.success() => {
            match serde_json::from_slice::<Identity>(&output.stdout) {
                Ok(id) if id.product == tool.name && id.version == version => {
                    return Ok(id.version);
                }
                Ok(id) => format!("reported {} {}", id.product, id.version),
                Err(_) => "returned no valid product and version".to_owned(),
            }
        }
        Ok(output) => format!("version probe exited with {}", output.status),
        Err(error) => format!("version probe failed: {error}"),
    };
    Err(format!(
        "{INCOMPATIBLE}: {} {reason}. Expected {} {version}. Install {} from the same release as runnel and set {} to its absolute path.",
        program.display(),
        tool.name,
        tool.name,
        tool.bin_env
    ))
}

/// Bounded output size kept from a quiet `<tool> validate` run.
const QUIET_OUTPUT_LIMIT: usize = 4096;

/// Outcome of an offline `<tool> validate` check.
pub enum ToolValidation {
    /// The tool is not installed; nothing was checked.
    Skipped(String),
    /// The tool accepted the documents.
    Passed,
    /// The tool refused the documents (bounded output).
    Failed(String),
}

/// Run `<tool> validate <args>...` quietly; missing executable is `Skipped`, never a failure.
pub fn validate_quietly(tool: &Tool, args: &[OsString]) -> ToolValidation {
    let located = match installed(tool) {
        Ok(located) => located,
        Err(message) => {
            return ToolValidation::Skipped(message.lines().next().unwrap_or("").to_owned());
        }
    };
    if let Err(message) = verify(tool, &located.path) {
        return ToolValidation::Failed(message);
    }
    validate_program(&located.path, args)
}

/// Run `program validate <args>...` with stdout/stderr captured and bounded.
pub fn validate_program(program: &Path, args: &[OsString]) -> ToolValidation {
    let mut command = companion_command(program);
    command.arg("validate").args(args);
    match command.output() {
        Ok(output) if output.status.success() => ToolValidation::Passed,
        Ok(output) => {
            let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
            text.push_str(&String::from_utf8_lossy(&output.stderr));
            let end = (0..=QUIET_OUTPUT_LIMIT.min(text.len()))
                .rev()
                .find(|index| text.is_char_boundary(*index))
                .unwrap_or(0);
            text.truncate(end);
            ToolValidation::Failed(text.trim().to_owned())
        }
        Err(error) => {
            ToolValidation::Skipped(format!("could not start {}: {error}", program.display()))
        }
    }
}

fn file_name(tool: &Tool) -> String {
    format!("{}{}", tool.name, std::env::consts::EXE_SUFFIX)
}

fn is_executable(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::PermissionsExt::mode(&metadata.permissions()) & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[cfg(test)]
#[path = "../tests/unit/companion/tests.rs"]
mod tests;
