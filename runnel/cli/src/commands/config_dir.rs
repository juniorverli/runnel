//! Where the CLI finds the configuration bundle outside the image.
//!
//! A Pipeline document names its source manifest by id, and the bundle holds that manifest. The
//! CLI resolves a bare pipeline selector (`pokeapi`) against the configuration directory so that
//! an operator publishes pipelines once, under a control location, instead of keeping them in the
//! repository or in the image:
//!
//! - `$RUNNEL_CONFIG_DIR`, when set;
//! - otherwise `$XDG_CONFIG_HOME/runnel`;
//! - otherwise `~/.config/runnel`.
//!
//! The root mirrors the bucket's hidden area, `[<prefix>/]_runnel/`: it holds `config/` and
//! `control/`. The configuration bundle is `<root>/config/` with the same child names as the
//! bucket (`pipelines/`, `manifests/`); the runtime's local control area is `<root>/control/`,
//! with the same child names as `_runnel/control/`. A selector with a path (an absolute path, a
//! parent directory or a URI) is used as written, so local development and `gs://` bundles keep
//! working.
use std::path::{Path, PathBuf};

/// The environment variable that overrides the root (the local `_runnel/`).
pub(crate) const ENV: &str = runnel_core::product::env::CONFIG_DIR;

/// The folder of the Pipeline documents inside a configuration bundle: the one name both the
/// local resolver and the bucket snapshot read. `runnel pipeline create` writes the same name.
pub(crate) const PIPELINES: &str = "pipelines";

/// The local root, the analog of `[<prefix>/]_runnel/`, highest precedence first.
pub(crate) fn root() -> PathBuf {
    if let Some(dir) = std::env::var_os(ENV).filter(|value| !value.is_empty()) {
        return PathBuf::from(dir);
    }
    if let Some(dir) = std::env::var_os("XDG_CONFIG_HOME").filter(|value| !value.is_empty()) {
        return PathBuf::from(dir).join(runnel_core::product::CONFIG_DIRECTORY_NAME);
    }
    let home = std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_default();
    home.join(".config")
        .join(runnel_core::product::CONFIG_DIRECTORY_NAME)
}

/// Resolve a pipeline selector: a bare name is looked up in `<root>/config/pipelines/`, and
/// anything that already names a path is returned unchanged.
pub(crate) fn resolve_pipeline(selector: &Path) -> PathBuf {
    resolve_in(&root(), selector)
}

/// [`resolve_pipeline`] against an explicit configuration directory, for tests and for a caller
/// that already knows the root.
pub(crate) fn resolve_in(root: &Path, selector: &Path) -> PathBuf {
    if selector.components().count() != 1 {
        return selector.to_path_buf();
    }
    let directory = root
        .join(runnel_core::commit::hidden_area::CONFIG_DIR)
        .join(PIPELINES);
    let direct = directory.join(selector);
    if direct.is_file() {
        return direct;
    }
    // `runnel pipeline create` writes one directory per pipeline: pipelines/<id>/pipeline.yaml.
    let nested = direct.join("pipeline.yaml");
    if nested.is_file() {
        return nested;
    }
    if selector.extension().is_none() {
        for extension in ["yaml", "yml", "json"] {
            let candidate = direct.with_extension(extension);
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    selector.to_path_buf()
}

#[cfg(test)]
#[path = "../../tests/unit/commands/config_dir.rs"]
mod tests;
