//! The one place tests read a fixture that belongs to another crate.
//!
//! A path written relative to the reading file or to its `CARGO_MANIFEST_DIR` breaks when the
//! crate moves to another depth. Paths given here are relative to the workspace root, which is
//! found by walking up from this crate, so moving any crate (this one included) keeps them valid.

use std::path::{Path, PathBuf};

/// The file that marks the workspace root: Cargo writes exactly one, next to the root manifest.
const ROOT_MARKER: &str = "Cargo.lock";

/// The workspace root: the nearest ancestor of this crate that holds `Cargo.lock`.
///
/// # Panics
///
/// Panics when no ancestor holds the marker, which means the tests run outside the workspace.
pub fn workspace_root() -> PathBuf {
    let start = Path::new(env!("CARGO_MANIFEST_DIR"));
    start
        .ancestors()
        .find(|dir| dir.join(ROOT_MARKER).is_file())
        .unwrap_or_else(|| {
            panic!(
                "no {ROOT_MARKER} above {}: not a workspace",
                start.display()
            )
        })
        .to_path_buf()
}

/// The absolute path of `relative`, a path written from the workspace root.
pub fn path(relative: &str) -> PathBuf {
    workspace_root().join(relative)
}

/// The bytes of the fixture at `relative`, a path written from the workspace root.
///
/// # Panics
///
/// Panics with the resolved path when the file cannot be read.
pub fn read(relative: &str) -> Vec<u8> {
    let path = path(relative);
    std::fs::read(&path).unwrap_or_else(|error| panic!("fixture {}: {error}", path.display()))
}

/// The text of the fixture at `relative`, a path written from the workspace root.
///
/// # Panics
///
/// Panics with the resolved path when the file cannot be read or is not UTF-8.
pub fn read_to_string(relative: &str) -> String {
    let path = path(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("fixture {}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_root_holds_the_workspace_manifest() {
        let manifest = std::fs::read_to_string(workspace_root().join("Cargo.toml")).unwrap();
        assert!(manifest.contains("[workspace]"));
    }

    #[test]
    fn a_shared_fixture_is_read_from_the_root() {
        let text = read_to_string("runnel/core/tests/fixtures/record-metadata-v1.json");
        assert_eq!(
            text.as_bytes(),
            read("runnel/core/tests/fixtures/record-metadata-v1.json")
        );
        assert!(!text.is_empty());
    }
}
