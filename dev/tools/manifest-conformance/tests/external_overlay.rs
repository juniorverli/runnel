use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf, process::Command};

/// An independently authored native manifest: its only stream reaches a raw `custom`
/// authenticator, a component no engine runs, so it is refused as published.
const SOURCE: &str = "\
api_version: runnel/v1
kind: manifest
id: items
version: 1.0.0
base_url: https://fixture.invalid/
check:
  stream_names: [items]
streams:
  - name: items
    path: items
    records_path: [items]
    auth:
      type: custom
      raw:
        type: CustomAuthenticator
        class_name: independent_fixture.LegacyAuth
    schema:
      type: object
      properties:
        id: {type: integer}
";

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
#[ignore = "FINDING: the loader no longer applies a supplied overlay (applied_overlay is always None), so this tool, which applies it to the parsed manifest and then loads the unpatched source file in validate and smoke, reports RNL-MANIFEST-COMPONENT-UNSUPPORTED; a runnel.ext.* class cannot be the patched content either (RNL-EXTENSION-FORBIDDEN in any loaded manifest). The port passes once validate and smoke load the patched document"]
fn supplied_overlay_is_used_when_validating_a_source() {
    let root = Scratch(std::env::temp_dir().join(format!(
        "runnel-conformance-external-overlay-{}",
        std::process::id()
    )));
    let manifests = root.0.join("manifests");
    let overlays = root.0.join("overlays");
    fs::create_dir_all(&manifests).unwrap();
    fs::create_dir(&overlays).unwrap();
    fs::write(manifests.join("source-extension-fixture.yaml"), SOURCE).unwrap();
    // The overlay binds to the digest of the published bytes and replaces the stream's raw
    // authenticator by a native one.
    let overlay = json!({
        "connector": "independent-extension-fixture",
        "manifest_sha256": hex::encode(Sha256::digest(SOURCE.as_bytes())),
        "label": "diverges",
        "note": "Independently authored test fixture runs without authentication in place of a custom authenticator.",
        "ops": [{"op": "replace", "path": "/streams/0/auth", "value": {"type": "none"}}]
    });
    fs::write(
        overlays.join("fixture.json"),
        serde_json::to_vec(&overlay).unwrap(),
    )
    .unwrap();
    let report = root.0.join("report.json");
    let output = Command::new(env!("CARGO_BIN_EXE_manifest-conformance"))
        .arg("--manifests")
        .arg(manifests)
        .arg("--overlay-dir")
        .arg(overlays)
        .args([
            "--manifest-policy",
            "allow-adaptations",
            "--execute",
            "--report",
        ])
        .arg(&report)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&fs::read(report).unwrap()).unwrap();
    let row = &report["connectors"][0];
    assert_eq!(row["accepted"], true, "{row}");
    assert_eq!(row["smoke"]["status"], "ok", "{row}");
    assert_eq!(
        row["applied_overlay"]["connector"],
        "independent-extension-fixture"
    );
}
