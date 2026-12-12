use super::{
    Args, Policy, baseline_options_valid, coarse, component_at, default_runnel, file_digest,
    resolve_executable, sha256_hex, smoke_overrides, tooling_failure,
};
use clap::{Parser, ValueEnum};
use runnel_core::ManifestPolicy;
use serde_json::json;
use std::path::Path;

#[test]
fn every_policy_flag_maps_to_a_distinct_core_policy_and_the_two_sets_match() {
    let mapped: Vec<ManifestPolicy> = Policy::value_variants()
        .iter()
        .map(|policy| policy.core())
        .collect();
    assert_eq!(mapped.len(), ManifestPolicy::ALL.len());
    for policy in ManifestPolicy::ALL {
        assert!(mapped.contains(&policy), "{policy} has no flag");
    }
    for (index, policy) in mapped.iter().enumerate() {
        assert!(
            !mapped[..index].contains(policy),
            "{policy} is mapped twice"
        );
    }
    assert_eq!(Policy::Strict.core(), ManifestPolicy::Strict);
    assert_eq!(
        Policy::AllowAdaptations.core(),
        ManifestPolicy::AllowAdaptations
    );
}

#[test]
fn a_path_is_cut_to_where_not_what() {
    assert_eq!(
        coarse("/definitions/streams/orders/retriever"),
        "/definitions/streams"
    );
    assert_eq!(coarse("/streams/2"), "/streams/2");
    assert_eq!(coarse(""), "");
}

#[test]
fn a_path_names_the_type_of_the_component_it_points_at_through_references() {
    let manifest = json!({
        "definitions": {"requester": {"type": "HttpRequester"}},
        "streams": [{"retriever": {"requester": {"$ref": "#/definitions/requester"}}}]
    });
    assert_eq!(
        component_at(&manifest, "/streams/0/retriever/requester"),
        "HttpRequester"
    );
    assert_eq!(component_at(&manifest, "/streams/0/nothing"), "(none)");
}

#[test]
fn baseline_operations_reject_all_smoke_overrides_and_reports_disclose_them() {
    let args = Args::try_parse_from([
        "manifest-conformance",
        "--execute",
        "--baseline",
        "baseline.json",
    ])
    .unwrap();
    assert!(baseline_options_valid(&args, &smoke_overrides(|_| None)));
    for option in ["SMOKE_MODE", "SMOKE_RECORDS", "SMOKE_SCHEMA"] {
        let disclosed = smoke_overrides(|name| (name == option).then(|| "0".to_owned()));
        assert_eq!(disclosed[option], "0");
        assert!(!baseline_options_valid(&args, &disclosed), "{option}");
    }
}

#[test]
fn tooling_errors_are_distinct_from_refused_or_invalid_upstream_fixtures() {
    for code in ["TOOL-SPAWN", "TOOL-WRITE", "UNKNOWN"] {
        assert!(tooling_failure(Some(code)));
    }
    for code in [
        "TOOL-YAML",
        "FIXTURE-CONFIG-INVALID",
        "RNL-MANIFEST-UNSUPPORTED",
    ] {
        assert!(!tooling_failure(Some(code)));
    }
    assert!(!tooling_failure(None));
}

#[cfg(unix)]
#[test]
fn path_basename_resolution_invokes_and_hashes_the_same_executable() {
    use std::{os::unix::fs::PermissionsExt, path::Path, process::Command};
    let scratch = std::env::temp_dir().join(format!(
        "runnel-executable-resolution-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&scratch).unwrap();
    let binary = scratch.join("runnel-path-probe");
    let bytes = b"#!/bin/sh\nprintf 'resolved-probe'\n";
    std::fs::write(&binary, bytes).unwrap();
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::join_paths([&scratch]).unwrap();
    let resolved = resolve_executable(Path::new("runnel-path-probe"), Some(&path)).unwrap();
    assert_eq!(resolved, binary.canonicalize().unwrap());
    assert_eq!(
        Command::new(&resolved).output().unwrap().stdout,
        b"resolved-probe"
    );
    assert_eq!(file_digest(&resolved), Some(sha256_hex(bytes)));
    assert!(resolve_executable(Path::new("missing"), Some(&path)).is_none());
    std::fs::remove_dir_all(scratch).unwrap();
}

#[test]
fn the_default_runnel_binary_follows_the_cargo_target_directory() {
    assert_eq!(default_runnel(None), Path::new("target/debug/runnel"));
    assert_eq!(
        default_runnel(Some("".into())),
        Path::new("target/debug/runnel")
    );
    assert_eq!(
        default_runnel(Some("/shared/target".into())),
        Path::new("/shared/target/debug/runnel")
    );
}
