use super::*;
use std::collections::BTreeMap;

/// A scratch bundle that is removed when the test ends.
struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("runnel-pull-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn manifest(&self, id: &str) -> PathBuf {
        self.0.join("manifests").join(id).join("manifest.yaml")
    }

    fn put(&self, id: &str, text: &str) {
        let path = self.manifest(id);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const BASE: &str = "https://mirror.example/sources";
/// The sidecar of the two-file version `pairs` below.
const SIDECAR: &[u8] = b"\x0a\x05descriptor-bytes";
const OLD: &[u8] = b"api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.1.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const NEW: &[u8] = b"api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.2.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const LATER: &[u8] = b"api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.3.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";

fn index_text() -> Vec<u8> {
    let entry = |version: &str, bytes: &[u8], min_runnel: &str| {
        json!({
            "version": version,
            "min_runnel": min_runnel,
            "date": "2026-12-18",
            "files": [{
                "path": format!("items/{version}/manifest.yaml"),
                "sha256": sha256_hex(bytes),
            }],
        })
    };
    serde_json::to_vec(&json!({
        "schema_version": 1,
        "sources": {"items": {"versions": [
            entry("0.1.0", OLD, "0.1.0"),
            entry("0.2.0", NEW, "0.1.8"),
            entry("0.3.0", LATER, "9.0.0"),
        ]}},
    }))
    .unwrap()
}

type Answers = BTreeMap<String, Result<Vec<u8>, FetchFault>>;

fn mirror() -> Answers {
    let mut answers = Answers::new();
    answers.insert(format!("{BASE}/index.json"), Ok(index_text()));
    answers.insert(
        format!("{BASE}/items/0.1.0/manifest.yaml"),
        Ok(OLD.to_vec()),
    );
    answers.insert(
        format!("{BASE}/items/0.2.0/manifest.yaml"),
        Ok(NEW.to_vec()),
    );
    answers.insert(
        format!("{BASE}/items/0.3.0/manifest.yaml"),
        Ok(LATER.to_vec()),
    );
    answers
}

fn pull_from(
    answers: &Answers,
    argument: &str,
    bundle: &Bundle,
    replace: bool,
) -> Result<Pulled, Refusal> {
    let request = Request::parse(argument)?;
    let fetch = |url: &str, _limit: usize| match answers.get(url) {
        Some(Ok(bytes)) => Ok(bytes.clone()),
        Some(Err(FetchFault::Status(status))) => Err(FetchFault::Status(*status)),
        Some(Err(FetchFault::TooLarge)) => Err(FetchFault::TooLarge),
        _ => Err(FetchFault::Unreachable),
    };
    pull(
        &request,
        &bundle.0,
        replace,
        BASE,
        Version::parse("0.1.8").unwrap(),
        &fetch,
    )
}

fn code(result: Result<Pulled, Refusal>) -> &'static str {
    result.unwrap_err().code
}

#[test]
fn a_request_is_an_id_with_an_optional_version() {
    let plain = Request::parse("items").unwrap();
    assert_eq!((plain.id.as_str(), plain.version), ("items", None));
    let pinned = Request::parse("items@0.2.0").unwrap();
    assert_eq!(pinned.version, Version::parse("0.2.0"));
    for refused in [
        "",
        "@0.1.0",
        "items@",
        "items@latest",
        "Items",
        "a/b",
        "items@0.1",
        "--dir=/",
    ] {
        assert_eq!(
            Request::parse(refused).unwrap_err().code,
            "RNL-SOURCE-PULL-ARGUMENT-INVALID",
            "{refused:?}"
        );
    }
}

#[test]
fn the_default_base_is_the_main_branch_and_the_variable_overrides_it() {
    let default = base_url(None);
    assert_eq!(
        default,
        "https://raw.githubusercontent.com/juniorverli/runnel/main/sources"
    );
    assert!(
        !default.contains(env!("CARGO_PKG_VERSION")),
        "a manifest version does not follow the Runnel release"
    );
    assert_eq!(base_url(Some("")), default);
    assert_eq!(base_url(Some("  ")), default);
    assert_eq!(
        base_url(Some("http://127.0.0.1:9/m/")),
        "http://127.0.0.1:9/m"
    );
}

#[test]
fn without_a_version_the_newest_supported_one_is_pulled() {
    let bundle = Bundle::new();
    let pulled = pull_from(&mirror(), "items", &bundle, false).unwrap();
    assert_eq!(pulled.version, "0.2.0", "0.3.0 needs a newer binary");
    assert_eq!(pulled.manifest_path(), "manifests/items/manifest.yaml");
    assert!(!pulled.replaced && !pulled.unchanged);
    assert_eq!(fs::read(bundle.manifest("items")).unwrap(), NEW);
    assert_eq!(pulled.files[0].sha256, sha256_hex(NEW));
}

#[test]
fn a_pinned_version_is_pulled_even_when_it_is_not_the_newest() {
    let bundle = Bundle::new();
    let pulled = pull_from(&mirror(), "items@0.1.0", &bundle, false).unwrap();
    assert_eq!(pulled.version, "0.1.0");
    assert_eq!(fs::read(bundle.manifest("items")).unwrap(), OLD);
}

#[test]
fn a_version_the_binary_does_not_support_is_refused_and_nothing_is_written() {
    let bundle = Bundle::new();
    assert_eq!(
        code(pull_from(&mirror(), "items@0.3.0", &bundle, false)),
        "RNL-SOURCE-PULL-VERSION-UNSUPPORTED"
    );
    assert!(!bundle.manifest("items").exists());
}

#[test]
fn an_id_with_no_supported_version_is_refused() {
    let bundle = Bundle::new();
    let mut answers = mirror();
    let only_later = serde_json::to_vec(&json!({
        "schema_version": 1,
        "sources": {"items": {"versions": [{
            "version": "0.3.0",
            "min_runnel": "9.0.0",
            "date": "2026-12-18",
            "files": [{"path": "items/0.3.0/manifest.yaml", "sha256": sha256_hex(LATER)}],
        }]}},
    }))
    .unwrap();
    answers.insert(format!("{BASE}/index.json"), Ok(only_later));
    assert_eq!(
        code(pull_from(&answers, "items", &bundle, false)),
        "RNL-SOURCE-PULL-VERSION-UNSUPPORTED"
    );
}

#[test]
fn an_unknown_id_and_an_unknown_version_have_their_own_codes() {
    let bundle = Bundle::new();
    assert_eq!(
        code(pull_from(&mirror(), "nothing", &bundle, false)),
        "RNL-SOURCE-PULL-ID-UNKNOWN"
    );
    let refusal = pull_from(&mirror(), "items@0.9.9", &bundle, false).unwrap_err();
    assert_eq!(refusal.code, "RNL-SOURCE-PULL-VERSION-UNKNOWN");
    assert!(
        refusal.message.contains("0.1.0, 0.2.0, 0.3.0"),
        "{}",
        refusal.message
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn a_file_that_does_not_match_the_index_is_never_written() {
    let bundle = Bundle::new();
    let mut answers = mirror();
    answers.insert(
        format!("{BASE}/items/0.2.0/manifest.yaml"),
        Ok(
            b"api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.2.0\n# tampered\n"
                .to_vec(),
        ),
    );
    assert_eq!(
        code(pull_from(&answers, "items", &bundle, false)),
        "RNL-SOURCE-PULL-HASH-MISMATCH"
    );
    assert!(!bundle.0.join("manifests").exists(), "nothing was created");
    // The same refusal applies when the bundle already holds a manifest and --replace is given.
    bundle.put("items", "kept\n");
    assert_eq!(
        code(pull_from(&answers, "items", &bundle, true)),
        "RNL-SOURCE-PULL-HASH-MISMATCH"
    );
    assert_eq!(
        fs::read_to_string(bundle.manifest("items")).unwrap(),
        "kept\n"
    );
}

#[test]
fn a_network_failure_a_status_and_an_oversized_answer_have_their_own_codes() {
    let bundle = Bundle::new();
    assert_eq!(
        code(pull_from(&Answers::new(), "items", &bundle, false)),
        "RNL-SOURCE-PULL-OFFLINE"
    );
    let mut answers = mirror();
    answers.insert(format!("{BASE}/index.json"), Err(FetchFault::Status(404)));
    assert_eq!(
        code(pull_from(&answers, "items", &bundle, false)),
        "RNL-SOURCE-PULL-HTTP-STATUS"
    );
    let mut answers = mirror();
    answers.insert(
        format!("{BASE}/items/0.2.0/manifest.yaml"),
        Err(FetchFault::TooLarge),
    );
    assert_eq!(
        code(pull_from(&answers, "items", &bundle, false)),
        "RNL-SOURCE-PULL-RESPONSE-TOO-LARGE"
    );
    let mut answers = mirror();
    answers.remove(&format!("{BASE}/items/0.2.0/manifest.yaml"));
    assert_eq!(
        code(pull_from(&answers, "items", &bundle, false)),
        "RNL-SOURCE-PULL-OFFLINE"
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn an_index_that_is_not_an_index_is_refused() {
    let bundle = Bundle::new();
    let mut answers = mirror();
    answers.insert(format!("{BASE}/index.json"), Ok(b"<html>".to_vec()));
    assert_eq!(
        code(pull_from(&answers, "items", &bundle, false)),
        "RNL-SOURCE-PULL-INDEX-INVALID"
    );
}

#[test]
fn replacing_a_manifest_needs_replace_and_names_both_versions() {
    let bundle = Bundle::new();
    bundle.put("items", std::str::from_utf8(OLD).unwrap());
    let refusal = pull_from(&mirror(), "items", &bundle, false).unwrap_err();
    assert_eq!(refusal.code, "RNL-SOURCE-PULL-REPLACE-REQUIRED");
    assert!(
        refusal.message.contains("version 0.1.0"),
        "{}",
        refusal.message
    );
    assert!(
        refusal.message.contains("pulling 0.2.0"),
        "{}",
        refusal.message
    );
    assert!(refusal.message.contains("--replace"), "{}", refusal.message);
    assert_eq!(fs::read(bundle.manifest("items")).unwrap(), OLD);

    let pulled = pull_from(&mirror(), "items", &bundle, true).unwrap();
    assert!(pulled.replaced && !pulled.unchanged);
    assert_eq!(pulled.previous_version.as_deref(), Some("0.1.0"));
    assert_eq!(fs::read(bundle.manifest("items")).unwrap(), NEW);
    assert_eq!(
        pulled.text(),
        "replaced items 0.1.0 with 0.2.0 in manifests/items/manifest.yaml"
    );
    let leftovers: Vec<_> = fs::read_dir(bundle.manifest("items").parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(leftovers.len(), 1, "no temporary file stays: {leftovers:?}");
}

#[test]
fn a_manifest_with_no_version_is_replaced_with_replace() {
    let bundle = Bundle::new();
    bundle.put("items", "not a manifest\n");
    let refusal = pull_from(&mirror(), "items", &bundle, false).unwrap_err();
    assert!(
        refusal.message.contains("no version"),
        "{}",
        refusal.message
    );
    let pulled = pull_from(&mirror(), "items", &bundle, true).unwrap();
    assert_eq!(pulled.previous_version, None);
    assert!(pulled.replaced);
}

#[test]
fn the_same_bytes_are_left_alone_and_need_no_replace() {
    let bundle = Bundle::new();
    bundle.put("items", std::str::from_utf8(NEW).unwrap());
    let before = fs::metadata(bundle.manifest("items"))
        .unwrap()
        .modified()
        .unwrap();
    let pulled = pull_from(&mirror(), "items", &bundle, false).unwrap();
    assert!(pulled.unchanged && !pulled.replaced);
    assert!(pulled.text().contains("nothing was written"));
    assert_eq!(
        fs::metadata(bundle.manifest("items"))
            .unwrap()
            .modified()
            .unwrap(),
        before
    );
}

#[test]
fn the_report_names_what_was_pulled() {
    let bundle = Bundle::new();
    let pulled = pull_from(&mirror(), "items@0.2.0", &bundle, false).unwrap();
    assert_eq!(
        pulled.to_json(),
        json!({
            "schema_version": 1,
            "id": "items",
            "version": "0.2.0",
            "files": [{"path": "manifests/items/manifest.yaml", "sha256": sha256_hex(NEW)}],
            "replaced": false,
            "previous_version": null,
            "unchanged": false,
        })
    );
    assert_eq!(
        pulled.text(),
        "pulled items 0.2.0 into manifests/items/manifest.yaml"
    );
}

#[cfg(unix)]
#[test]
fn a_link_in_the_manifest_path_is_refused() {
    let bundle = Bundle::new();
    let elsewhere = Bundle::new();
    fs::create_dir(bundle.0.join("manifests")).unwrap();
    std::os::unix::fs::symlink(&elsewhere.0, bundle.0.join("manifests").join("items")).unwrap();
    assert_eq!(
        code(pull_from(&mirror(), "items", &bundle, true)),
        "RNL-SOURCE-PULL-WRITE-FAILED"
    );
    assert_eq!(fs::read_dir(&elsewhere.0).unwrap().count(), 0);
}

#[test]
fn a_failure_event_names_the_code_and_the_request_and_no_address() {
    let refusal = Request::parse("items@0.9.9").and_then(|request| {
        let bundle = Bundle::new();
        let fetch =
            |_: &str, _: usize| -> Result<Vec<u8>, FetchFault> { Err(FetchFault::Unreachable) };
        pull(
            &request,
            &bundle.0,
            false,
            BASE,
            Version::parse("0.1.8").unwrap(),
            &fetch,
        )
        .map(|_| ())
    });
    let refusal = refusal.unwrap_err();
    let request = Request::parse("items@0.9.9").unwrap();
    let event = failure_event(Some(&request), &refusal);
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], "runnel_source_pull_failed");
    assert_eq!(event["code"], "RNL-SOURCE-PULL-OFFLINE");
    assert_eq!(event["source_id"], "items");
    assert_eq!(event["source_version"], "0.9.9");
    assert!(!event.to_string().contains("mirror.example"));
    let unparsed = failure_event(None, &Request::parse("A").unwrap_err());
    assert_eq!(unparsed["source_id"], serde_json::Value::Null);
}

#[test]
fn only_a_loopback_mirror_may_use_plain_http() {
    assert!(is_loopback("http://127.0.0.1:8080/index.json"));
    assert!(is_loopback("http://localhost/index.json"));
    assert!(is_loopback("http://[::1]:9/x"));
    assert!(!is_loopback("http://example.com/index.json"));
    assert!(!is_loopback("http://127.0.0.1.example.com/index.json"));
    assert!(!is_loopback("http://user@127.0.0.1/index.json"));
    assert_eq!(
        download("http://example.com/x", 10, true),
        Err(FetchFault::Unreachable)
    );
    assert_eq!(
        download("http://127.0.0.1:9/x", 10, false),
        Err(FetchFault::Unreachable)
    );
}

/// A mirror whose id `pairs` has one version of two files: its manifest and a descriptor.
fn pairs_mirror() -> Answers {
    let manifest: &[u8] = b"api_version: runnel/v1\nkind: manifest\nid: pairs\nversion: 0.1.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
    let index = serde_json::to_vec(&json!({
        "schema_version": 1,
        "sources": {"pairs": {"versions": [{
            "version": "0.1.0",
            "min_runnel": "0.1.0",
            "date": "2026-12-18",
            "files": [
                {"path": "pairs/0.1.0/pairs.pb", "sha256": sha256_hex(SIDECAR)},
                {"path": "pairs/0.1.0/manifest.yaml", "sha256": sha256_hex(manifest)},
            ],
        }]}},
    }))
    .unwrap();
    let mut answers = Answers::new();
    answers.insert(format!("{BASE}/index.json"), Ok(index));
    answers.insert(
        format!("{BASE}/pairs/0.1.0/manifest.yaml"),
        Ok(manifest.to_vec()),
    );
    answers.insert(format!("{BASE}/pairs/0.1.0/pairs.pb"), Ok(SIDECAR.to_vec()));
    answers
}

#[test]
fn every_file_of_a_version_is_written_and_the_manifest_leads_the_report() {
    let bundle = Bundle::new();
    let pulled = pull_from(&pairs_mirror(), "pairs", &bundle, false).unwrap();
    let paths: Vec<&str> = pulled.files.iter().map(|file| file.path.as_str()).collect();
    assert_eq!(
        paths,
        ["manifests/pairs/manifest.yaml", "manifests/pairs/pairs.pb"]
    );
    assert_eq!(
        fs::read(bundle.0.join("manifests/pairs/pairs.pb")).unwrap(),
        SIDECAR
    );
    assert!(bundle.manifest("pairs").is_file());
    assert_eq!(
        pulled.text(),
        "pulled pairs 0.1.0 into manifests/pairs/manifest.yaml with pairs.pb"
    );
    let leftovers: Vec<_> = fs::read_dir(bundle.0.join("manifests/pairs"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(leftovers.len(), 2, "no temporary file stays: {leftovers:?}");
}

#[test]
fn one_file_that_does_not_verify_stops_the_pull_before_any_file_is_written() {
    let bundle = Bundle::new();
    let mut answers = pairs_mirror();
    answers.insert(
        format!("{BASE}/pairs/0.1.0/pairs.pb"),
        Ok(b"tampered".to_vec()),
    );
    let refusal = pull_from(&answers, "pairs", &bundle, false).unwrap_err();
    assert_eq!(refusal.code, "RNL-SOURCE-PULL-HASH-MISMATCH");
    assert!(refusal.message.contains("pairs.pb"), "{}", refusal.message);
    assert!(
        !bundle.0.join("manifests").exists(),
        "not even the manifest"
    );
    // A file that cannot be downloaded stops it the same way.
    let mut answers = pairs_mirror();
    answers.remove(&format!("{BASE}/pairs/0.1.0/pairs.pb"));
    assert_eq!(
        code(pull_from(&answers, "pairs", &bundle, false)),
        "RNL-SOURCE-PULL-OFFLINE"
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn a_differing_sidecar_needs_replace_and_a_missing_one_is_added() {
    let bundle = Bundle::new();
    pull_from(&pairs_mirror(), "pairs", &bundle, false).unwrap();
    // The same bytes: nothing to do.
    let again = pull_from(&pairs_mirror(), "pairs", &bundle, false).unwrap();
    assert!(again.unchanged);
    // The sidecar differs: the manifest is the same, and a replace is still required.
    fs::write(bundle.0.join("manifests/pairs/pairs.pb"), b"edited").unwrap();
    assert_eq!(
        code(pull_from(&pairs_mirror(), "pairs", &bundle, false)),
        "RNL-SOURCE-PULL-REPLACE-REQUIRED"
    );
    assert_eq!(
        fs::read(bundle.0.join("manifests/pairs/pairs.pb")).unwrap(),
        b"edited"
    );
    let replaced = pull_from(&pairs_mirror(), "pairs", &bundle, true).unwrap();
    assert!(replaced.replaced);
    assert_eq!(
        fs::read(bundle.0.join("manifests/pairs/pairs.pb")).unwrap(),
        SIDECAR
    );
    // A sidecar that is missing is written without --replace.
    fs::remove_file(bundle.0.join("manifests/pairs/pairs.pb")).unwrap();
    let completed = pull_from(&pairs_mirror(), "pairs", &bundle, false).unwrap();
    assert!(!completed.replaced && !completed.unchanged);
    assert!(bundle.0.join("manifests/pairs/pairs.pb").is_file());
}

#[test]
fn a_refusal_names_a_closed_class_for_the_failure_counter() {
    let class = |code: &'static str| Refusal::new(code, "x").class();
    assert_eq!(class("RNL-SOURCE-PULL-ARGUMENT-INVALID"), "arguments");
    assert_eq!(class("RNL-SOURCE-PULL-REPLACE-REQUIRED"), "arguments");
    assert_eq!(class("RNL-SOURCE-PULL-VERSION-UNSUPPORTED"), "arguments");
    assert_eq!(class("RNL-SOURCE-PULL-OFFLINE"), "environment");
    assert_eq!(class("RNL-SOURCE-PULL-HASH-MISMATCH"), "environment");
    assert_eq!(class("RNL-SOURCE-PULL-MANIFEST-INVALID"), "environment");
    assert_eq!(class("RNL-SOURCE-PULL-WRITE-FAILED"), "resources");
}

/// A mirror whose id `items` has one version, 0.2.0, with the manifest `bytes` and a digest that
/// matches them: what a published file this binary cannot read looks like.
fn mirror_serving(bytes: &[u8]) -> Answers {
    let index = serde_json::to_vec(&json!({
        "schema_version": 1,
        "sources": {"items": {"versions": [{
            "version": "0.2.0",
            "min_runnel": "0.1.8",
            "date": "2026-12-18",
            "files": [{"path": "items/0.2.0/manifest.yaml", "sha256": sha256_hex(bytes)}],
        }]}},
    }))
    .unwrap();
    let mut answers = Answers::new();
    answers.insert(format!("{BASE}/index.json"), Ok(index));
    answers.insert(
        format!("{BASE}/items/0.2.0/manifest.yaml"),
        Ok(bytes.to_vec()),
    );
    answers
}

/// A stream field no release knows: the file verifies against the index and does not lower.
const UNREADABLE: &[u8] = b"api_version: runnel/v1\nkind: manifest\nid: items\nversion: 0.2.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n    a_field_of_a_later_release: true\n";

#[test]
fn a_manifest_that_does_not_lower_never_replaces_the_one_in_the_bundle() {
    let bundle = Bundle::new();
    bundle.put("items", std::str::from_utf8(OLD).unwrap());
    let refusal = pull_from(&mirror_serving(UNREADABLE), "items", &bundle, true).unwrap_err();
    assert_eq!(refusal.code, "RNL-SOURCE-PULL-MANIFEST-INVALID");
    assert!(
        refusal.message.contains("RNL-MANIFEST-INVALID"),
        "the first finding is named: {}",
        refusal.message
    );
    assert!(
        refusal.message.contains("0.2.0") && refusal.message.contains("unchanged"),
        "{}",
        refusal.message
    );
    assert_eq!(fs::read(bundle.manifest("items")).unwrap(), OLD);
    let leftovers: Vec<String> = fs::read_dir(bundle.manifest("items").parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(leftovers, ["manifest.yaml"], "no temporary file stays");
}

#[test]
fn a_manifest_that_does_not_lower_creates_nothing_in_an_empty_bundle() {
    let bundle = Bundle::new();
    for replace in [false, true] {
        assert_eq!(
            code(pull_from(
                &mirror_serving(UNREADABLE),
                "items",
                &bundle,
                replace
            )),
            "RNL-SOURCE-PULL-MANIFEST-INVALID"
        );
    }
    assert!(!bundle.0.join("manifests").exists());
    // A file that is not a document at all is refused the same way.
    assert_eq!(
        code(pull_from(
            &mirror_serving(b"streams: [unclosed"),
            "items",
            &bundle,
            false
        )),
        "RNL-SOURCE-PULL-MANIFEST-INVALID"
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn a_manifest_the_bundle_already_holds_is_lowered_too() {
    let bundle = Bundle::new();
    bundle.put("items", std::str::from_utf8(UNREADABLE).unwrap());
    assert_eq!(
        code(pull_from(
            &mirror_serving(UNREADABLE),
            "items",
            &bundle,
            false
        )),
        "RNL-SOURCE-PULL-MANIFEST-INVALID"
    );
}

#[test]
fn only_plain_name_characters_of_a_location_reach_the_terminal() {
    assert_eq!(printable("/streams/0/na\u{1b}[31mme"), "/streams/0/na31mme");
    assert_eq!(printable(&"a".repeat(300)).len(), 100);
    assert_eq!(printable(""), "");
}
