use super::*;
use serde_json::json;

const DIGEST: &str = "1fd0adfc76845f8077179b32e2655295b117c50beffb4123a9e05ecd79872de5";

fn entry(version: &str, min_runnel: &str) -> serde_json::Value {
    json!({
        "version": version,
        "min_runnel": min_runnel,
        "date": "2026-12-18",
        "files": [{"path": format!("items/{version}/manifest.yaml"), "sha256": DIGEST}],
    })
}

fn index_of(entries: &[serde_json::Value]) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema_version": 1,
        "sources": {"items": {"versions": entries}},
    }))
    .unwrap()
}

#[test]
fn a_version_is_three_plain_numbers() {
    assert_eq!(Version::parse("0.1.8"), Some(Version(0, 1, 8)));
    assert_eq!(Version::parse("10.20.30"), Some(Version(10, 20, 30)));
    for refused in [
        "",
        "1",
        "1.2",
        "1.2.3.4",
        "01.2.3",
        "1.2.x",
        "1.2.3-rc.1",
        "v1.2.3",
        "+1.2.3",
        "1..3",
    ] {
        assert_eq!(Version::parse(refused), None, "{refused:?}");
    }
}

#[test]
fn versions_compare_by_number_not_by_text() {
    assert!(Version::parse("0.10.0") > Version::parse("0.9.0"));
    assert!(Version::parse("1.0.0") > Version::parse("0.99.99"));
}

#[test]
fn the_running_binary_has_a_version() {
    let _ = Version::running();
}

#[test]
fn the_embedded_index_parses_and_lists_every_shipped_manifest() {
    let index = Index::embedded();
    for (id, _, _) in crate::commands::assets::CATALOG {
        assert!(index.knows(id), "{id} is shipped but not in the index");
    }
}

#[test]
fn an_index_sorts_versions_and_picks_the_newest_the_binary_supports() {
    let index = Index::parse(&index_of(&[
        entry("0.10.0", "9.0.0"),
        entry("0.2.0", "0.1.0"),
        entry("0.9.0", "0.1.7"),
    ]))
    .unwrap();
    let versions: Vec<&str> = index
        .versions("items")
        .iter()
        .map(|entry| entry.version.as_str())
        .collect();
    assert_eq!(versions, ["0.2.0", "0.9.0", "0.10.0"]);
    let running = Version::parse("0.1.8").unwrap();
    assert_eq!(
        index.newest_supported("items", running).unwrap().version,
        "0.9.0"
    );
    assert!(index.newest_supported("items", Version(0, 0, 1)).is_none());
    assert!(index.find("items", Version(0, 10, 0)).is_some());
    assert!(
        !index
            .find("items", Version(0, 10, 0))
            .unwrap()
            .supported_by(running)
    );
    assert!(index.find("items", Version(0, 3, 0)).is_none());
    assert!(index.versions("nothing").is_empty());
    assert!(!index.knows("nothing"));
}

#[test]
fn an_index_with_a_fault_is_refused_with_the_fault_named() {
    let refused = |bytes: Vec<u8>| Index::parse(&bytes).unwrap_err().0;
    assert!(refused(b"not json".to_vec()).contains("JSON"));
    assert!(
        refused(b"{\"schema_version\": 2, \"sources\": {}}".to_vec()).contains("schema_version")
    );
    assert!(refused(b"{\"schema_version\": 1}".to_vec()).contains("sources"));
    assert!(
        refused(index_of(&[
            entry("0.1.0", "0.1.0"),
            entry("0.1.0", "0.1.0")
        ]))
        .contains("twice")
    );
    let mut bad_version = entry("0.1.0", "0.1.0");
    bad_version["version"] = json!("latest");
    assert!(refused(index_of(&[bad_version])).contains("x.y.z"));
    let mut bad_digest = entry("0.1.0", "0.1.0");
    bad_digest["files"][0]["sha256"] = json!("ABC");
    assert!(refused(index_of(&[bad_digest])).contains("sha256"));
    for bad in [
        "../items/0.1.0/manifest.yaml",
        "items/0.2.0/manifest.yaml",
        "items/0.1.0/sub/manifest.yaml",
        "items/0.1.0/.hidden",
        "items/0.1.0/",
    ] {
        let mut bad_path = entry("0.1.0", "0.1.0");
        bad_path["files"][0]["path"] = json!(bad);
        assert!(refused(index_of(&[bad_path])).contains("path"), "{bad}");
    }
    let mut no_files = entry("0.1.0", "0.1.0");
    no_files.as_object_mut().unwrap().remove("files");
    assert!(refused(index_of(&[no_files])).contains("files list"));
    let mut no_manifest = entry("0.1.0", "0.1.0");
    no_manifest["files"][0]["path"] = json!("items/0.1.0/other.pb");
    assert!(refused(index_of(&[no_manifest])).contains("manifest.yaml"));
    let mut twice = entry("0.1.0", "0.1.0");
    let file = twice["files"][0].clone();
    twice["files"].as_array_mut().unwrap().push(file);
    assert!(refused(index_of(&[twice])).contains("one file twice"));
    let mut bad_date = entry("0.1.0", "0.1.0");
    bad_date["date"] = json!("yesterday");
    assert!(refused(index_of(&[bad_date])).contains("date"));
    let bad_id = serde_json::to_vec(&json!({
        "schema_version": 1,
        "sources": {"../up": {"versions": []}},
    }))
    .unwrap();
    assert!(refused(bad_id).contains("id"));
}

#[test]
fn an_id_is_lower_case_letters_digits_dash_and_underscore() {
    for good in ["pokeapi", "a", "gtfs-realtime", "a_b", "9lives"] {
        assert!(is_id(good), "{good}");
    }
    for bad in [
        "",
        "-a",
        "_a",
        "A",
        "a b",
        "a/b",
        "a@b",
        "a.b",
        &"a".repeat(65),
    ] {
        assert!(!is_id(bad), "{bad:?}");
    }
}

#[test]
fn a_version_lists_each_of_its_files_with_the_name_it_has_in_a_bundle() {
    let mut with_sidecar = entry("0.1.0", "0.1.0");
    with_sidecar["files"].as_array_mut().unwrap().push(json!({
        "path": "items/0.1.0/items.pb",
        "sha256": DIGEST,
    }));
    let index = Index::parse(&index_of(&[with_sidecar])).unwrap();
    let files = &index.versions("items")[0].files;
    let names: Vec<&str> = files.iter().map(|file| file.name.as_str()).collect();
    assert_eq!(names, ["manifest.yaml", "items.pb"]);
    assert_eq!(files[1].path, "items/0.1.0/items.pb");
    assert_eq!(files[1].sha256, DIGEST);
}
