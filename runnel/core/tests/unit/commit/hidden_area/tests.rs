use super::*;

#[test]
fn control_paths_move_under_the_control_directory_and_object_names_stay() {
    for prefix in ["", "pre", "a/b/"] {
        let root = hidden_root(prefix);
        for control in CONTROL_ROOTS {
            let path = format!("{control}/conn/x.json");
            let name = control_object_name(&root, &path);
            assert_eq!(name, format!("{root}/{CONTROL_DIR}/{path}"));
            assert!(name.ends_with(&format!("_runnel/{CONTROL_DIR}/{path}")));
            assert_eq!(logical_control_path(&root, &name), Some(path.as_str()));
            // Another prefix's root never reads it as its own.
            assert_eq!(logical_control_path(&hidden_root("other"), &name), None);
        }
    }
    assert_eq!(hidden_root(""), "_runnel");
    assert_eq!(hidden_root("a/b/"), "a/b/_runnel");
    let root = hidden_root("pre");
    for name in [
        "pre/_runnel/staging/conn/run/attempt/stream=items/part-00000.parquet",
        "pre/raw/conn/items/part-00000000.parquet",
        "connectionsx/conn/x.json",
    ] {
        assert_eq!(control_object_name(&root, name), name);
        assert_eq!(logical_control_path(&root, name), None);
    }
    assert_eq!(
        logical_control_path(&root, "pre/_runnel/staging/conn/x"),
        None
    );
    // A control root spelled outside `control/` is not a control path.
    assert_eq!(
        logical_control_path(&root, "pre/_runnel/connections/conn/x"),
        None
    );
}

#[test]
fn the_hidden_area_has_staging_control_and_config_roots() {
    assert_eq!(hidden_root(""), "_runnel");
    assert_eq!(staging_root(""), "_runnel/staging");
    assert_eq!(control_root(""), "_runnel/control");
    assert_eq!(config_root(""), "_runnel/config");
    assert_eq!(staging_root("pokeapi/"), "pokeapi/_runnel/staging");
    assert_eq!(control_root("pokeapi/"), "pokeapi/_runnel/control");
    assert_eq!(config_root("a/b"), "a/b/_runnel/config");
    assert_eq!(control_root("a/b"), "a/b/_runnel/control");
}

#[test]
fn a_prefix_that_starts_with_the_hidden_area_is_refused() {
    for prefix in ["_runnel", "_runnel/x", "/_runnel", "_runnel/a/b"] {
        assert!(reserved_prefix(prefix), "{prefix}");
    }
    // The hidden area's own directories are inside it, so naming a prefix after one cannot collide.
    for prefix in [
        "",
        "pokeapi",
        "data/connections",
        "raw",
        "runnel",
        "raw-owners",
        "staging",
        "control",
        "config",
        "connections",
        "runs/a",
        "commits/",
        "owners",
        "enrich",
    ] {
        assert!(!reserved_prefix(prefix), "{prefix}");
    }
}

#[test]
fn control_names_round_trip_without_moving_output_objects() {
    let root = hidden_root("herbarium");
    for logical in CONTROL_ROOTS {
        for suffix in ["", "/", "/example/record.json"] {
            let logical = format!("{logical}{suffix}");
            let physical = format!("{root}/{CONTROL_DIR}/{logical}");
            assert_eq!(control_object_name(&root, &logical), physical);
            assert_eq!(
                logical_control_path(&root, &physical),
                Some(logical.as_str())
            );
        }
    }
    // A control root spelled outside `control/` is not a control path.
    assert_eq!(
        logical_control_path(&root, "herbarium/_runnel/connections/conn/x"),
        None
    );
    assert_eq!(
        logical_control_path(&root, "herbarium/_runnel/control/connection-state/x"),
        None
    );
    let stage = "herbarium/_runnel/staging/conn/run/attempt/data.parquet";
    assert_eq!(control_object_name(&root, stage), stage);
}

#[test]
fn destination_commits_and_object_revisions_live_under_control() {
    for path in [
        "bigquery-commits/conn/run/attempt.json",
        "duckdb-commits/conn/run/attempt.json",
        "object-revisions/v1/digest.json",
    ] {
        assert!(is_control_path(path));
        let name = control_object_name("_runnel", path);
        assert_eq!(name, format!("_runnel/control/{path}"));
        assert_eq!(logical_control_path("_runnel", &name), Some(path));
        assert_eq!(logical_control_path("_runnel", path), None);
    }
}
