//! The large objects of batch mode in a local destination: plain files, and only names inside the
//! destination.

use runnel_enrich_cli::batch::blobs::{Blobs, LocalBlobs};

fn blobs(name: &str) -> (LocalBlobs, std::path::PathBuf) {
    let dir =
        std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("enrich-blobs-{name}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    (LocalBlobs::new(&dir), dir)
}

#[test]
fn an_object_is_written_read_and_listed_below_its_folder() {
    let (blobs, _) = blobs("roundtrip");
    blobs
        .put(
            "_runnel/control/enrich/c/batch/output/a/p1/predictions.jsonl",
            b"one\n",
        )
        .unwrap();
    blobs
        .put(
            "_runnel/control/enrich/c/batch/output/a/p1/predictions.jsonl",
            b"one\n",
        )
        .unwrap();
    blobs
        .put(
            "_runnel/control/enrich/c/batch/output/b/p1/predictions.jsonl",
            b"other\n",
        )
        .unwrap();
    assert_eq!(
        blobs
            .read(
                "_runnel/control/enrich/c/batch/output/a/p1/predictions.jsonl",
                100
            )
            .unwrap()
            .unwrap(),
        b"one\n"
    );
    assert_eq!(blobs.read("_runnel/missing", 100).unwrap(), None);
    assert_eq!(
        blobs
            .list("_runnel/control/enrich/c/batch/output/a/")
            .unwrap(),
        ["_runnel/control/enrich/c/batch/output/a/p1/predictions.jsonl"]
    );
    assert!(blobs.list("_runnel/nothing/").unwrap().is_empty());
}

#[test]
fn an_object_over_the_limit_is_an_error() {
    let (blobs, _) = blobs("limit");
    blobs.put("a/b.jsonl", &[b'x'; 50]).unwrap();
    assert!(blobs.read("a/b.jsonl", 10).is_err());
}

#[test]
fn only_a_uri_inside_the_destination_names_an_object() {
    let (blobs, dir) = blobs("uris");
    let inside = blobs.uri("_runnel/control/enrich/c/batch/input/a.jsonl");
    assert_eq!(
        blobs.name_of(&inside).as_deref(),
        Some("_runnel/control/enrich/c/batch/input/a.jsonl")
    );
    let root = std::path::absolute(&dir).unwrap();
    for outside in [
        "file:///etc/passwd".to_owned(),
        format!("file://{}/../outside", root.display()),
        format!("file://{}/a/../../outside", root.display()),
        "gs://example-bucket/x".to_owned(),
        format!("file://{}/", root.display()),
    ] {
        assert_eq!(blobs.name_of(&outside), None, "{outside}");
    }
    assert!(blobs.put("../escape", b"x").is_err());
    assert!(blobs.read("/etc/passwd", 10).is_err());
}
