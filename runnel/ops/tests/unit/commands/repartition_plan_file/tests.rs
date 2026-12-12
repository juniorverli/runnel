use super::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Example {
    version: u32,
}

fn path() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("runnel-plan-{}", uuid::Uuid::new_v4()))
}

#[test]
fn plan_is_create_only_and_round_trips() {
    let path = path();
    write_new(&path, &Example { version: 1 }).unwrap();
    assert_eq!(read::<Example>(&path).unwrap(), Example { version: 1 });
    assert_eq!(
        write_new(&path, &Example { version: 2 }),
        Err("repartition_plan_write_failed")
    );
    assert_eq!(read::<Example>(&path).unwrap(), Example { version: 1 });
    std::fs::remove_file(path).unwrap();
}

#[test]
fn failed_partial_write_leaves_no_final_or_temporary_file() {
    let dir = path();
    std::fs::create_dir(&dir).unwrap();
    let final_path = dir.join("plan.json");
    let error = write_new_with(&final_path, &Example { version: 1 }, |file, bytes| {
        file.write_all(&bytes[..1])?;
        Err(std::io::Error::other("injected write failure"))
    });
    assert_eq!(error, Err("repartition_plan_write_failed"));
    assert!(!final_path.exists());
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    write_new(&final_path, &Example { version: 1 }).unwrap();
    assert_eq!(
        read::<Example>(&final_path).unwrap(),
        Example { version: 1 }
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejects_duplicate_unknown_and_oversized_documents() {
    let path = path();
    for bytes in [
        br#"{"version":1,"version":2}"#.as_slice(),
        br#"{"version":1,"extra":2}"#.as_slice(),
    ] {
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(read::<Example>(&path), Err("repartition_plan_invalid"));
    }
    std::fs::write(&path, vec![b' '; MAX_PLAN_BYTES + 1]).unwrap();
    assert_eq!(read::<Example>(&path), Err("repartition_plan_too_large"));
    std::fs::remove_file(path).unwrap();
}

#[derive(Serialize, Deserialize)]
struct LaxChild {
    number: u32,
}
#[derive(Serialize, Deserialize)]
struct LaxParent {
    child: LaxChild,
}

#[test]
fn rejects_unknown_fields_in_nested_types_even_without_serde_denial() {
    let path = path();
    std::fs::write(&path, br#"{"child":{"number":1,"unexpected":"canary"}}"#).unwrap();
    assert!(matches!(
        read::<LaxParent>(&path),
        Err("repartition_plan_invalid")
    ));
    std::fs::remove_file(path).unwrap();
}
