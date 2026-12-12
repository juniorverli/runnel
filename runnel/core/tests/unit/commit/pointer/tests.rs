use super::*;
use crate::commit::{CommitError, VersionedObject};

// Path literals are split with `concat!` so this file keeps one path literal: the format
// string inside `pointer_path`.
#[test]
fn pointer_path_is_pinned() {
    assert_eq!(
        pointer_path("conn-1"),
        concat!("connections", "/conn-1/commit-pointer.json")
    );
}

#[test]
fn pointer_bytes_ok_bounds() {
    assert!(pointer_bytes_ok(1, 0));
    assert!(pointer_bytes_ok(1, MAX_POINTER_BYTES));
    assert!(!pointer_bytes_ok(1, MAX_POINTER_BYTES + 1));
    assert!(!pointer_bytes_ok(0, MAX_POINTER_BYTES));
}

#[test]
fn is_pointer_path_matches_only_the_pointer() {
    assert!(is_pointer_path(&pointer_path("conn-1")));
    assert!(!is_pointer_path(concat!(
        "connections",
        "/c/commit-pointer.json.bak"
    )));
    assert!(!is_pointer_path(concat!(
        "connections",
        "/c/pointer-archive/1-x.json"
    )));
}

#[test]
fn check_and_parse_reject_zero_generation_and_oversize() {
    let valid = serde_json::to_vec(&CommitPointer::empty()).unwrap();
    let ok = VersionedObject {
        bytes: valid.clone(),
        generation: 1,
    };
    assert_eq!(check_pointer_object(&ok), Ok(()));
    assert_eq!(parse_pointer_object(&ok).unwrap(), CommitPointer::empty());

    let zero = VersionedObject {
        bytes: valid,
        generation: 0,
    };
    assert_eq!(
        check_pointer_object(&zero),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(
        parse_pointer_object(&zero),
        Err(CommitError::InvalidPointer)
    );

    let oversize = VersionedObject {
        bytes: vec![b' '; MAX_POINTER_BYTES + 1],
        generation: 1,
    };
    assert_eq!(
        check_pointer_object(&oversize),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(
        parse_pointer_object(&oversize),
        Err(CommitError::InvalidPointer)
    );
}
