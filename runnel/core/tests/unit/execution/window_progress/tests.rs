use super::*;
use serde_json::json;

fn progress(start: Option<Value>, count: usize) -> WindowProgress {
    let mut digest = PrefixDigest::default();
    digest.push("first");
    digest.push("second");
    WindowProgress {
        start,
        end: json!("2026-09-04"),
        count,
        digest: digest.finish(),
    }
}

#[test]
fn progress_is_stored_and_read_back_with_or_without_a_start() {
    for start in [Some(json!("2026-09-01")), None] {
        let stored = progress(start, 2);
        assert_eq!(WindowProgress::decode(&stored.encode()), Some(stored));
    }
}

#[test]
fn a_value_this_version_did_not_write_is_not_progress() {
    let good = progress(None, 2).encode();
    assert!(WindowProgress::decode(&good).is_some());
    let broken = |edit: &dyn Fn(&mut Map<String, Value>)| {
        let mut value = good.clone();
        edit(value.as_object_mut().unwrap());
        WindowProgress::decode(&value)
    };
    assert_eq!(broken(&|stored| drop(stored.remove("start"))), None);
    assert_eq!(broken(&|stored| drop(stored.remove("end"))), None);
    assert_eq!(broken(&|stored| drop(stored.remove("count"))), None);
    assert_eq!(broken(&|stored| drop(stored.remove("digest"))), None);
    assert_eq!(
        broken(&|stored| drop(stored.insert("end".into(), Value::Null))),
        None
    );
    // A window with nothing done holds no progress.
    assert_eq!(
        broken(&|stored| drop(stored.insert("count".into(), json!(0)))),
        None
    );
    assert_eq!(
        broken(&|stored| drop(stored.insert("count".into(), json!(-1)))),
        None
    );
    assert_eq!(
        broken(&|stored| drop(stored.insert("count".into(), json!("2")))),
        None
    );
    assert_eq!(
        broken(&|stored| drop(stored.insert("digest".into(), json!("abc")))),
        None
    );
    assert_eq!(
        broken(&|stored| drop(stored.insert("digest".into(), json!("z".repeat(64))))),
        None
    );
    for other in [json!(null), json!("x"), json!(3), json!([]), json!({})] {
        assert_eq!(WindowProgress::decode(&other), None, "{other}");
    }
}

#[test]
fn progress_belongs_to_the_window_read_from_one_cursor_up_to_one_end() {
    let stored = progress(Some(json!("2026-09-01")), 2);
    assert!(stored.is_of(Some(&json!("2026-09-01")), &json!("2026-09-04")));
    assert!(!stored.is_of(None, &json!("2026-09-04")));
    assert!(!stored.is_of(Some(&json!("2026-09-02")), &json!("2026-09-04")));
    assert!(!stored.is_of(Some(&json!("2026-09-01")), &json!("2026-09-05")));
    assert!(progress(None, 2).is_of(None, &json!("2026-09-04")));
}

#[test]
fn the_digest_of_a_prefix_is_kept_by_going_on_and_depends_on_the_order() {
    let mut running = PrefixDigest::default();
    running.push("a");
    let after_one = running.finish();
    // `finish` does not end the digest: the next partitions go on from where it was.
    running.push("b");
    let mut whole = PrefixDigest::default();
    whole.push("a");
    whole.push("b");
    assert_eq!(running.finish(), whole.finish());
    assert_ne!(after_one, whole.finish());
    let mut reversed = PrefixDigest::default();
    reversed.push("b");
    reversed.push("a");
    assert_ne!(reversed.finish(), whole.finish());
    assert_eq!(whole.finish().len(), 64);
    assert!(whole.finish().bytes().all(|byte| byte.is_ascii_hexdigit()));
}

#[test]
fn the_window_key_is_a_digest_that_names_the_stream_and_no_partition_key() {
    let (first, second) = (window_state_key("stream-a"), window_state_key("stream-b"));
    assert_eq!(first.len(), 64);
    assert!(first.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_ne!(first, second);
    assert_eq!(first, window_state_key("stream-a"));
}
