use super::*;
use std::io::Cursor;
use std::time::Duration;

fn temp_root(case: &str) -> PathBuf {
    let root =
        std::env::temp_dir().join(format!("runnel-local-files-{case}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    root
}

fn request(name: &str) -> FileCreate<'_> {
    FileCreate {
        name,
        content_type: "audio/ogg",
        expected_bytes: None,
        max_bytes: 1 << 20,
        timeout: Duration::from_secs(5),
    }
}

struct FailsAfter(usize);
impl Read for FailsAfter {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.0 == 0 {
            return Err(std::io::Error::other("source failed"));
        }
        let n = buffer.len().min(self.0).min(10);
        buffer[..n].fill(1);
        self.0 -= n;
        Ok(n)
    }
}

#[test]
fn a_file_lands_as_a_plain_file_and_a_second_create_of_the_name_is_refused() {
    let root = temp_root("create");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/example/c1/r1.opus";
    let created = sink
        .create(&request(name), &mut Cursor::new(b"audio-bytes".to_vec()))
        .unwrap();
    assert_eq!(created.generation, None);
    let path = root.join(name);
    assert_eq!(fs::read(&path).unwrap(), b"audio-bytes");
    assert_eq!(created.path, format!("file://{}", path.display()));
    let sealed = sink
        .seal(&created, "digest", 11, "audio/ogg")
        .expect("size matches");
    assert_eq!(sealed.bytes, 11);
    assert_eq!(
        sink.create(&request(name), &mut Cursor::new(b"other".to_vec())),
        Err(FileSinkError::Exists)
    );
    assert_eq!(fs::read(&path).unwrap(), b"audio-bytes", "never replaced");
    // No temporary file is left in the directory.
    let names = fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["r1.opus"]);
}

#[test]
fn a_source_error_leaves_no_file_and_no_temporary_file() {
    let root = temp_root("source-error");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r2.opus";
    assert_eq!(
        sink.create(&request(name), &mut FailsAfter(35)),
        Err(FileSinkError::Source)
    );
    assert!(!root.join(name).exists());
    assert_eq!(
        fs::read_dir(root.join("raw/c/_files/s")).unwrap().count(),
        0
    );
    assert_eq!(sink.existing(name), Ok(None));
}

#[test]
fn an_existing_file_is_hashed_by_a_bounded_read() {
    let root = temp_root("adopt");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r3.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let existing = sink.existing(name).unwrap().expect("exists");
    assert_eq!((existing.bytes, existing.sha256.clone()), (7, None));
    let adopted = sink.adopt(&existing, 1 << 20).unwrap();
    assert_eq!(adopted.bytes, 7);
    assert_eq!(adopted.sha256, runnel_core::digest::sha256_hex(b"payload"));
    assert_eq!(
        sink.adopt(&existing, 3),
        Err(FileSinkError::InvalidInput),
        "a file over the bound is not read to the end"
    );
}

#[test]
fn a_temporary_name_a_crashed_process_left_is_skipped_never_reused() {
    let root = temp_root("leftover");
    let name = "raw/c/_files/s/r4.opus";
    let directory = root.join("raw/c/_files/s");
    fs::create_dir_all(&directory).unwrap();
    // A crashed process with this process ID left the next temporary names behind.
    let next = TEMPORARY_COUNTER.load(Ordering::Relaxed);
    let leftovers = (next..next + 3)
        .map(|count| directory.join(format!("{TEMPORARY_PREFIX}{}-{count}", std::process::id())))
        .collect::<Vec<_>>();
    for leftover in &leftovers {
        fs::write(leftover, b"half a file").unwrap();
    }
    let mut sink = LocalFileSink::new(&root);
    sink.create(&request(name), &mut Cursor::new(b"whole".to_vec()))
        .expect("the next free name is used");
    assert_eq!(fs::read(root.join(name)).unwrap(), b"whole");
    for leftover in &leftovers {
        assert_eq!(fs::read(leftover).unwrap(), b"half a file", "left as found");
    }
}

#[test]
fn racing_creators_of_one_name_leave_exactly_one_whole_file_and_no_temporary() {
    let root = temp_root("race");
    let name = "raw/c/_files/s/r5.opus";
    let outcomes = std::thread::scope(|scope| {
        let handles = (0..8)
            .map(|writer| {
                let root = root.clone();
                scope.spawn(move || {
                    let mut sink = LocalFileSink::new(&root);
                    let body = vec![b'a' + writer as u8; 200_000];
                    sink.create(&request(name), &mut Cursor::new(body))
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    assert!(
        outcomes
            .iter()
            .filter_map(|outcome| outcome.as_ref().err())
            .all(|error| *error == FileSinkError::Exists)
    );
    let bytes = fs::read(root.join(name)).unwrap();
    assert_eq!(bytes.len(), 200_000);
    assert!(
        bytes.iter().all(|byte| *byte == bytes[0]),
        "one writer's bytes"
    );
    let names = fs::read_dir(root.join("raw/c/_files/s"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["r5.opus"]);
}

#[test]
fn adopting_and_touching_set_the_modification_time_to_now() {
    let root = temp_root("touch");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r6.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let path = root.join(name);
    let age = |path: &Path| {
        std::time::SystemTime::now()
            .duration_since(fs::metadata(path).unwrap().modified().unwrap())
            .unwrap_or_default()
    };
    let backdate = || {
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(30 * 86_400))
            .unwrap();
    };
    let existing = sink.existing(name).unwrap().unwrap();
    backdate();
    assert!(age(&path) > Duration::from_secs(86_400));
    sink.adopt(&existing, 1 << 20).unwrap();
    assert!(
        age(&path) < Duration::from_secs(60),
        "adopt refreshes the age"
    );
    backdate();
    sink.touch(&existing).unwrap();
    assert!(
        age(&path) < Duration::from_secs(60),
        "touch refreshes the age"
    );
}

#[test]
fn a_name_that_leaves_the_directory_is_refused() {
    let root = temp_root("names");
    let mut sink = LocalFileSink::new(&root);
    for name in ["../x", "files/../../x", "/etc/x", "files//x", ""] {
        assert_eq!(
            sink.create(&request(name), &mut Cursor::new(Vec::new())),
            Err(FileSinkError::InvalidInput),
            "{name}"
        );
        assert_eq!(
            sink.existing(name),
            Err(FileSinkError::InvalidInput),
            "{name}"
        );
    }
}

#[test]
fn a_file_that_vanished_after_it_was_seen_is_not_found_and_a_directory_is_invalid_input() {
    let root = temp_root("vanished");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r6.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let existing = sink.existing(name).unwrap().expect("exists");
    fs::remove_file(root.join(name)).unwrap();
    assert_eq!(sink.adopt(&existing, 1 << 20), Err(FileSinkError::NotFound));
    assert_eq!(sink.touch(&existing), Err(FileSinkError::NotFound));
    // A directory at the name is not a file the sink may read or replace.
    fs::create_dir_all(root.join(name)).unwrap();
    assert_eq!(sink.existing(name), Err(FileSinkError::InvalidInput));
}

#[test]
fn a_failing_call_reports_the_class_of_its_error_and_the_next_call_clears_it() {
    let root = temp_root("class");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r7.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let existing = sink.existing(name).unwrap().expect("exists");
    fs::remove_file(root.join(name)).unwrap();
    assert_eq!(sink.touch(&existing), Err(FileSinkError::NotFound));
    assert_eq!(sink.storage_class(), Some(StorageClass::NotFound));
    // A failure that has no file-system error names no class, and neither does a success.
    assert_eq!(
        sink.create(&request("../x"), &mut Cursor::new(Vec::new())),
        Err(FileSinkError::InvalidInput)
    );
    assert_eq!(sink.storage_class(), None);
    assert!(sink.existing(name).unwrap().is_none());
    assert_eq!(sink.storage_class(), None);
}

#[test]
fn a_temporary_file_that_cannot_be_removed_is_said_with_its_step_and_class_and_no_text() {
    let root = temp_root("cleanup");
    let blocker = root.join("secret-blocker-name");
    fs::write(&blocker, b"x").unwrap();
    // A name below a regular file fails with "not a directory", not "not found".
    let temporary = blocker.join("secret-temporary-name");
    let ((), events) = runnel_core::object_failure::capture(|| {
        remove_quietly(&temporary, step::FILE_TEMP_REMOVE);
    });
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_destination_cleanup_failed");
    assert_eq!(event["component"], "local");
    assert_eq!(event["step"], "file_temp_remove");
    assert_eq!(event["reason"], "other");
    let line = event.to_string();
    for text in [
        "secret-blocker-name",
        "secret-temporary-name",
        "runnel-local",
    ] {
        assert!(!line.contains(text), "{line}");
    }
    // A name that is already gone is the normal case and says nothing.
    let ((), quiet) = runnel_core::object_failure::capture(|| {
        remove_quietly(&root.join("absent"), step::FILE_TEMP_REMOVE);
    });
    assert!(quiet.is_empty(), "{quiet:?}");
}

#[test]
fn every_cleanup_step_is_a_closed_label() {
    for step in crate::durable::step::ALL {
        assert!(runnel_core::sources::failure::is_safe_token(step), "{step}");
    }
}
