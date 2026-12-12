use super::read_extra_ca_file;
use runnel_core::execution::ExecutionError;
use std::sync::mpsc;
use std::time::Duration;

/// Runs the read on its own thread, so a regression that blocks on a pipe fails the test
/// instead of hanging it.
fn read_within_a_deadline(
    path: std::path::PathBuf,
) -> Result<Result<Vec<u8>, ExecutionError>, mpsc::RecvTimeoutError> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(read_extra_ca_file(&path));
    });
    receiver.recv_timeout(Duration::from_secs(5))
}

#[test]
fn a_fifo_extra_ca_file_is_refused_without_opening_it() {
    let root = std::env::temp_dir().join(format!("runnel-extra-ca-fifo-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let fifo = root.join("ca.pem");
    let _ = std::fs::remove_file(&fifo);
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(made.success());
    let outcome = read_within_a_deadline(fifo);
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(
        outcome.expect("reading a FIFO must not block"),
        Err(ExecutionError::Configuration)
    );
}

#[test]
fn a_regular_extra_ca_file_is_read() {
    let root = std::env::temp_dir().join(format!("runnel-extra-ca-file-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let file = root.join("ca.pem");
    std::fs::write(&file, b"-----BEGIN CERTIFICATE-----\n").unwrap();
    let outcome = read_within_a_deadline(file);
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(
        outcome.expect("a regular file reads at once"),
        Ok(b"-----BEGIN CERTIFICATE-----\n".to_vec())
    );
}
