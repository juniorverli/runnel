//! Limits and batching resources live only in the Pipeline document;
//! `--memory-limit-bytes` is the only resource flag and is refused in the Pipeline.
#![allow(dead_code, unused_imports)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

static NEXT: AtomicUsize = AtomicUsize::new(0);

const REMOVED_LIMIT_FLAGS: &[(&str, &str)] = &[
    ("--max-requests", "limits.max_requests"),
    ("--max-pages", "limits.max_pages"),
    ("--max-records", "limits.max_records"),
    ("--max-response-bytes", "limits.max_response_bytes"),
    ("--max-total-bytes", "limits.max_total_bytes"),
    ("--max-partitions", "limits.max_partitions"),
    ("--max-retries", "limits.max_retries"),
    (
        "--max-retry-delay-seconds",
        "limits.max_retry_delay_seconds",
    ),
    ("--deadline-seconds", "limits.deadline_seconds"),
];

const REMOVED_RESOURCE_FLAGS: &[(&str, &str)] = &[
    ("--batch-records", "resources.batch_records"),
    ("--batch-bytes", "resources.batch_bytes"),
    ("--record-bytes", "resources.record_bytes"),
    ("--parent-cache-bytes", "resources.parent_cache_bytes"),
];

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-u16-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `pipelines` folder of a bundle, beside its `manifests`.
        let dir = dir.join("pipelines");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(dir.join("../manifests/src")).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn runnel(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .output()
        .expect("runnel executes")
}

fn assert_flag_refused(subcommand: &[&str], flag: &str, replacement: &str) {
    let mut args: Vec<&str> = subcommand.to_vec();
    args.push(flag);
    args.push("10");
    let output = runnel(&args);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(64),
        "expected exit 64 for `runnel {}`:\nstderr:\n{stderr}",
        args.join(" ")
    );
    assert!(
        stderr.contains(replacement),
        "expected stderr for `runnel {}` to name `{replacement}`:\n{stderr}",
        args.join(" ")
    );
}

#[test]
fn removed_limit_flags_exit_64_and_name_pipeline_key() {
    for subcommand in [
        &["run"][..],
        &["discover"][..],
        &["dry-run"][..],
        &["check"][..],
        &["read"][..],
    ] {
        for (flag, key) in REMOVED_LIMIT_FLAGS {
            assert_flag_refused(subcommand, flag, key);
        }
    }
}

#[test]
fn removed_resource_flags_exit_64_and_name_pipeline_key() {
    for subcommand in [&["run"][..], &["serve"][..]] {
        for (flag, key) in REMOVED_RESOURCE_FLAGS {
            assert_flag_refused(subcommand, flag, key);
        }
    }
}

#[test]
fn memory_limit_bytes_flag_remains_accepted_on_run_and_serve() {
    for subcommand in [&["run"][..], &["serve"][..]] {
        let output = runnel(&[subcommand[0], "--memory-limit-bytes", "134217728", "--help"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(0),
            "`runnel {} --memory-limit-bytes ... --help` should not be refused:\n{stderr}",
            subcommand[0]
        );
    }
}
