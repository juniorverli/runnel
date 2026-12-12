//! `runnel-enrich` refuses removed limit and batching resource flags naming the Connection
//! keys, keeps `--memory-limit-bytes` on `runnel-enrich run`, and uses the Connection's `limits` and
//! `resources`.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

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

fn enrich(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-enrich"))
        .args(args)
        .output()
        .expect("runnel-enrich executes")
}

#[test]
fn removed_limit_flags_exit_64_and_name_connection_key() {
    for subcommand in [&["run"][..], &["plan"][..], &["taxonomy", "propose"][..]] {
        for (flag, key) in REMOVED_LIMIT_FLAGS {
            let mut args: Vec<&str> = subcommand.to_vec();
            args.push(flag);
            args.push("10");
            let output = enrich(&args);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(
                output.status.code(),
                Some(64),
                "expected exit 64 for `runnel-enrich {}`:\n{stderr}",
                args.join(" ")
            );
            assert!(
                stderr.contains(key),
                "expected stderr for `runnel-enrich {}` to name `{key}`:\n{stderr}",
                args.join(" ")
            );
        }
    }
}

#[test]
fn removed_resource_flags_exit_64_and_name_connection_key() {
    for (flag, key) in REMOVED_RESOURCE_FLAGS {
        let output = enrich(&["run", flag, "10"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(64),
            "expected exit 64 for `runnel-enrich run {flag} 10`:\n{stderr}"
        );
        assert!(
            stderr.contains(key),
            "expected stderr for `runnel-enrich run {flag} 10` to name `{key}`:\n{stderr}"
        );
    }
}

#[test]
fn memory_limit_bytes_flag_remains_accepted_on_enrich_run() {
    let output = enrich(&["run", "--memory-limit-bytes", "134217728", "--help"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create the directory");
    for entry in std::fs::read_dir(from).expect("read the directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy the file");
        }
    }
}

struct ExampleProject(PathBuf);

impl ExampleProject {
    fn new(name: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("enrich-u16-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/herbarium-memos");
        copy_dir(&example, &dir);
        Self(dir)
    }

    fn connection(&self) -> PathBuf {
        self.0.join("connections/herbarium-memos-enriched.yaml")
    }

    fn append_connection(&self, extra: &str) {
        let mut text = std::fs::read_to_string(self.connection()).expect("read connection");
        text.push('\n');
        text.push_str(extra);
        std::fs::write(self.connection(), text).expect("write connection");
    }

    fn run_enrich(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_runnel-enrich"))
            .args(args)
            .arg("--connection")
            .arg(self.connection())
            .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
            .env_remove("RUNNEL_ENRICH_LOG_LEVEL")
            .current_dir(&self.0)
            .stdin(Stdio::null())
            .output()
            .expect("run runnel-enrich")
    }
}

impl Drop for ExampleProject {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn enrich_uses_connection_resources_and_refuses_connection_memory_limit_bytes() {
    let mem_project = ExampleProject::new("conn-mem");
    mem_project.append_connection("resources:\n  memory_limit_bytes: 134217728\n");
    let out_mem = mem_project.run_enrich(&["validate"]);
    let combined_mem = format!(
        "{}{}",
        String::from_utf8_lossy(&out_mem.stdout),
        String::from_utf8_lossy(&out_mem.stderr)
    );
    assert_eq!(out_mem.status.code(), Some(2), "{combined_mem}");
    assert!(
        combined_mem.contains("--memory-limit-bytes"),
        "{combined_mem}"
    );

    // Oversized batch_bytes + record_bytes in Connection resources is rejected against
    // `--memory-limit-bytes`, proving `runnel-enrich run` reads Connection `resources`.
    let res_project = ExampleProject::new("conn-res");
    res_project
        .append_connection("resources:\n  batch_bytes: 67108864\n  record_bytes: 67108864\n");
    let out_res = res_project.run_enrich(&["run", "--memory-limit-bytes", "134217728", "--json"]);
    let combined_res = format!(
        "{}{}",
        String::from_utf8_lossy(&out_res.stdout),
        String::from_utf8_lossy(&out_res.stderr)
    );
    assert_eq!(out_res.status.code(), Some(2), "{combined_res}");
    assert!(
        combined_res.contains("resources_invalid"),
        "expected runnel-enrich run to apply Connection resources and refuse 8x(batch+record) > memory:\n{combined_res}"
    );
}
