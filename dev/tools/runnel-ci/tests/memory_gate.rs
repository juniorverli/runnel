mod common;
use common::*;
use runnel_ci::memory::{Workload, workloads};
use serde_json::Value;
use std::{fs, path::PathBuf, process::Output};
const TABLE: &str = include_str!("../../../scripts/memory-gate-workloads.tsv");
const MIB: u64 = 1024 * 1024;
struct Fixture {
    temp: Temp,
    rows: Vec<Workload>,
}
impl Fixture {
    fn new(limit: u64) -> Self {
        let f = Self {
            temp: Temp::new(),
            rows: workloads(TABLE).unwrap(),
        };
        for w in &f.rows {
            for pages in if w.scaled { vec![40, 160] } else { vec![40] } {
                f.write(&w.name, pages, limit, 100, 60000, 1000 * pages);
            }
        }
        f
    }
    fn path(&self, name: &str, pages: u64, ext: &str) -> PathBuf {
        self.temp.0.join(format!("{name}-{pages}.{ext}"))
    }
    fn write(&self, name: &str, pages: u64, limit: u64, peak: u64, rss: u64, records: u64) {
        let w = self.rows.iter().find(|w| w.name == name).unwrap();
        let records = if w.outcome == "refused" { 0 } else { records };
        fs::write(self.path(name,pages,"log"), format!("running 1 test\ngate-result case={name} outcome={} records={records} heap_peak_bytes=9000000 process_peak_rss_kib={rss} estimate_peak_bytes=4194304 estimate_limit_bytes=268435456 estimate_rejections={} input_bytes=100 input_files=40 output_bytes=90 output_files=40 writer_batch_records=1000 writer_batch_bytes=16777216 elapsed_us=1000 verification_us=100 rewrite_elapsed_us=900 records_per_second=1000 decoder_estimate_peak_bytes=1024 writer_estimate_peak_bytes=1024\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured\ngate-cgroup workload_exit=0 max_bytes={} peak_bytes={} events_low=0 events_high=0 events_max=0 events_oom=0 events_oom_kill=0\n", w.outcome, u8::from(w.outcome=="refused"), limit*MIB, peak*MIB)).unwrap();
        fs::write(
            self.path(name, pages, "docker"),
            "exit_code=0 oom_killed=false\n",
        )
        .unwrap();
    }
    fn change(&self, name: &str, pages: u64, ext: &str, from: &str, to: &str) {
        let p = self.path(name, pages, ext);
        let s = fs::read_to_string(&p).unwrap();
        assert!(s.contains(from));
        fs::write(p, s.replace(from, to)).unwrap();
    }
    fn verify(&self, args: &[&str]) -> Output {
        cli()
            .args([
                "memory",
                self.temp.0.to_str().unwrap(),
                "--limit-mib",
                "512",
            ])
            .args(args)
            .output()
            .unwrap()
    }
    fn failed(&self, message: &str) {
        let r = self.verify(&[]);
        code(&r, 1);
        contains(&r, message);
    }
    fn summary(&self) -> Value {
        json(&self.temp.0.join("summary.json"))
    }
}
#[test]
fn complete_evidence_preserves_summary_refusal_process_and_estimate() {
    let f = Fixture::new(512);
    code(&f.verify(&[]), 0);
    let s = f.summary();
    assert_eq!(s["passed"], true);
    assert_eq!(s["margin_mib"], 350);
    assert_eq!(s["runs"].as_array().unwrap().len(), 44);
    assert_eq!(
        s["refusals_not_counted_as_extractions"]
            .as_array()
            .unwrap()
            .len(),
        8
    );
    assert_eq!(s["runs"][0]["estimate"]["peak_bytes"], 4194304);
    assert_eq!(s["runs"][0]["process"], "test-binary");
    contains(&f.verify(&[]), "a correct early refusal, not an extraction");
}
#[test]
fn margins_are_inclusive_and_apply_to_dense_and_production_workloads() {
    for name in [
        "gate_json_items_page",
        "gate_dense_json_page",
        "gate_cli_dense_json",
        "gate_cli_gzip_jsonl",
    ] {
        let f = Fixture::new(512);
        f.write(name, 40, 512, 350, 60000, 40000);
        code(&f.verify(&[]), 0);
        f.write(name, 40, 512, 351, 60000, 40000);
        f.failed("over the 350 MiB margin");
    }
    let f = Fixture::new(1024);
    let run = |f: &Fixture| {
        cli()
            .args(["memory", f.temp.0.to_str().unwrap(), "--limit-mib", "1024"])
            .output()
            .unwrap()
    };
    f.write("gate_json_items_page", 40, 1024, 700, 60000, 40000);
    code(&run(&f), 0);
    f.write("gate_json_items_page", 40, 1024, 701, 60000, 40000);
    let r = run(&f);
    code(&r, 1);
    contains(&r, "over the 700 MiB margin");
}
#[test]
fn custom_margin_and_invalid_arguments() {
    let f = Fixture::new(512);
    f.write("gate_json_items_page", 40, 512, 200, 60000, 40000);
    let r = f.verify(&["--margin-mib", "150"]);
    code(&r, 1);
    contains(&r, "over the 150 MiB margin");
    for args in [
        vec!["--margin-mib", "0"],
        vec!["--margin-mib", "512"],
        vec!["--pages", "0"],
        vec!["--pages", "18446744073709551615"],
        vec!["--pages", "-1"],
    ] {
        code(&f.verify(&args), 2);
    }
    code(
        &cli()
            .args(["memory", "missing", "--limit-mib", "0"])
            .output()
            .unwrap(),
        2,
    );
}
#[test]
fn missing_oom_counts_events_and_wrong_limit_fail() {
    for (from, to, message) in [
        (
            "events_oom=0 events_oom_kill=0",
            "",
            "cgroup record has no oom count",
        ),
        ("events_oom=0", "events_oom=1", "cgroup recorded oom events"),
        (
            "events_oom_kill=0",
            "events_oom_kill=1",
            "cgroup recorded oom_kill events",
        ),
        (
            "max_bytes=536870912",
            "max_bytes=2147483648",
            "did not run under the requested limit",
        ),
        (
            "peak_bytes=104857600",
            "peak_bytes=na",
            "memory.peak unavailable",
        ),
    ] {
        let f = Fixture::new(512);
        f.change("gate_json_items_page", 40, "log", from, to);
        f.failed(message);
    }
}
#[test]
fn missing_evidence_assertions_and_kernel_records_fail() {
    for ext in ["log", "docker"] {
        let f = Fixture::new(512);
        fs::remove_file(f.path("gate_json_items_page", 40, ext)).unwrap();
        f.failed("no evidence: the workload was not run");
    }
    for (from, to, message) in [
        ("gate-result ", "incomplete-result ", "no gate-result line"),
        ("gate-cgroup ", "incomplete-cgroup ", "no cgroup record"),
        (
            "1 passed",
            "0 passed",
            "did not report exactly one passed test",
        ),
    ] {
        let f = Fixture::new(512);
        f.change("gate_json_items_page", 40, "log", from, to);
        f.failed(message);
    }
    let f = Fixture::new(512);
    f.change(
        "gate_json_items_page",
        40,
        "docker",
        "exit_code=0 oom_killed=false",
        "exit_code=137 oom_killed=true",
    );
    f.failed("the container was OOM-killed");
    f.failed("exit status 137");
}
#[test]
fn workload_requires_one_selected_pass_and_no_ignored_tests() {
    for (from, to) in [
        ("running 1 test", "running 0 tests"),
        ("running 1 test", "no selection count"),
        ("0 ignored", "1 ignored"),
        ("; 0 ignored", ""),
    ] {
        let f = Fixture::new(512);
        f.change("gate_json_items_page", 40, "log", from, to);
        f.failed("did not report exactly one passed test");
    }
}
#[test]
fn refusal_and_extraction_are_never_interchangeable() {
    for (name, from, to, message) in [
        (
            "gate_json_items_page",
            "outcome=extracted",
            "outcome=refused",
            "the workload ended refused, the table expects extracted",
        ),
        (
            "gate_selected_limit_page",
            "outcome=refused",
            "outcome=extracted",
            "the workload ended extracted, the table expects refused",
        ),
        (
            "gate_json_items_page",
            "outcome=extracted",
            "",
            "the workload ended None, the table expects extracted",
        ),
    ] {
        let f = Fixture::new(512);
        f.change(name, 40, "log", from, to);
        f.failed(message);
    }
}
#[test]
fn fourfold_scaling_checks_count_rss_cgroup_and_tolerates_noise() {
    let name = "gate_stream_avro_append";
    for (peak, rss, records, message) in [
        (100, 60000, 159999, "not 4 times the"),
        (
            250,
            60000,
            160000,
            "cgroup peak grew from 100.0 MiB to 250.0 MiB",
        ),
        (100, 240000, 160000, "a streaming path is buffering the run"),
    ] {
        let f = Fixture::new(512);
        f.write(name, 160, 512, peak, rss, records);
        f.failed(message);
    }
    let f = Fixture::new(512);
    f.write(name, 160, 512, 100, 70240, 160000);
    code(&f.verify(&[]), 0);
    f.change(
        name,
        160,
        "log",
        "process_peak_rss_kib=70240",
        "process_peak_rss_kib=na",
    );
    f.failed("no resident-set figure to compare across scales");
}
#[test]
fn missing_or_malformed_numeric_evidence_including_single_runs_fails_closed() {
    for key in [
        "records=40000",
        "heap_peak_bytes=9000000",
        "process_peak_rss_kib=60000",
    ] {
        let f = Fixture::new(512);
        f.change("gate_cli_dense_json", 40, "log", key, "");
        f.failed("gate-result has no valid");
    }
}

#[test]
fn maintenance_metrics_are_required_and_preserved_in_summary() {
    let fixture = Fixture::new(512);
    code(&fixture.verify(&[]), 0);
    let summary = fixture.summary();
    let run = summary["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|run| run["workload"] == "gate_repartition_avro")
        .unwrap();
    assert_eq!(run["input_bytes"], 100);
    assert_eq!(run["decoder_estimate_peak_bytes"], 1024);
    for field in [
        "input_bytes=100",
        "input_files=40",
        "output_bytes=90",
        "output_files=40",
        "writer_batch_records=1000",
        "writer_batch_bytes=16777216",
        "elapsed_us=1000",
        "verification_us=100",
        "rewrite_elapsed_us=900",
        "records_per_second=1000",
        "decoder_estimate_peak_bytes=1024",
        "writer_estimate_peak_bytes=1024",
    ] {
        let fixture = Fixture::new(512);
        fixture.change("gate_repartition_avro", 40, "log", field, "");
        fixture.failed("gate-result has no valid");
    }
}
#[test]
fn workload_table_matches_every_ignored_rust_workload_without_exemptions() {
    let rows = workloads(TABLE).unwrap();
    assert_eq!(rows.len(), 32);
    assert!(
        rows.iter()
            .filter(|w| w.scaled)
            .all(|w| w.outcome == "extracted")
    );
    let mut source =
        fs::read_to_string(PathBuf::from(ROOT).join("dev/benchmarks/memory/tests/memory.rs"))
            .unwrap();
    for entry in
        fs::read_dir(PathBuf::from(ROOT).join("dev/benchmarks/memory/tests/memory")).unwrap()
    {
        let p = entry.unwrap().path();
        if p.extension().is_some_and(|e| e == "rs") {
            source.push_str(&fs::read_to_string(p).unwrap());
        }
    }
    let re = regex::Regex::new(r"#\[ignore[^\]]*\]\s*fn (gate_[a-z0-9_]+)\(\)").unwrap();
    let defined: std::collections::BTreeSet<_> =
        re.captures_iter(&source).map(|c| c[1].to_owned()).collect();
    assert_eq!(defined, rows.iter().map(|w| w.name.clone()).collect());
    for table in [
        "",
        "bad\tscaled\textracted\ttest-binary",
        "gate_x\tscaled\trefused\ttest-binary",
        "gate_x\tsingle\textracted\ttest-binary\ngate_x\tsingle\textracted\ttest-binary",
    ] {
        assert!(workloads(table).is_err());
    }
}
