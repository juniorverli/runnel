//! `runnel repair` through the binary: the commands against a loopback source and the `local`
//! destination (a repair of a local directory is a run that commits each window), and the
//! refusals before the first request on both backends.
//!
//! The source serves the rows of phase C (45 ids from January to March 2026). The pipeline reads
//! from 2026-02-01 first, so the live run commits 22 rows and leaves the 23 rows of January
//! behind its cursor; the repair of January then adds them.

use super::scenario::{Backend, Fixture, Outcome, Scenario};
use super::source::{Fault, Phase, dataset};
use serde_json::Value;

/// The native pipeline with a window end parameter and ten-day windows, reading phase C from
/// 2026-02-01.
fn scenario(name: &str, backend: Backend) -> Scenario {
    let scenario = Scenario::new(name, backend, Fixture::Native);
    scenario.edit(
        "manifest.yaml",
        "      start_param: updated_since\n",
        "      start_param: updated_since\n      end_param: updated_until\n      step: P10D\n      granularity: P1D\n",
    );
    scenario.edit(
        "pipeline.yaml",
        "start_date: \"2026-01-01\"",
        "start_date: \"2026-02-01\"",
    );
    scenario.source.set_phase(Phase::C);
    scenario
}

/// The live run, then the start date moved back to January: the January rows are behind the cursor.
fn with_january_missing(name: &str, backend: Backend) -> Scenario {
    let scenario = scenario(name, backend);
    scenario.run_key("live").assert_succeeded("the live run");
    scenario.edit(
        "pipeline.yaml",
        "start_date: \"2026-02-01\"",
        "start_date: \"2026-01-01\"",
    );
    scenario
}

fn repair(scenario: &Scenario, command: &str, args: &[&str]) -> Outcome {
    let mut all = vec!["repair", command, "--pipeline", "pipeline.yaml", "--json"];
    all.extend_from_slice(args);
    scenario.exec(&[], &all)
}

const JANUARY: [&str; 8] = [
    "--stream",
    "items",
    "--from",
    "2026-01-01",
    "--to",
    "2026-02-01",
    "--dedup",
    "replace",
];

fn run_january(scenario: &Scenario, extra: &[&str]) -> Outcome {
    let mut args = JANUARY.to_vec();
    args.extend_from_slice(&["--step", "P10D"]);
    args.extend_from_slice(extra);
    repair(scenario, "run", &args)
}

/// The code a refused command printed on standard error, in the text or the JSON form.
fn refusal(outcome: &Outcome) -> String {
    outcome
        .stderr
        .lines()
        .find_map(|line| {
            serde_json::from_str::<Value>(line)
                .ok()
                .and_then(|value| value["code"].as_str().map(str::to_owned))
        })
        .unwrap_or_else(|| outcome.stderr.clone())
}

#[test]
fn a_repair_fills_the_range_behind_the_live_cursor_and_moves_nothing_else() {
    let scenario = with_january_missing("repair-fill", Backend::Local);
    let live = scenario.recon(Phase::C);
    assert_eq!((live.rows, live.excess_rows), (22, 0), "{live:?}");
    let requests = scenario.source.request_count();

    // The plan resolves every default, prints the command, and reads no data from the source.
    let plan = repair(
        &scenario,
        "plan",
        &[
            "--stream",
            "items",
            "--to",
            "2026-02-01",
            "--dedup",
            "replace",
        ],
    );
    assert_eq!(plan.exit, Some(0), "{plan:?}");
    let plan = plan.json();
    assert_eq!(plan["range"]["from"], "2026-01-01T00:00:00Z");
    assert_eq!(plan["range"]["from_basis"], "start_date");
    assert_eq!(plan["range"]["to_basis"], "argument");
    assert_eq!(
        plan["step"],
        serde_json::json!({"value": "P10D", "basis": "manifest"})
    );
    assert_eq!(plan["windows"], 4);
    assert_eq!(plan["repair_id"], Value::Null);
    assert_eq!(plan["cursor_field"], "updated_at");
    // The counts come from the commit pointer: the directory is not date-partitioned, so the plan
    // gives the whole stream's 22 committed rows and a listing of the 31 days with no count.
    assert_eq!(plan["count"]["basis"], "metadata");
    assert_eq!(plan["count"]["partition_column"], Value::Null);
    assert_eq!(plan["totals"]["rows"], 22, "{plan}");
    assert_eq!(plan["days"].as_array().map(Vec::len), Some(31));
    assert_eq!(plan["days"][0]["rows"], Value::Null);
    assert_eq!(plan["gaps"], serde_json::json!([]));
    assert!(
        plan["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|warning| warning["code"] == "not_date_partitioned")
    );
    assert_eq!(
        scenario.source.request_count(),
        requests,
        "a plan makes no request"
    );

    // The run takes the plan's arguments unchanged and commits one window at a time.
    let run = run_january(&scenario, &[]);
    assert_eq!(run.exit, Some(0), "{run:?}");
    let run = run.json();
    assert_eq!(run["repair_id"], "r1", "{run}");
    assert_eq!(run["repair_status"], "complete");
    assert_eq!(run["ran"], true);
    assert_eq!(run["run_state"], "succeeded");
    assert_eq!(run["stopped_by"], "range_end");
    assert_eq!(run["windows"]["committed_this_run"], 4);
    assert_eq!(run["windows"]["remaining"], 0);
    assert_eq!(run["rows"]["written"], 23);
    assert_eq!(run["done_through"], "2026-02-01T00:00:00Z");
    assert_eq!(run["run_arguments"], Value::Null);
    assert_eq!(
        run["checkpoint_outputs"].as_array().map(Vec::len),
        Some(3),
        "{run}"
    );

    // Every row is there once, and the live cursor is what the live run left.
    let after = scenario.recon(Phase::C);
    after.assert_no_loss("after the repair");
    assert_eq!(
        (after.rows, after.distinct_ids, after.excess_rows),
        (45, 45, 0),
        "{after:?}"
    );
    assert_eq!(after.cursor, live.cursor, "the live cursor did not move");
    assert!(!after.active, "the lease is free");

    // The same command answers `complete` and asks the source for nothing.
    let requests = scenario.source.request_count();
    let again = run_january(&scenario, &[]);
    assert_eq!(again.exit, Some(0), "{again:?}");
    assert_eq!(again.json()["ran"], false);
    assert_eq!(again.json()["repair_status"], "complete");
    assert_eq!(scenario.source.request_count(), requests);

    // The repair is listed, and abandoning it removes the entry and no row.
    let list = repair(&scenario, "list", &[]).json();
    assert_eq!(list["active_repair_id"], Value::Null);
    assert_eq!(list["repairs"].as_array().map(Vec::len), Some(1), "{list}");
    let item = &list["repairs"][0];
    assert_eq!(
        (
            item["id"].as_str(),
            item["status"].as_str(),
            item["stream"].as_str()
        ),
        (Some("r1"), Some("complete"), Some("items"))
    );
    assert_eq!(item["counts"]["rows_written"], 23);
    assert_eq!(item["windows_total"], 4);
    assert_eq!(item["active"], false);
    assert!(item.get("key").is_none() && item.get("live_cursor_at_creation").is_none());
    let abandon = repair(&scenario, "abandon", &["r1"]);
    assert_eq!(abandon.exit, Some(0), "{abandon:?}");
    let abandoned = abandon.json();
    assert_eq!(abandoned["previous_status"], "complete");
    assert_eq!(abandoned["rows_written"], 23);
    assert_eq!(abandoned["windows_committed"], 4);
    assert_eq!(
        repair(&scenario, "list", &[]).json()["repairs"],
        serde_json::json!([])
    );
    assert_eq!(scenario.recon(Phase::C).rows, 45);
    let missing = repair(&scenario, "abandon", &["r1"]);
    assert_eq!(missing.exit, Some(1), "{missing:?}");
    assert_eq!(refusal(&missing), "RNL-REPAIR-NOT-FOUND");
}

#[test]
fn a_repair_stopped_by_the_window_limit_continues_where_it_ended() {
    let scenario = with_january_missing("repair-limit", Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "streams:\n",
        "limits:\n  max_partitions: 2\nstreams:\n",
    );
    let first = run_january(&scenario, &[]);
    assert_eq!(first.exit, Some(0), "{first:?}");
    let first = first.json();
    assert_eq!(first["repair_status"], "open", "{first}");
    assert_eq!(first["stopped_by"], "window_limit");
    assert_eq!(first["windows"]["committed_this_run"], 2);
    assert_eq!(first["windows"]["remaining"], 2);
    assert_eq!(first["done_through"], "2026-01-21T00:00:00Z");
    assert_eq!(first["run_arguments"]["from"], "2026-01-01T00:00:00Z");
    let partial = scenario.recon(Phase::C);
    assert_eq!(
        (partial.rows, partial.excess_rows),
        (22 + 17, 0),
        "{partial:?}"
    );

    // The open repair blocks an overlapping one until it is continued or abandoned.
    let overlap = repair(
        &scenario,
        "run",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-15",
            "--to",
            "2026-01-25",
            "--dedup",
            "replace",
            "--step",
            "P5D",
        ],
    );
    assert_eq!(overlap.exit, Some(2), "{overlap:?}");
    assert_eq!(refusal(&overlap), "RNL-REPAIR-OVERLAP");

    // The same arguments continue after the last committed window, with a longer step.
    let rest = run_january(&scenario, &[]);
    assert_eq!(rest.exit, Some(0), "{rest:?}");
    let rest = rest.json();
    assert_eq!(rest["repair_id"], "r1");
    assert_eq!(rest["repair_status"], "complete");
    assert_eq!(rest["windows"]["committed_this_run"], 2);
    assert_eq!(rest["windows"]["committed_total"], 4);
    let done = scenario.recon(Phase::C);
    done.assert_no_loss("after the second run");
    assert_eq!((done.rows, done.excess_rows), (45, 0), "{done:?}");
}

#[test]
fn max_runs_chains_the_runs_of_one_repair() {
    let scenario = with_january_missing("repair-chain", Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "streams:\n",
        "limits:\n  max_partitions: 2\nstreams:\n",
    );
    let chained = run_january(&scenario, &["--max-runs", "3"]);
    assert_eq!(chained.exit, Some(0), "{chained:?}");
    let chained = chained.json();
    assert_eq!(chained["runs"], 2, "{chained}");
    assert_eq!(chained["repair_status"], "complete");
    assert_eq!(chained["windows"]["committed_total"], 4);
    scenario.recon(Phase::C).assert_no_loss("after the chain");
}

#[test]
fn the_plan_refuses_what_the_run_would_refuse_before_it_asks_the_source_for_anything() {
    let scenario = with_january_missing("repair-refusals", Backend::Local);
    let requests = scenario.source.request_count();
    let cases: &[(&[&str], &str)] = &[
        (
            &[
                "--stream",
                "items",
                "--to",
                "2026-02-01",
                "--dedup",
                "replace",
                "--low-ratio=-1",
            ],
            "low_ratio_invalid",
        ),
        (
            &["--stream", "nope", "--dedup", "replace"],
            "RNL-REPAIR-STREAM-NOT-SELECTED",
        ),
        (
            &[
                "--stream",
                "items",
                "--from",
                "2026-02-01",
                "--to",
                "2026-01-01",
                "--dedup",
                "replace",
            ],
            "RNL-REPAIR-WINDOW-INVALID",
        ),
        (
            &[
                "--stream",
                "items",
                "--from",
                "2026-01-01T12:00:00Z",
                "--to",
                "2026-02-01",
                "--dedup",
                "replace",
            ],
            "RNL-REPAIR-WINDOW-UNALIGNED",
        ),
        (
            &[
                "--stream",
                "items",
                "--to",
                "2026-02-01",
                "--dedup",
                "replace",
                "--step",
                "P11D",
            ],
            "RNL-REPAIR-STEP-INVALID",
        ),
        (
            &[
                "--stream",
                "items",
                "--to",
                "2099-01-01",
                "--dedup",
                "replace",
            ],
            "RNL-REPAIR-TO-AHEAD-OF-CURSOR",
        ),
        (
            &[
                "--stream",
                "items",
                "--from",
                "2025-12-01",
                "--to",
                "2026-02-01",
                "--dedup",
                "replace",
            ],
            "RNL-REPAIR-BEFORE-START-DATE",
        ),
    ];
    for (args, code) in cases {
        let outcome = repair(&scenario, "plan", args);
        assert_eq!(outcome.exit, Some(2), "{args:?}: {outcome:?}");
        assert_eq!(refusal(&outcome), *code, "{args:?}: {outcome:?}");
    }
    // The same range with the flag that allows it plans.
    let allowed = repair(
        &scenario,
        "plan",
        &[
            "--stream",
            "items",
            "--from",
            "2025-12-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "replace",
            "--allow-before-start-date",
        ],
    );
    assert_eq!(allowed.exit, Some(0), "{allowed:?}");
    assert_eq!(
        allowed.json()["run_arguments"]["allow_before_start_date"],
        true
    );
    assert_eq!(scenario.source.request_count(), requests);
    assert!(scenario.recon(Phase::C).rows == 22, "nothing was written");
}

#[test]
fn a_pipeline_that_never_ran_has_no_cursor_to_repair_behind() {
    let scenario = scenario("repair-never-ran", Backend::Local);
    let plan = repair(
        &scenario,
        "plan",
        &["--stream", "items", "--dedup", "replace"],
    );
    assert_eq!(plan.exit, Some(2), "{plan:?}");
    // The directory does not exist yet, so there is no commit pointer to read.
    assert_eq!(refusal(&plan), "pipeline_not_found", "{plan:?}");
    assert!(
        !scenario.local_store().exists(),
        "a command that starts no run creates nothing"
    );
    let list = repair(&scenario, "list", &[]);
    assert_eq!(
        (list.exit, refusal(&list).as_str()),
        (Some(2), "pipeline_not_found")
    );
    assert_eq!(scenario.source.request_count(), 0);
}

/// A destination that names no repair in its manifest takes no part in one: every command refuses
/// it at the preflight with the registered code and a sentence that names the destination type,
/// before the source is asked for anything and before anything is created. `devnull` keeps no
/// rows and no commit state, so it is one of the destinations that stay refused (the others are
/// listed in `docs/reference/repair.md`); the object stores and the table destinations repair.
#[test]
fn a_destination_without_repair_is_refused_by_every_command_naming_its_type() {
    let scenario = scenario("repair-no-destination", Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "  manifest: local\n  config:\n    path: data\n    format: parquet\n",
        "  manifest: devnull\n",
    );
    // `devnull` keeps no cursor, so the pipeline is valid only as a full refresh: the repair's
    // refusal of the destination comes before any look at the stream's cursor.
    scenario.edit(
        "pipeline.yaml",
        "    sync_mode: incremental\n",
        "    sync_mode: full_refresh\n",
    );
    for (command, args) in [
        ("plan", &JANUARY[..]),
        (
            "run",
            &[JANUARY.as_slice(), &["--step", "P10D"]].concat()[..],
        ),
        ("list", &[][..]),
        ("abandon", &["r1"][..]),
    ] {
        let outcome = repair(&scenario, command, args);
        assert_eq!(outcome.exit, Some(2), "{command}: {outcome:?}");
        assert_eq!(
            refusal(&outcome),
            "RNL-REPAIR-DESTINATION-UNSUPPORTED",
            "{command}: {outcome:?}"
        );
        assert!(
            outcome.stderr.contains("devnull"),
            "{command} names the destination type: {outcome:?}"
        );
    }
    assert_eq!(scenario.source.request_count(), 0);
    assert!(
        !scenario.local_store().exists(),
        "a refused repair creates no destination"
    );
}

#[test]
fn the_commands_are_explicit_and_have_no_default_path() {
    let scenario = scenario("repair-usage", Backend::Local);
    for args in [
        &["repair"][..],
        &["repair", "--pipeline", "pipeline.yaml"][..],
        // `run` takes the range and the step; only a left-out `--dedup` is resolved for it.
        &[
            "repair",
            "run",
            "--pipeline",
            "pipeline.yaml",
            "--stream",
            "items",
        ][..],
        &[
            "repair",
            "run",
            "--pipeline",
            "pipeline.yaml",
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "replace",
        ][..],
        &["repair", "run", "--dry-run", "--pipeline", "pipeline.yaml"][..],
        &["repair", "abandon", "--pipeline", "pipeline.yaml"][..],
        &["repair", "backfill", "--pipeline", "pipeline.yaml"][..],
    ] {
        let outcome = scenario.exec(&[], args);
        assert_eq!(outcome.exit, Some(64), "{args:?}: {outcome:?}");
    }
    assert_eq!(scenario.source.request_count(), 0);
}

#[test]
fn skip_existing_and_when_changed_deduplicate_against_committed_parquet_rows() {
    let scenario = with_january_missing("repair-dedup", Backend::Local);
    // Omitting --dedup on a stream with a primary key resolves skip_existing.
    let plan = repair(
        &scenario,
        "plan",
        &["--stream", "items", "--to", "2026-02-01"],
    );
    assert_eq!(plan.exit, Some(0), "{plan:?}");
    let plan = plan.json();
    assert_eq!(plan["dedup"]["value"], "skip_existing");
    assert_eq!(plan["dedup"]["basis"], "primary_key");

    // First repair fills January with 23 rows.
    let first = repair(
        &scenario,
        "run",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "skip_existing",
            "--step",
            "P10D",
        ],
    );
    assert_eq!(first.exit, Some(0), "{first:?}");
    let first = first.json();
    assert_eq!(first["rows"]["written"], 23, "{first}");
    assert_eq!(first["rows"]["skipped_existing"], 0, "{first}");

    // Abandon r1 and repair the same range again with skip_existing: every row is skipped.
    assert_eq!(repair(&scenario, "abandon", &["r1"]).exit, Some(0));
    let second = repair(
        &scenario,
        "run",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "skip_existing",
            "--step",
            "P10D",
        ],
    );
    assert_eq!(second.exit, Some(0), "{second:?}");
    let second = second.json();
    assert_eq!(second["repair_id"], "r2", "{second}");
    assert_eq!(second["repair_status"], "complete");
    assert_eq!(second["rows"]["written"], 0, "{second}");
    assert_eq!(second["rows"]["skipped_existing"], 23, "{second}");
    assert_eq!(scenario.recon(Phase::C).rows, 45);

    // Abandon r2 and repair with when_changed: identical rows are skipped unchanged.
    assert_eq!(repair(&scenario, "abandon", &["r2"]).exit, Some(0));
    let third = repair(
        &scenario,
        "run",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "when_changed",
            "--step",
            "P10D",
        ],
    );
    assert_eq!(third.exit, Some(0), "{third:?}");
    let third = third.json();
    assert_eq!(third["repair_id"], "r3", "{third}");
    assert_eq!(third["repair_status"], "complete");
    assert_eq!(third["rows"]["written"], 0, "{third}");
    assert_eq!(third["rows"]["skipped_unchanged"], 23, "{third}");
    assert_eq!(scenario.recon(Phase::C).rows, 45);
}

#[test]
fn an_abandoned_repair_leaves_no_unreferenced_staged_object() {
    let scenario = with_january_missing("repair-abandon-clean", Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "streams:\n",
        "limits:\n  max_partitions: 2\nstreams:\n",
    );
    let partial = run_january(&scenario, &[]);
    assert_eq!(partial.exit, Some(0), "{partial:?}");
    assert_eq!(partial.json()["repair_status"], "open");

    let abandoned = repair(&scenario, "abandon", &["r1"]);
    assert_eq!(abandoned.exit, Some(0), "{abandoned:?}");
    assert_eq!(abandoned.json()["previous_status"], "open");

    let list = repair(&scenario, "list", &[]).json();
    let pipeline_id = list["pipeline_id"].as_str().expect("pipeline_id");
    // Inspect the local store: every staged object on disk is referenced by the commit pointer's view.
    let store = super::recon::Store::local(&scenario.local_store());
    let (_, pointer) = store.pointer(pipeline_id).expect("commit pointer exists");
    let mut referenced = std::collections::BTreeSet::new();
    for view in pointer["streams"].as_object().unwrap().values() {
        for obj in view["objects"].as_array().unwrap() {
            referenced.insert(obj["path"].as_str().unwrap().to_owned());
        }
    }
    let unreferenced: Vec<&String> = store
        .objects
        .keys()
        .filter(|name| name.contains("staging/") && !referenced.contains(*name))
        .collect();
    assert!(
        unreferenced.is_empty(),
        "abandoned repair left unreferenced staged objects: {unreferenced:?}"
    );
}

#[test]
fn plan_count_data_and_source_report_daily_counts_and_partial_limits() {
    let scenario = with_january_missing("repair-plan-counts", Backend::Local);
    let requests_before = scenario.source.request_count();

    // --count data reads committed Parquet objects and makes zero source requests, giving per-day
    // counts even though the stream is not date-partitioned.
    let data_plan = repair(
        &scenario,
        "plan",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-03-01",
            "--dedup",
            "skip_existing",
            "--count",
            "data",
        ],
    );
    assert_eq!(data_plan.exit, Some(0), "{data_plan:?}");
    let data_plan = data_plan.json();
    assert_eq!(data_plan["count"]["basis"], "data");
    assert_eq!(data_plan["count"]["partial"], false);
    assert_eq!(data_plan["count"]["counted_through"], Value::Null);
    assert_eq!(
        scenario.source.request_count(),
        requests_before,
        "--count data makes zero API requests"
    );
    // January is empty (0 committed rows), February has rows committed from the live run.
    let jan1 = &data_plan["days"][0];
    assert_eq!(jan1["day"], "2026-01-01");
    assert_eq!(jan1["rows"], 0);
    assert_eq!(jan1["flag"], "empty");
    assert!(
        data_plan["totals"]["rows"].as_u64().unwrap_or(0) > 0,
        "February rows should be counted in totals: {data_plan}"
    );

    // --count source reads the source without writing anything, reporting source_rows, would_write,
    // and would_skip under skip_existing.
    let source_plan = repair(
        &scenario,
        "plan",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "skip_existing",
            "--count",
            "source",
        ],
    );
    assert_eq!(source_plan.exit, Some(0), "{source_plan:?}");
    let source_plan = source_plan.json();
    assert_eq!(source_plan["count"]["basis"], "source");
    assert_eq!(source_plan["count"]["partial"], false);
    assert_eq!(
        source_plan["count"]["counted_through"],
        "2026-02-01T00:00:00Z"
    );
    let total_source: u64 = source_plan["days"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["source_rows"].as_u64().unwrap())
        .sum();
    let total_write: u64 = source_plan["days"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["would_write"].as_u64().unwrap())
        .sum();
    let total_skip: u64 = source_plan["days"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["would_skip"].as_u64().unwrap())
        .sum();
    assert_eq!((total_source, total_write, total_skip), (23, 23, 0));
    // Nothing was written and no repair entry was created.
    assert_eq!(scenario.recon(Phase::C).rows, 22);
    assert_eq!(
        repair(&scenario, "list", &[]).json()["repairs"],
        serde_json::json!([])
    );

    // After running the repair, --count source with skip_existing predicts 0 would_write, 23 would_skip.
    assert_eq!(
        repair(
            &scenario,
            "run",
            &[
                "--stream",
                "items",
                "--from",
                "2026-01-01",
                "--to",
                "2026-02-01",
                "--dedup",
                "skip_existing",
                "--step",
                "P10D",
            ],
        )
        .exit,
        Some(0)
    );
    let after_source = repair(
        &scenario,
        "plan",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "skip_existing",
            "--count",
            "source",
        ],
    );
    assert_eq!(after_source.exit, Some(0), "{after_source:?}");
    let after_source = after_source.json();
    let total_write: u64 = after_source["days"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["would_write"].as_u64().unwrap())
        .sum();
    let total_skip: u64 = after_source["days"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["would_skip"].as_u64().unwrap())
        .sum();
    assert_eq!((total_write, total_skip), (0, 23));

    // A partition limit stops --count source with partial=true and counted_through.
    scenario.edit(
        "pipeline.yaml",
        "streams:\n",
        "limits:\n  max_partitions: 2\nstreams:\n",
    );
    let partial = repair(
        &scenario,
        "plan",
        &[
            "--stream",
            "items",
            "--from",
            "2026-01-01",
            "--to",
            "2026-02-01",
            "--dedup",
            "skip_existing",
            "--count",
            "source",
        ],
    );
    assert_eq!(partial.exit, Some(0), "{partial:?}");
    let partial = partial.json();
    assert_eq!(partial["count"]["partial"], true);
    assert_eq!(partial["count"]["counted_through"], "2026-01-21T00:00:00Z");
}

const QUALITY_BLOCK: &str =
    "    sync_mode: incremental\n    quality:\n      min_records:\n        count: ";

/// The whole text a command printed, for a code that may sit in the result or on standard error.
fn printed(outcome: &Outcome) -> String {
    format!("{} {}", outcome.stdout, outcome.stderr)
}

fn january_with(dedup: &str) -> Vec<&str> {
    vec![
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        dedup,
        "--step",
        "P10D",
    ]
}

#[test]
fn a_parquet_repair_passes_its_quality_checks_through_the_sink_wrapper_and_a_failed_window_changes_nothing()
 {
    let scenario = with_january_missing("repair-quality", Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "    sync_mode: incremental\n",
        &format!("{QUALITY_BLOCK}1000\n"),
    );
    // The range ends on the 31st, where the source has rows in every window (a window that holds no
    // row at all fails `min_records` too). Every window holds fewer than 1000 rows: the first one
    // fails its check and nothing is committed.
    let mut args = january_with("skip_existing");
    let to = args
        .iter()
        .position(|arg| *arg == "2026-02-01")
        .expect("the end");
    args[to] = "2026-01-31";
    let failed = repair(&scenario, "run", &args);
    assert_ne!(failed.exit, Some(0), "{failed:?}");
    assert!(
        printed(&failed).contains("RNL-QUALITY-CHECK-FAILED"),
        "the quality check, not the committed-row read, stopped the repair: {failed:?}"
    );
    assert_eq!(
        scenario.recon(Phase::C).rows,
        22,
        "a failed window wrote nothing"
    );

    // With the check relaxed the same repair reads the committed rows through the wrapper, passes
    // every window and commits them.
    scenario.edit(
        "pipeline.yaml",
        "        count: 1000\n",
        "        count: 1\n",
    );
    let passed = repair(&scenario, "run", &args);
    assert_eq!(passed.exit, Some(0), "{passed:?}");
    let passed = passed.json();
    assert_eq!(passed["repair_status"], "complete", "{passed}");
    assert_eq!(passed["rows"]["written"], 23, "{passed}");
    assert_eq!(scenario.recon(Phase::C).rows, 45);
}

#[test]
fn when_changed_reads_an_omitted_optional_column_as_the_null_the_storage_returns() {
    let scenario = scenario("repair-optional-column", Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "      updated_at: { type: string }\n",
        "      updated_at: { type: string }\n      region: { type: string }\n",
    );
    scenario.run_key("live").assert_succeeded("the live run");
    scenario.edit(
        "pipeline.yaml",
        "start_date: \"2026-02-01\"",
        "start_date: \"2026-01-01\"",
    );
    // The source never sends `region`: the rows are written without it and read back with a null.
    let first = repair(&scenario, "run", &january_with("skip_existing"));
    assert_eq!(first.exit, Some(0), "{first:?}");
    assert_eq!(first.json()["rows"]["written"], 23, "{first:?}");
    assert_eq!(repair(&scenario, "abandon", &["r1"]).exit, Some(0));
    let again = repair(&scenario, "run", &january_with("when_changed"));
    assert_eq!(again.exit, Some(0), "{again:?}");
    let again = again.json();
    assert_eq!(again["rows"]["written"], 0, "{again}");
    assert_eq!(again["rows"]["skipped_unchanged"], 23, "{again}");
    assert_eq!(scenario.recon(Phase::C).rows, 45);
}

#[test]
fn repair_reads_a_view_that_mixes_the_schema_it_was_written_under_and_the_one_it_adopted() {
    // Windows commit one by one. The source fails on its fourth request, after two windows: the
    // view holds the 17 rows of the first schema, and the cursor stays inside January.
    let scenario = Scenario::new("repair-mixed-schema", Backend::Local, Fixture::Native);
    scenario.edit(
        "manifest.yaml",
        "      start_param: updated_since\n",
        "      start_param: updated_since\n      end_param: updated_until\n      step: P10D\n      granularity: P1D\n",
    );
    scenario.edit(
        "pipeline.yaml",
        "streams:\n",
        "commit_granularity: window\nstreams:\n",
    );
    scenario.source.set_phase(Phase::C);
    scenario.source.fault(Fault::Status {
        page: 4,
        code: 500,
        times: 100,
    });
    scenario
        .run(&["--idempotency-key", "live-1", "--max-retries=1"])
        .assert_failed_with("execution_failed", "the first schema stops in the middle");
    scenario.source.fault(Fault::None);
    assert_eq!(scenario.recon(Phase::C).rows, 17);
    // The next live run adds one optional column: the view keeps the first run's object and adopts
    // the new identity for the objects after it.
    scenario.edit(
        "pipeline.yaml",
        "      updated_at: { type: string }\n",
        "      updated_at: { type: string }\n      region: { type: string }\n",
    );
    scenario
        .run_key("live-2")
        .assert_succeeded("the second schema");
    let view = scenario.recon(Phase::C);
    assert_eq!(
        view.rows, 45,
        "the view holds the first schema's 17 rows and the second one's 28: {view:?}"
    );
    let requests = scenario.source.request_count();

    let range = ["--from", "2026-01-01", "--to", "2026-03-01"];
    let with = |dedup: &'static str, extra: &[&'static str]| {
        let mut args = vec!["--stream", "items"];
        args.extend(range);
        args.extend(["--dedup", dedup, "--step", "P10D"]);
        args.extend(extra);
        args
    };
    let counts = repair(&scenario, "plan", &with("replace", &["--count", "data"]));
    assert_eq!(counts.exit, Some(0), "{counts:?}");
    let counts = counts.json();
    assert_eq!(counts["count"]["basis"], "data", "{counts}");
    assert_eq!(
        counts["totals"]["rows"], 40,
        "the rows of both schemas in January and February: {counts}"
    );
    assert_eq!(
        scenario.source.request_count(),
        requests,
        "no request to count the data"
    );

    // Skipping what the folder holds needs the same read: every row of the range is in the view.
    let repaired = repair(&scenario, "run", &with("skip_existing", &[]));
    assert_eq!(repaired.exit, Some(0), "{repaired:?}");
    let repaired = repaired.json();
    assert_eq!(repaired["rows"]["written"], 0, "{repaired}");
    assert_eq!(repaired["rows"]["skipped_existing"], 40, "{repaired}");
    assert_eq!(scenario.recon(Phase::C).rows, 45);
}

// ---- Avro, CSV and ORC views: `replace` and the merge of an `append_deduped` stream ----------------
//
// The proof elsewhere reads Parquet. These tests run the repair on a `local` destination whose
// output format is another one, and read what the view holds back with that format's reader.
// ORC objects are counted by the records the commit pointer names for them (the reader needs the
// stream's format schema, which the test does not have).

/// One row of the view: id, name, cursor value.
type Row = (i64, String, String);

/// The key of stream `items` in the commit pointer.
const STREAM_KEY: &str = "[null,\"items\"]";

/// The rows of `phase` as the source serves them, sorted.
fn expected_rows(phase: Phase) -> Vec<Row> {
    let mut rows: Vec<Row> = dataset(phase)
        .into_iter()
        .map(|(id, row)| {
            (
                id,
                row["name"].as_str().unwrap_or("").to_owned(),
                row["updated_at"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect();
    rows.sort();
    rows
}

/// The live run of phase C from 2026-02-01 into a `local` destination of `format`, then the start
/// date moved back to January: the January rows are behind the cursor.
fn january_missing_as(name: &str, format: &str) -> Scenario {
    let scenario = scenario(name, Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "    format: parquet\n",
        &format!("    format: {format}\n"),
    );
    scenario.run_key("live").assert_succeeded("the live run");
    scenario.edit(
        "pipeline.yaml",
        "start_date: \"2026-02-01\"",
        "start_date: \"2026-01-01\"",
    );
    scenario
}

/// The records the commit pointer names and the bytes of each object of the stream's view.
fn view_bodies(scenario: &Scenario) -> Vec<(u64, Vec<u8>)> {
    let store = scenario.store();
    let (_, pointer) = store
        .pointer(&scenario.pipeline)
        .expect("the destination has a commit pointer");
    let view = &pointer["streams"][STREAM_KEY];
    let mut objects: Vec<Value> = Vec::new();
    for segment in view["segments"].as_array().into_iter().flatten() {
        let path = segment["path"].as_str().expect("a segment path");
        let (_, body) = store
            .objects
            .get(path)
            .unwrap_or_else(|| panic!("the view segment {path} is missing"));
        let document: Value = serde_json::from_slice(body).expect("a view segment is JSON");
        objects.extend(document["objects"].as_array().cloned().unwrap_or_default());
    }
    objects.extend(view["objects"].as_array().cloned().unwrap_or_default());
    objects
        .iter()
        .map(|object| {
            let path = object["path"].as_str().expect("an object path");
            let (_, body) = store
                .objects
                .get(path)
                .unwrap_or_else(|| panic!("the view object {path} is missing"));
            (object["records"].as_u64().unwrap_or(0), body.clone())
        })
        .collect()
}

/// How many records the commit pointer says the view holds.
fn view_records(scenario: &Scenario) -> u64 {
    view_bodies(scenario)
        .iter()
        .map(|(records, _)| records)
        .sum()
}

/// The committed cursor of stream `items`.
fn live_cursor(scenario: &Scenario) -> Option<String> {
    let (_, pointer) = scenario.store().pointer(&scenario.pipeline)?;
    pointer["cursor_states"][STREAM_KEY]["value"]
        .as_str()
        .map(str::to_owned)
}

/// Every row of an Avro view, sorted.
fn avro_rows(scenario: &Scenario) -> Vec<Row> {
    let mut rows = Vec::new();
    for (records, body) in view_bodies(scenario) {
        let decoded = runnel_formats::decode_avro_records(&body, 64 << 20, 1_000_000)
            .unwrap_or_else(|error| panic!("an unreadable Avro object: {error:?}"));
        assert_eq!(decoded.len() as u64, records, "the pointer's record count");
        for row in decoded {
            rows.push((
                row["id"].as_i64().expect("an integer id"),
                row["name"].as_str().expect("a name").to_owned(),
                row["updated_at"]
                    .as_str()
                    .expect("a cursor value")
                    .to_owned(),
            ));
        }
    }
    rows.sort();
    rows
}

/// The records of a CSV text (RFC 4180: quoted fields, doubled quotes, line breaks inside quotes).
fn csv_records(text: &str) -> Vec<Vec<String>> {
    let mut records = Vec::new();
    let (mut record, mut field) = (Vec::new(), String::new());
    let mut quoted = false;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if quoted && chars.peek() == Some(&'"') => {
                chars.next();
                field.push('"');
            }
            '"' => quoted = !quoted,
            ',' if !quoted => record.push(std::mem::take(&mut field)),
            '\r' if !quoted => {}
            '\n' if !quoted => {
                record.push(std::mem::take(&mut field));
                records.push(std::mem::take(&mut record));
            }
            _ => field.push(c),
        }
    }
    if !field.is_empty() || !record.is_empty() {
        record.push(field);
        records.push(record);
    }
    records
}

/// Every row of a CSV view, sorted: each object is a header row and its rows.
fn csv_rows(scenario: &Scenario) -> Vec<Row> {
    let mut rows = Vec::new();
    for (records, body) in view_bodies(scenario) {
        let text = String::from_utf8(body).expect("CSV is UTF-8");
        let mut lines = csv_records(&text).into_iter();
        let header = lines.next().expect("a CSV object has a header row");
        let column = |name: &str| {
            header
                .iter()
                .position(|candidate| candidate == name)
                .unwrap_or_else(|| panic!("the CSV header {header:?} has no {name}"))
        };
        let (id, name, updated_at) = (column("id"), column("name"), column("updated_at"));
        let before = rows.len();
        for line in lines {
            rows.push((
                line[id].parse().expect("an integer id"),
                line[name].clone(),
                line[updated_at].clone(),
            ));
        }
        assert_eq!(
            (rows.len() - before) as u64,
            records,
            "the pointer's record count"
        );
    }
    rows.sort();
    rows
}

/// A repair with `--dedup replace` whose period the source answered differently the first time:
/// the first repair (the source serves phase A, where ids 3 and 7 are dated in January) writes 25
/// January rows next to the live run's 22; the same range again after the source serves phase C
/// (ids 3 and 7 moved to February) replaces them with 23. `rows` reads the view back when the
/// format has a reader in the test.
fn replace_a_period_of(format: &str, rows: Option<fn(&Scenario) -> Vec<Row>>) {
    let scenario = january_missing_as(&format!("repair-replace-{format}"), format);
    assert_eq!(view_records(&scenario), 22, "{format}: the live run's rows");
    let cursor = live_cursor(&scenario);
    assert!(cursor.is_some(), "{format}: the live run set a cursor");

    scenario.source.set_phase(Phase::A);
    let first = run_january(&scenario, &[]);
    assert_eq!(first.exit, Some(0), "{format}: {first:?}");
    let first = first.json();
    assert_eq!(first["repair_id"], "r1", "{format}: {first}");
    assert_eq!(first["repair_status"], "complete", "{format}: {first}");
    assert_eq!(first["rows"]["written"], 25, "{format}: {first}");
    assert_eq!(
        view_records(&scenario),
        47,
        "{format}: 22 live rows and 25 repaired"
    );
    if let Some(read) = rows {
        let seen = read(&scenario);
        assert_eq!(seen.len(), 47, "{format}");
        for january in [
            (3, "item-003".to_owned(), "2026-01-04".to_owned()),
            (7, "item-007".to_owned(), "2026-01-08".to_owned()),
        ] {
            assert!(seen.contains(&january), "{format}: {january:?} in {seen:?}");
        }
    }

    // The source now dates ids 3 and 7 in February: the repair of January removes their January
    // rows, replaces the other 23 and leaves the February rows alone.
    assert_eq!(repair(&scenario, "abandon", &["r1"]).exit, Some(0));
    scenario.source.set_phase(Phase::C);
    let second = run_january(&scenario, &[]);
    assert_eq!(second.exit, Some(0), "{format}: {second:?}");
    let second = second.json();
    assert_eq!(second["repair_id"], "r2", "{format}: {second}");
    assert_eq!(second["repair_status"], "complete", "{format}: {second}");
    assert_eq!(second["rows"]["written"], 23, "{format}: {second}");
    assert_eq!(second["rows"]["removed"], 25, "{format}: {second}");
    assert_eq!(view_records(&scenario), 45, "{format}: one row per id");
    if let Some(read) = rows {
        assert_eq!(
            read(&scenario),
            expected_rows(Phase::C),
            "{format}: the view holds exactly the source's rows"
        );
    }
    assert_eq!(
        live_cursor(&scenario),
        cursor,
        "{format}: the live cursor did not move"
    );

    // The same range again finds the repair complete and reads nothing.
    let requests = scenario.source.request_count();
    let again = run_january(&scenario, &[]);
    assert_eq!(again.exit, Some(0), "{format}: {again:?}");
    assert_eq!(again.json()["ran"], false, "{format}");
    assert_eq!(scenario.source.request_count(), requests, "{format}");
}

#[test]
fn an_avro_view_has_its_period_replaced_by_a_repair() {
    replace_a_period_of("avro", Some(avro_rows));
}

#[test]
fn a_csv_view_has_its_period_replaced_by_a_repair() {
    replace_a_period_of("csv", Some(csv_rows));
}

#[test]
fn an_orc_view_has_its_period_replaced_by_a_repair() {
    replace_a_period_of("orc", None);
}

#[test]
fn skip_existing_and_when_changed_refuse_avro_csv_and_orc_views_before_any_request() {
    for format in ["avro", "csv", "orc"] {
        let scenario = january_missing_as(&format!("repair-keys-{format}"), format);
        let requests = scenario.source.request_count();
        let before = view_bodies(&scenario);
        for dedup in ["skip_existing", "when_changed"] {
            for command in ["plan", "run"] {
                let outcome = repair(&scenario, command, &january_with(dedup));
                assert_eq!(
                    outcome.exit,
                    Some(2),
                    "{format} {dedup} {command}: {outcome:?}"
                );
                assert_eq!(
                    refusal(&outcome),
                    "RNL-REPAIR-DEDUP-FORMAT-UNSUPPORTED",
                    "{format} {dedup} {command}: {outcome:?}"
                );
            }
        }
        assert_eq!(scenario.source.request_count(), requests, "{format}");
        assert_eq!(
            view_bodies(&scenario),
            before,
            "{format}: nothing was written"
        );
    }
}

#[test]
fn a_repair_of_an_avro_append_deduped_stream_merges_by_key_and_the_newest_cursor_wins() {
    let scenario = scenario("repair-merge-avro", Backend::Local);
    scenario.edit(
        "pipeline.yaml",
        "    format: parquet\n",
        "    format: avro\n",
    );
    scenario.edit(
        "pipeline.yaml",
        "  write_mode: append\n",
        "  write_mode: append_deduped\n",
    );
    // A deduplicated stream with a cursor needs the cursor as a typed destination column.
    scenario.edit(
        "pipeline.yaml",
        "      updated_at: { type: string }\n",
        "      updated_at: { type: string, format: date }\n",
    );
    scenario.run_key("live").assert_succeeded("the live run");
    scenario.edit(
        "pipeline.yaml",
        "start_date: \"2026-02-01\"",
        "start_date: \"2026-01-01\"",
    );
    let live: Vec<Row> = expected_rows(Phase::C)
        .into_iter()
        .filter(|row| row.2.as_str() >= "2026-02-01")
        .collect();
    assert_eq!(live.len(), 22);
    assert_eq!(
        avro_rows(&scenario),
        live,
        "one row per key after the live run"
    );
    let cursor = live_cursor(&scenario);
    let merge = [
        "--stream",
        "items",
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--step",
        "P10D",
    ];

    // The plan takes no row filter, and a `--dedup` value is refused with nothing written.
    let plan = repair(&scenario, "plan", &merge);
    assert_eq!(plan.exit, Some(0), "{plan:?}");
    assert_eq!(plan.json()["dedup"]["value"], "merge", "{plan:?}");
    assert_eq!(
        plan.json()["dedup"]["basis"],
        "write_mode_append_deduped",
        "{plan:?}"
    );
    let before = view_bodies(&scenario);
    let refused = repair(&scenario, "run", &january_with("replace"));
    assert_eq!(refused.exit, Some(2), "{refused:?}");
    assert_eq!(
        refusal(&refused),
        "RNL-REPAIR-DEDUP-NOT-APPLICABLE",
        "{refused:?}"
    );
    assert_eq!(view_bodies(&scenario), before, "a refusal wrote nothing");

    // The source answers January with phase A, where ids 3 and 7 are dated in January: their rows
    // lose to the committed ones, which carry the February cursor. The other 23 keys are added.
    scenario.source.set_phase(Phase::A);
    let first = repair(&scenario, "run", &merge);
    assert_eq!(first.exit, Some(0), "{first:?}");
    let first = first.json();
    assert_eq!(first["repair_id"], "r1", "{first}");
    assert_eq!(first["repair_status"], "complete", "{first}");
    assert_eq!(
        avro_rows(&scenario),
        expected_rows(Phase::C),
        "one row per key; the newer cursor of ids 3 and 7 stayed"
    );
    assert_eq!(
        live_cursor(&scenario),
        cursor,
        "the live cursor did not move"
    );

    // The same range with the source's current rows converges on the same view.
    assert_eq!(repair(&scenario, "abandon", &["r1"]).exit, Some(0));
    scenario.source.set_phase(Phase::C);
    let second = repair(&scenario, "run", &merge);
    assert_eq!(second.exit, Some(0), "{second:?}");
    assert_eq!(second.json()["repair_id"], "r2", "{second:?}");
    assert_eq!(avro_rows(&scenario), expected_rows(Phase::C));
    assert_eq!(live_cursor(&scenario), cursor);
}
