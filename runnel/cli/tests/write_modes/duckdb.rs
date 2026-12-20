//! The `duckdb` destination in the write-mode suite.
//!
//! Guarantee class: `Atomic`. A run's rows and its cursor commit in one database transaction, so a
//! reader sees the whole run or none of it. The suite reads the table `runnel_items` and the commit
//! pointer in `runnel_control_objects` straight from the database file once the run has ended.
//!
//! The binary has no failpoint between the staging of a run and its commit for a table destination,
//! so `stop_before_commit` ends the run at its source instead: the loopback API answers 500 and the
//! run fails with its retries spent. That is weaker than a process that dies after staging; the
//! proof that an open transaction leaves no row and no cursor is the adapter test
//! `a_failed_checkpoint_transaction_leaves_no_rows_and_no_cursor` (`adapters/duckdb/tests`).
//! A failed run holds no lease for a table destination, so the resume runs in the same test.

use std::path::PathBuf;

use serde_json::Value;

use crate::driver::Workspace;
use crate::suite::{
    GuaranteeClass, Harness, Pair, RunReport, RunRequest, STREAM, Seen, Source, run_scenario,
};

struct DuckDb {
    workspace: Option<Workspace>,
    database: PathBuf,
}

impl DuckDb {
    fn new() -> Self {
        Self {
            workspace: None,
            database: PathBuf::new(),
        }
    }

    fn workspace(&self) -> &Workspace {
        self.workspace.as_ref().expect("begin was called")
    }

    /// The `type:` lines of the destination document.
    fn fields(&self) -> String {
        format!("type: duckdb\npath: {}\n", self.database.display())
    }

    /// The texts of the control objects the run stored beside the data.
    fn control_texts(&self) -> Vec<String> {
        if !self.database.exists() {
            return Vec::new();
        }
        let database = runnel_duckdb::open(&self.database).expect("open the database file");
        let Ok(mut statement) =
            database.prepare("SELECT decode(bytes) FROM runnel_control_objects")
        else {
            return Vec::new();
        };
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .expect("query the control objects")
            .map(|row| row.expect("a control object"))
            .collect()
    }
}

impl Harness for DuckDb {
    fn destination(&self) -> &'static str {
        "duckdb"
    }

    fn label(&self) -> String {
        "duckdb".to_owned()
    }

    fn class(&self) -> GuaranteeClass {
        GuaranteeClass::Atomic
    }

    fn begin(&mut self, pair: Pair, source: &Source) {
        let workspace = Workspace::new("duckdb", pair, source);
        self.database = workspace.dir.join("warehouse.duckdb");
        self.workspace = Some(workspace);
    }

    fn run(&mut self, request: &RunRequest) -> RunReport {
        self.workspace().run(&self.fields(), request)
    }

    fn stop_before_commit(&mut self, request: &RunRequest, source: &Source) -> RunReport {
        source.fail(true);
        self.workspace().run(&self.fields(), request)
    }

    fn view(&mut self) -> Vec<Seen> {
        if !self.database.exists() {
            return Vec::new();
        }
        let database = runnel_duckdb::open(&self.database).expect("open the database file");
        let table = format!("runnel_{STREAM}");
        let tables: i64 = database
            .prepare("SELECT count(*) FROM information_schema.tables WHERE table_name = ?")
            .expect("prepare the table lookup")
            .query_row([table.as_str()], |row| row.get(0))
            .expect("look the table up");
        if tables == 0 {
            return Vec::new();
        }
        // The column of an addition is absent until a run adds it.
        let columns: Vec<String> = database
            .prepare(&format!("PRAGMA table_info('{table}')"))
            .expect("describe the table")
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query the columns")
            .map(|row| row.expect("a column"))
            .collect();
        let region = if columns.iter().any(|column| column == "region") {
            "region"
        } else {
            "CAST(NULL AS VARCHAR)"
        };
        database
            .prepare(&format!("SELECT id, name, {region} FROM {table}"))
            .expect("prepare the view")
            .query_map([], |row| {
                Ok(Seen {
                    id: row.get::<_, i64>(0)?,
                    name: row.get::<_, String>(1)?,
                    region: row.get::<_, Option<String>>(2)?,
                })
            })
            .expect("query the view")
            .map(|row| row.expect("a row"))
            .collect()
    }

    fn committed_cursors(&mut self) -> Value {
        // The pointer is the control object that carries `cursor_states` and a `history`; the one
        // with the longest history is the latest.
        let mut latest: Option<(usize, Value)> = None;
        for text in self.control_texts() {
            let Ok(object) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let Some(history) = object.get("history").and_then(Value::as_array) else {
                continue;
            };
            let Some(cursors) = object.get("cursor_states") else {
                continue;
            };
            if latest
                .as_ref()
                .is_none_or(|(length, _)| history.len() > *length)
            {
                latest = Some((history.len(), cursors.clone()));
            }
        }
        latest.map_or(Value::Null, |(_, cursors)| cursors)
    }

    fn resume_key(&self) -> &'static str {
        // The stopped run ended in a recorded failure, and its own key returns that failure.
        "run-3"
    }

    fn reports_reuse(&self) -> bool {
        false
    }

    /// For `append_deduped` and `overwrite_deduped` the adapter reports the rows of the table after
    /// the merge as the run's `records` (`adapters/duckdb/src/sink.rs`), not the rows the run
    /// wrote: a caught-up run reports the two rows that are already there, and the table is
    /// unchanged. The other modes report the rows written.
    fn republishes_deduplicated_view(&self) -> bool {
        true
    }

    /// An empty overwrite is refused, the transaction rolls back and the view stays, but the run
    /// ends as `execution_failed`: the adapter's publication maps its `empty_overwrite_rejected`
    /// to the generic sink failure (`adapters/duckdb/src/run.rs`), where the object destinations
    /// and the Redshift runtime report `RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED`. A difference
    /// between the destinations that the owner decides; this records it.
    fn names_empty_overwrite_refusal(&self) -> bool {
        false
    }
}

/// Runs the scenario `name`.
pub fn run_named(name: &str) {
    run_scenario(&mut DuckDb::new(), name);
}

scenario_tests!(
    first_run,
    rerun_with_the_same_run_key,
    rerun_with_the_same_data,
    rerun_with_changed_data,
    crash_before_commit,
    dedup_key_and_winner,
    schema_drift_addition,
    empty_run,
);
