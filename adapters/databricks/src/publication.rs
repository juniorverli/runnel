//! Publishes one attempt's staged files into its Unity Catalog tables, fenced by a control row in
//! the warehouse. Two modes. `atomic` runs the control compare-and-set and every stream's DML in
//! one transaction, so either all of it commits or none does. `separate` claims the control row,
//! runs one journaled statement per stream, and commits the control row last; readers can see a
//! partial publication in this mode.

use std::{
    collections::BTreeMap,
    env,
    time::{Duration, Instant},
};

use runnel_core::commit::{CommitControlPort, ExternalCommittedOutput, ObjectRef, WriteMode};
use runnel_core::destinations::signals;
use runnel_core::execution::CancellationPort;
use serde::{Deserialize, Serialize};

use crate::control::{Config, DESTINATION_TYPE, Publication, digest};
use crate::planner;
use crate::receipt::{self, Receipt};
use crate::sql_api::{Parameter, SqlApi, SqlError, remaining};
use crate::staging;

/// How long an atomic publication waits for an earlier transaction of the same attempt.
const PENDING_WAIT: Duration = Duration::from_secs(5);

/// Drives one publication against a warehouse, until `end`.
pub(crate) struct Publisher<'a> {
    pub config: &'a Config,
    pub api: &'a mut SqlApi,
    pub end: Instant,
    pub cancel: &'a dyn CancellationPort,
}

/// The control row of a pipeline: which run holds the destination, at which version, and
/// whether its publication committed.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ControlRow {
    pub holder: String,
    pub version: u64,
    pub run_key: String,
    pub committed: bool,
}

/// The staged files of one stream, with the keys and cursor its publication uses.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct StreamLoad {
    pub keys: Vec<String>,
    pub cursor: Option<String>,
    pub files: Vec<ObjectRef>,
}

/// The immutable intent of one attempt: the receipt, the staged files, and the control row the
/// publication expects. A recovery publishes from this object alone.
#[derive(Serialize, Deserialize)]
pub(crate) struct Intent {
    pub receipt: Receipt,
    pub loads: Vec<StreamLoad>,
    pub expected: ControlRow,
}

/// The journal of one separate-mode statement. A new version is written before each submission.
#[derive(Clone, Serialize, Deserialize)]
struct Journal {
    tag: String,
    stage: String,
    version: u64,
    statement_id: Option<String>,
    done: bool,
    #[serde(default)]
    rejected: bool,
}

/// What a recovery does with an unfinished statement.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RecoveryDecision {
    /// The statement's effect is already recorded.
    Completed,
    /// The statement did not apply, and submitting it again is safe.
    Retry,
    /// The outcome is unknown. The run stays active until a later check settles it.
    Wait,
}

/// The recovery decision table. A failed or confirmed-quiescent statement is retried; an append
/// is retried only when the target's history shows no change since the statement was journaled,
/// because a repeated append would duplicate rows.
pub(crate) fn decide_recovery(
    done: bool,
    terminal_failure: bool,
    unchanged: bool,
    confirmed_quiescent: bool,
    append: bool,
) -> RecoveryDecision {
    if done {
        RecoveryDecision::Completed
    } else if (terminal_failure || confirmed_quiescent) && (!append || unchanged) {
        RecoveryDecision::Retry
    } else {
        RecoveryDecision::Wait
    }
}

fn first(row: &[Option<String>], index: usize) -> Result<&str, SqlError> {
    row.get(index)
        .and_then(Option::as_deref)
        .ok_or(SqlError::InvalidResponse)
}

/// The control table name of a pipeline.
fn control_name(pipeline: &str) -> String {
    format!("_runnel_control_{}", &digest(pipeline)[..32])
}

/// The key of one run of one pipeline.
fn run_key(pipeline: &str, run: &str) -> String {
    digest(&format!("{pipeline}\0{run}"))
}

/// The holder of one attempt of a run.
fn holder_of(key: &str, attempt: &str) -> String {
    digest(&format!("{key}\0{attempt}"))
}

impl Publisher<'_> {
    fn atomic_mode(&self) -> bool {
        self.config.publication == Publication::Atomic
    }

    fn execute(
        &mut self,
        sql: &str,
        parameters: &[Parameter],
    ) -> Result<Vec<Vec<Option<String>>>, SqlError> {
        self.api.execute(sql, parameters, self.end, self.cancel)
    }

    /// Create the control row and every target table, add the record's new columns, and check
    /// each table. The data is not written here.
    pub(crate) fn prepare(
        &mut self,
        pipeline: &str,
        outputs: &[ExternalCommittedOutput],
    ) -> Result<ControlRow, SqlError> {
        let name = control_name(pipeline);
        let control = self
            .config
            .table(&name)
            .map_err(|_| SqlError::InvalidPlan)?;
        let owner = digest(pipeline);
        let ddl = planner::control_ddl(&control, &owner, self.atomic_mode())
            .map_err(|_| SqlError::InvalidPlan)?;
        self.execute(&ddl, &[])?;
        self.verify_table(&control, &name, &owner)?;
        let current = self.read_control(&control)?;
        if !current.committed {
            return Err(SqlError::ControlConflict);
        }
        for output in outputs {
            let table = self
                .config
                .table(&output.target.table)
                .map_err(|_| SqlError::InvalidPlan)?;
            let owner = digest(&format!("{pipeline}\0{}", output.stream));
            let ddl = planner::target_ddl(
                &table,
                &planner::table_columns(&self.config.columns),
                &owner,
                self.atomic_mode(),
            )
            .map_err(|_| SqlError::InvalidPlan)?;
            self.execute(&ddl, &[])?;
            self.verify_table(&table, &output.target.table, &owner)?;
            let existing = self.existing_columns(&table)?;
            let additions =
                planner::schema_additions(&planner::table_columns(&self.config.columns), &existing)
                    .map_err(|_| SqlError::SchemaMismatch)?;
            if !additions.is_empty() {
                self.execute(
                    &format!("ALTER TABLE {table} ADD COLUMNS ({})", additions.join(", ")),
                    &[],
                )?;
            }
        }
        Ok(current)
    }

    /// The columns of a table as the service describes them, up to the partition section.
    fn existing_columns(&mut self, table: &str) -> Result<BTreeMap<String, String>, SqlError> {
        let rows = self.execute(&format!("DESCRIBE TABLE {table}"), &[])?;
        let mut columns = BTreeMap::new();
        for row in &rows {
            let name = row.first().and_then(|cell| cell.as_deref()).unwrap_or("");
            if name.is_empty() || name.starts_with('#') {
                break;
            }
            columns.insert(name.to_owned(), first(row, 1)?.to_owned());
        }
        Ok(columns)
    }

    /// Check that a table is a Delta table this pipeline owns and, in atomic mode, that it is
    /// a managed table with catalog-managed commits.
    fn verify_table(&mut self, table: &str, name: &str, owner: &str) -> Result<(), SqlError> {
        let properties = self.execute(&format!("SHOW TBLPROPERTIES {table}"), &[])?;
        let owned = properties.iter().any(|row| {
            first(row, 0).ok() == Some(planner::OWNER_PROPERTY) && first(row, 1).ok() == Some(owner)
        });
        if !owned {
            return Err(SqlError::SchemaMismatch);
        }
        let detail = self.api.execute_result(
            &format!("DESCRIBE DETAIL {table}"),
            &[],
            self.end,
            self.cancel,
        )?;
        let format_at = detail
            .column_position("format")
            .ok_or(SqlError::InvalidResponse)?;
        let features_at = detail.column_position("tableFeatures");
        let rows = detail.rows()?;
        let [row] = rows.as_slice() else {
            return Err(SqlError::InvalidResponse);
        };
        if !first(row, format_at)?.eq_ignore_ascii_case("delta") {
            return Err(SqlError::SchemaMismatch);
        }
        if self.atomic_mode() {
            let features = features_at
                .and_then(|index| first(row, index).ok())
                .unwrap_or("[]");
            let catalog_managed =
                serde_json::from_str::<Vec<String>>(features).is_ok_and(|names| {
                    names
                        .iter()
                        .any(|feature| feature.eq_ignore_ascii_case("catalogManaged"))
                });
            if !catalog_managed {
                return Err(SqlError::CatalogManagedRequired);
            }
            let information =
                planner::qualified(&[self.config.catalog.as_str(), "information_schema", "tables"])
                    .map_err(|_| SqlError::InvalidPlan)?;
            let kinds = self.execute(
                &format!(
                    "SELECT table_type FROM {information} WHERE table_schema = lower(:schema) AND table_name = lower(:name) AND data_source_format = 'DELTA'"
                ),
                &[
                    Parameter::string("schema", &self.config.schema),
                    Parameter::string("name", name),
                ],
            )?;
            let managed =
                matches!(kinds.as_slice(), [only] if first(only, 0).ok() == Some("MANAGED"));
            if !managed {
                return Err(SqlError::CatalogManagedRequired);
            }
        }
        Ok(())
    }

    fn read_control(&mut self, table: &str) -> Result<ControlRow, SqlError> {
        let rows = self.execute(
            &format!("SELECT holder, version, run_key, committed FROM {table} LIMIT 2"),
            &[],
        )?;
        let [row] = rows.as_slice() else {
            return Err(SqlError::InvalidResponse);
        };
        Ok(ControlRow {
            holder: first(row, 0)?.to_owned(),
            version: first(row, 1)?
                .parse()
                .map_err(|_| SqlError::InvalidResponse)?,
            run_key: first(row, 2)?.to_owned(),
            committed: first(row, 3)?
                .parse()
                .map_err(|_| SqlError::InvalidResponse)?,
        })
    }

    /// Publish an intent. A publication that already committed for this attempt returns at once.
    pub(crate) fn publish(
        &mut self,
        store: &mut dyn CommitControlPort,
        data: &mut dyn CommitControlPort,
        path: &str,
        intent: &Intent,
    ) -> Result<(), SqlError> {
        let pipeline = intent.receipt.pipeline_id.as_str();
        let control = self
            .config
            .table(&control_name(pipeline))
            .map_err(|_| SqlError::InvalidPlan)?;
        let key = run_key(pipeline, &intent.receipt.run_id);
        let holder = holder_of(&key, &intent.receipt.attempt_id);
        let current = self.read_control(&control)?;
        if current.committed && current.run_key == key && current.holder == holder {
            return Ok(());
        }
        let ours = current.run_key == key && current.holder == holder;
        match self.config.publication {
            Publication::Atomic => {
                if current != intent.expected {
                    return Err(SqlError::ControlConflict);
                }
                self.atomic(store, data, path, &control, intent, &holder, &key)
            }
            Publication::Separate => {
                if !ours && current != intent.expected {
                    return Err(SqlError::ControlConflict);
                }
                self.separate(store, data, path, &control, intent, &current, &holder, &key)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn atomic(
        &mut self,
        store: &mut dyn CommitControlPort,
        data: &mut dyn CommitControlPort,
        path: &str,
        control: &str,
        intent: &Intent,
        holder: &str,
        key: &str,
    ) -> Result<(), SqlError> {
        let tracking = format!("{path}.atomic");
        let pending = receipt::read::<String>(store, &tracking).map_err(|_| SqlError::Unknown)?;
        if let Some((_, statement)) = &pending {
            // An earlier attempt may have submitted this transaction. Wait briefly for it, then
            // let the control row decide.
            let wait_end = self.end.min(Instant::now() + PENDING_WAIT);
            if let Err(error) = self.api.wait(statement, None, wait_end, self.cancel) {
                signals::swallowed(DESTINATION_TYPE, "pending_wait", error.reason());
            }
            let current = self.read_control(control)?;
            if current.committed && current.run_key == key && current.holder == holder {
                return Ok(());
            }
            if current != intent.expected {
                return Err(SqlError::ControlConflict);
            }
        }
        let mut stages = Vec::with_capacity(intent.loads.len());
        let mut statements = Vec::with_capacity(intent.loads.len());
        for (output, load) in intent.receipt.outputs.iter().zip(&intent.loads) {
            let stage = self.stage(data, load)?;
            statements.push(self.dml(output, load, &stage)?);
            stages.push(stage);
        }
        if self.cancel.is_cancelled() {
            return Err(SqlError::Stopped);
        }
        let sql = planner::atomic_sql(control, &statements);
        let params = cas_params(&intent.expected, holder, key, true);
        let outcome = match self.api.submit(&sql, &params, None, remaining(self.end)?) {
            Ok(statement) => {
                let id = statement.statement_id.clone();
                // The tracking object only lets a later attempt wait for this statement. The
                // control row decides the outcome, so a failed write here is ignored.
                signals::swallowed_commit(
                    DESTINATION_TYPE,
                    "tracking_write",
                    receipt::cas(
                        store,
                        &tracking,
                        pending.map(|(generation, _)| generation),
                        &id,
                    ),
                );
                self.api
                    .wait(&id, Some(statement), self.end, self.cancel)
                    .map(|_| ())
            }
            Err(error) => Err(error),
        };
        let current = self.read_control(control)?;
        if !(current.committed && current.run_key == key && current.holder == holder) {
            return Err(outcome.err().unwrap_or(SqlError::ControlConflict));
        }
        // Stage tables are read only by the transaction that just committed, so they can go.
        for stage in stages {
            self.drop_stage(&stage);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn separate(
        &mut self,
        store: &mut dyn CommitControlPort,
        data: &mut dyn CommitControlPort,
        path: &str,
        control: &str,
        intent: &Intent,
        current: &ControlRow,
        holder: &str,
        key: &str,
    ) -> Result<(), SqlError> {
        if current == &intent.expected {
            // Claim the control row. The predicate makes a replayed claim harmless.
            let result = self.execute(
                &planner::control_cas(control),
                &cas_params(current, holder, key, false),
            );
            let observed = self.read_control(control)?;
            if observed.holder != holder || observed.run_key != key {
                return Err(result.err().unwrap_or(SqlError::ControlConflict));
            }
        }
        let claimed = self.read_control(control)?;
        if claimed.holder != holder || claimed.run_key != key {
            return Err(SqlError::ControlConflict);
        }
        if claimed.committed {
            return Ok(());
        }
        for (index, (output, load)) in intent.receipt.outputs.iter().zip(&intent.loads).enumerate()
        {
            if self.cancel.is_cancelled() {
                return Err(SqlError::Stopped);
            }
            let step = format!("{path}.step-{index}");
            self.step(store, data, &step, output, load)?;
        }
        let result = self.execute(
            &planner::control_cas(control),
            &cas_params(&claimed, holder, key, true),
        );
        let observed = self.read_control(control)?;
        if observed.holder != holder || observed.run_key != key || !observed.committed {
            return Err(result.err().unwrap_or(SqlError::ControlConflict));
        }
        // The data is committed. Dropping the journaled stage tables is best effort.
        for index in 0..intent.loads.len() {
            let step = format!("{path}.step-{index}");
            if let Ok(Some((_, journal))) = receipt::read::<Journal>(store, &step) {
                self.drop_stage(&journal.stage);
            }
        }
        Ok(())
    }

    /// One journaled statement of a separate publication. A journal that is already done is
    /// skipped; an unfinished one is resolved from its statement, then retried or waited on.
    fn step(
        &mut self,
        store: &mut dyn CommitControlPort,
        data: &mut dyn CommitControlPort,
        path: &str,
        output: &ExternalCommittedOutput,
        load: &StreamLoad,
    ) -> Result<(), SqlError> {
        let target = self
            .config
            .table(&output.target.table)
            .map_err(|_| SqlError::InvalidPlan)?;
        let append = matches!(output.mode, WriteMode::Append | WriteMode::AppendDeduped);
        let unresolved = if append {
            SqlError::AppendAmbiguous
        } else {
            SqlError::SeparatePending
        };
        let (expected, mut journal) =
            match receipt::read::<Journal>(store, path).map_err(|_| SqlError::Unknown)? {
                Some((generation, journal)) => {
                    if journal.done {
                        return Ok(());
                    }
                    let found = if journal.statement_id.is_none() {
                        self.find_statement(&journal.tag)?
                    } else {
                        None
                    };
                    let id = journal
                        .statement_id
                        .clone()
                        .or_else(|| found.as_ref().map(|(id, _)| id.clone()));
                    let waited = id
                        .as_deref()
                        .map(|id| self.api.wait(id, None, self.end, self.cancel));
                    let history = found.map(|(_, status)| status);
                    if matches!(waited, Some(Ok(_))) || history.as_deref() == Some("FINISHED") {
                        let mut done = journal;
                        done.done = true;
                        save_step(store, path, Some(generation), &done)?;
                        return Ok(());
                    }
                    let failed = journal.rejected
                        || matches!(waited, Some(Err(SqlError::Failed)))
                        || matches!(history.as_deref(), Some("FAILED" | "CANCELED"));
                    // Operator confirmation applies only to one operation tag, and only when no
                    // statement id could be recovered.
                    let confirmed = id.is_none()
                        && env::var(runnel_core::product::env::DATABRICKS_QUIESCENT_OPERATION)
                            .is_ok_and(|tag| tag == journal.tag);
                    if !failed && !confirmed {
                        return Err(unresolved);
                    }
                    let unchanged = self.history_version(&target)? == journal.version;
                    if decide_recovery(false, failed, unchanged, confirmed, append)
                        != RecoveryDecision::Retry
                    {
                        return Err(unresolved);
                    }
                    let version = self.history_version(&target)?;
                    let retry = Journal {
                        tag: uuid::Uuid::new_v4().to_string(),
                        version,
                        statement_id: None,
                        rejected: false,
                        done: false,
                        ..journal
                    };
                    (Some(generation), retry)
                }
                None => {
                    let stage = self.stage(data, load)?;
                    let version = self.history_version(&target)?;
                    let fresh = Journal {
                        tag: uuid::Uuid::new_v4().to_string(),
                        stage,
                        version,
                        statement_id: None,
                        done: false,
                        rejected: false,
                    };
                    (None, fresh)
                }
            };
        let sql = self.dml(output, load, &journal.stage)?;
        let timeout = remaining(self.end)?;
        if self.cancel.is_cancelled() {
            return Err(SqlError::Stopped);
        }
        // Only the process that writes this journal version may submit its statement.
        let generation = save_step(store, path, expected, &journal)?;
        match self.api.submit(&sql, &[], Some(&journal.tag), timeout) {
            Ok(statement) => {
                let id = statement.statement_id.clone();
                journal.statement_id = Some(id.clone());
                let next = save_step(store, path, Some(generation), &journal)?;
                match self.api.wait(&id, Some(statement), self.end, self.cancel) {
                    Ok(_) => {}
                    Err(SqlError::Failed) => {
                        journal.rejected = true;
                        save_step(store, path, Some(next), &journal)?;
                        return Err(SqlError::Failed);
                    }
                    Err(_) => return Err(unresolved),
                }
                journal.done = true;
                save_step(store, path, Some(next), &journal)?;
                Ok(())
            }
            Err(
                error @ (SqlError::Rejected
                | SqlError::Authentication
                | SqlError::InvalidPlan
                | SqlError::Stopped),
            ) => {
                journal.rejected = true;
                save_step(store, path, Some(generation), &journal)?;
                Err(error)
            }
            Err(_) => Err(unresolved),
        }
    }

    /// The most recent statement tagged with `tag`, from the query history. Two or more matches
    /// are refused, because the tag must name one statement.
    fn find_statement(&mut self, tag: &str) -> Result<Option<(String, String)>, SqlError> {
        let rows = self.execute(
            "SELECT statement_id, execution_status FROM system.query.history WHERE element_at(query_tags, 'runnel_operation') = :tag LIMIT 2",
            &[Parameter::string("tag", tag)],
        )?;
        match rows.as_slice() {
            [] => Ok(None),
            [row] => Ok(Some((first(row, 0)?.to_owned(), first(row, 1)?.to_owned()))),
            _ => Err(SqlError::InvalidResponse),
        }
    }

    /// The table's current Delta version, from its history.
    fn history_version(&mut self, table: &str) -> Result<u64, SqlError> {
        let rows = self.execute(&format!("DESCRIBE HISTORY {table} LIMIT 1"), &[])?;
        let row = rows.first().ok_or(SqlError::InvalidResponse)?;
        first(row, 0)?
            .parse()
            .map_err(|_| SqlError::InvalidResponse)
    }

    /// Verify the staged files, then create a stage table and load exactly those files into it.
    fn stage(
        &mut self,
        data: &mut dyn CommitControlPort,
        load: &StreamLoad,
    ) -> Result<String, SqlError> {
        data.verify_outputs(&load.files, remaining(self.end)?)
            .map_err(|_| SqlError::InvalidPlan)?;
        let name = format!("_runnel_stage_{}", uuid::Uuid::new_v4().simple());
        let stage = self
            .config
            .table(&name)
            .map_err(|_| SqlError::InvalidPlan)?;
        let ddl = planner::stage_ddl(&stage, &planner::table_columns(&self.config.columns))
            .map_err(|_| SqlError::InvalidPlan)?;
        self.execute(&ddl, &[])?;
        self.load_stage(&stage, load)?;
        Ok(stage)
    }

    /// Copy the named files into a stage table, then check that it holds exactly the records the
    /// receipt counts.
    fn load_stage(&mut self, stage: &str, load: &StreamLoad) -> Result<(), SqlError> {
        let folders =
            staging::file_groups(self.config, &load.files).map_err(|_| SqlError::InvalidPlan)?;
        for (folder, names) in folders {
            for chunk in names.chunks(planner::MAX_FILES_PER_COPY) {
                let sql =
                    planner::copy_into(stage, &folder, chunk).map_err(|_| SqlError::InvalidPlan)?;
                self.execute(&sql, &[])?;
            }
        }
        let rows = self.execute(&format!("SELECT COUNT(*) FROM {stage}"), &[])?;
        let row = rows.first().ok_or(SqlError::InvalidResponse)?;
        let count: u64 = first(row, 0)?
            .parse()
            .map_err(|_| SqlError::InvalidResponse)?;
        let expected = load
            .files
            .iter()
            .try_fold(0_u64, |sum, file| sum.checked_add(file.records))
            .ok_or(SqlError::InvalidPlan)?;
        if count != expected {
            return Err(SqlError::InvalidPlan);
        }
        Ok(())
    }

    fn dml(
        &self,
        output: &ExternalCommittedOutput,
        load: &StreamLoad,
        stage: &str,
    ) -> Result<String, SqlError> {
        let target = self
            .config
            .table(&output.target.table)
            .map_err(|_| SqlError::InvalidPlan)?;
        planner::publish_sql(
            &target,
            stage,
            &planner::table_columns(&self.config.columns),
            output.mode,
            &load.keys,
            load.cursor.as_deref(),
        )
        .map_err(|_| SqlError::InvalidPlan)
    }

    /// Drop a stage table. Best effort: a failed drop leaves a disposable table behind.
    fn drop_stage(&mut self, stage: &str) {
        if let Err(error) = self.execute(&format!("DROP TABLE IF EXISTS {stage}"), &[]) {
            signals::swallowed(DESTINATION_TYPE, "drop_stage", error.reason());
        }
    }
}

/// Write one journal version. `expected` is the version this writer read, or `None` to create.
fn save_step(
    store: &mut dyn CommitControlPort,
    path: &str,
    expected: Option<u64>,
    journal: &Journal,
) -> Result<u64, SqlError> {
    receipt::cas(store, path, expected, journal)
        .map_err(|_| SqlError::Unknown)?
        .ok_or(SqlError::ControlConflict)
}

/// The parameters of the control compare-and-set.
fn cas_params(row: &ControlRow, holder: &str, key: &str, committed: bool) -> Vec<Parameter> {
    vec![
        Parameter::string("expected_holder", &row.holder),
        Parameter::number("version", row.version),
        Parameter::string("holder", holder),
        Parameter::string("run_key", key),
        Parameter::string("committed", if committed { "true" } else { "false" }),
    ]
}
