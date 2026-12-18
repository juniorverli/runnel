//! One window of a repair on DuckDB: the rows and the repair's progress in one transaction.
use super::*;

impl DuckDbRecordSink {
    pub(super) fn commit_repair(
        &mut self,
        index: usize,
        window: &runnel_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<runnel_core::execution::RepairWindowCommitted, String> {
        use runnel_core::commit::RepairDedup;
        let expected_generation = expected_generation.ok_or("checkpoint_unsupported")?;
        let fault = self.repair_commit_fault();
        let (config, pipeline_id) = self
            .repair_commit
            .as_ref()
            .map(|repair| (repair.config.clone(), repair.pipeline_id.clone()))
            .ok_or("checkpoint_unsupported")?;
        let stream = self
            .stream_names
            .get(&index)
            .cloned()
            .ok_or("checkpoint_unsupported")?;
        let write_mode = config
            .mode_for_source(self.source_modes[&index])
            .map_err(|_| "write_mode_unsupported".to_owned())?;
        if !matches!(write_mode, WriteMode::Append | WriteMode::AppendDeduped) {
            return Err("checkpoint_unsupported".to_owned());
        }
        let connection = self
            .connection
            .lock()
            .map_err(|_| "database_lock_failed".to_owned())?;
        let staged: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM runnel_stage WHERE stream_index = ?",
                duckdb::params![index as i64],
                |row| row.get(0),
            )
            .map_err(|_| "database_read_failed".to_owned())?;
        let staged = u64::try_from(staged).map_err(|_| "database_read_failed".to_owned())?;
        let transaction = connection
            .unchecked_transaction()
            .map_err(|_| "database_transaction_failed".to_owned())?;
        let durable =
            durable_schema(&transaction).map_err(|_| "database_schema_failed".to_owned())?;
        let output_table = format!(
            "{durable}.{}",
            quote_identifier(&config.table_name(&stream))
        );
        ensure_output_table(
            &transaction,
            &durable,
            &output_table,
            &config.table_name(&stream),
            &config,
            &stream,
            &[],
        )?;
        let context = self
            .contexts
            .get(&stream)
            .cloned()
            .ok_or("record_context_missing")?;
        let mut counts = window.counts;
        if staged > 0 && write_mode == WriteMode::AppendDeduped {
            // The stream's own rule, the live run's code: one row per key, the version with the
            // greatest cursor value, and on a tie the row extracted last. Rows of keys the window
            // does not hold stay as they are.
            crate::apply::apply_stage(
                &transaction,
                &config,
                &durable,
                &output_table,
                &stream,
                index,
                WriteMode::AppendDeduped,
                &self.primary_keys,
                &self.cursor_fields,
                &context,
            )?;
            counts.rows_written = staged;
            transaction
                .execute(
                    "DELETE FROM runnel_stage WHERE stream_index = ?",
                    duckdb::params![index as i64],
                )
                .map_err(|_| "database_write_failed".to_owned())?;
        } else if staged > 0 {
            let keys = self.primary_keys.get(&index).cloned().unwrap_or_default();
            let cursor = self.cursor_fields.get(&index).cloned().flatten();
            let applied = crate::apply::apply_repair_stage(
                &transaction,
                &config,
                &output_table,
                index,
                &context,
                &crate::apply::RepairWindowSpec {
                    dedup: window.dedup,
                    begin: window.begin,
                    end: window.end,
                    keys: &keys,
                    cursor: cursor.as_deref(),
                },
            )?;
            counts.rows_written = applied.inserted;
            let kept_out = staged.saturating_sub(applied.inserted);
            match window.dedup {
                RepairDedup::None => {}
                RepairDedup::SkipExisting => counts.rows_skipped_existing += kept_out,
                RepairDedup::WhenChanged => counts.rows_skipped_unchanged += kept_out,
            }
            transaction
                .execute(
                    "DELETE FROM runnel_stage WHERE stream_index = ?",
                    duckdb::params![index as i64],
                )
                .map_err(|_| "database_write_failed".to_owned())?;
        } else {
            counts.rows_written = 0;
        }
        // The pointer is a row of the same database: it moves in the same transaction.
        let objects = format!("{durable}.runnel_control_objects");
        let pointer_path = runnel_core::commit::pointer_path(&pipeline_id);
        let (generation, bytes): (i64, Vec<u8>) = transaction
            .query_row(
                &format!("SELECT generation, bytes FROM {objects} WHERE path = ?"),
                duckdb::params![pointer_path],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|_| "pointer_read_failed".to_owned())?;
        let generation = u64::try_from(generation).map_err(|_| "pointer_invalid".to_owned())?;
        let output = ExternalCommittedOutput {
            stream: stream.clone(),
            identity: config
                .output_identity()
                .map_err(|_| "destination_identity_invalid".to_owned())?,
            target: ExternalTableRef {
                project: "local".to_owned(),
                dataset: config.table_prefix.clone(),
                table: config.table_name(&stream),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            records: staged,
            evolution: None,
        };
        let progress = runnel_core::commit::RepairProgress {
            repair_id: window.repair_id.to_owned(),
            done_through: window.done_through,
            partition: window.partition.clone(),
            finished: window.finished,
            windows: window.windows,
            counts,
        };
        let moved = runnel_core::commit::external_repair_window_pointer(
            generation,
            &bytes,
            expected_generation,
            &output,
            &progress,
            now(),
        )
        .map_err(|error| match error {
            runnel_core::commit::CommitError::ConcurrentModification => "pointer_conflict",
            runnel_core::commit::CommitError::LeaseExpired => "checkpoint_lease_expired",
            runnel_core::commit::CommitError::FencedOwner => "lease_lost",
            _ => "pointer_invalid",
        })?;
        let Some((pointer, next_bytes)) = moved else {
            return Ok(runnel_core::execution::RepairWindowCommitted {
                generation: None,
                counts,
            });
        };
        let next_generation = generation + 1;
        let updated = transaction
            .execute(
                &format!("UPDATE {objects} SET generation = ?, bytes = ? WHERE path = ? AND generation = ?"),
                duckdb::params![next_generation as i64, next_bytes, pointer_path, generation as i64],
            )
            .map_err(|_| "pointer_write_failed".to_owned())?;
        if updated != 1 {
            return Err("pointer_conflict".to_owned());
        }
        let next_context = match pointer.active_run.as_ref() {
            Some(active) if staged > 0 => runnel_core::commit::record_context_in(
                &pointer,
                &pipeline_id,
                &active.run_id,
                &active.attempt_id,
                &stream,
            )
            .map_err(|_| "pointer_invalid".to_owned())?,
            _ => None,
        };
        if fault == Some(crate::sink::RepairCommitFault::Rollback) {
            // Dropped without a commit: the window's rows and its progress go together.
            drop(transaction);
            return Err("database_commit_failed".to_owned());
        }
        transaction
            .commit()
            .map_err(|_| "database_commit_failed".to_owned())?;
        self.next_ordinals.insert(index, 0);
        if let Some(next) = next_context {
            self.contexts.insert(stream, next);
        }
        if fault == Some(crate::sink::RepairCommitFault::LoseReply) {
            return Err("database_commit_failed".to_owned());
        }
        Ok(runnel_core::execution::RepairWindowCommitted {
            generation: Some(next_generation),
            counts,
        })
    }
}
