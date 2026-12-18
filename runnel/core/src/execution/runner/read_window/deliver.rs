use std::collections::BTreeMap;

use serde_json::Value;

use super::{Batch, Delivered, Runner, Window};
use crate::execution::{
    self, Clock, ExecutionError, HttpPort, HttpResponse, Mode, RecordSink, Result,
};

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Hand one batch of judged records on: normalization, the schema observation, the cursor
    /// candidate, the destination mapping, and then the sink (or the parent rows). `carried` is
    /// the cursor the page's earlier batches reached. The stream's cursor candidate is returned,
    /// never adopted here: it stands only once the page is complete, so an interrupted page
    /// moves nothing.
    pub(in super::super) fn deliver_batch(
        &mut self,
        window: &Window<'_>,
        batch: Batch,
        carried: Option<&Value>,
        collected: &mut super::super::parent_rows::ParentRows,
    ) -> Result<Delivered> {
        let Window {
            stream,
            index,
            partition,
            parent,
            projection,
            ..
        } = *window;
        let Batch {
            mut records,
            mut originals,
            dropped_after_reset,
            outside_range,
        } = batch;
        if outside_range > 0 {
            let repair = self.report.repair.get_or_insert_with(Default::default);
            repair.counts.rows_outside_range = repair
                .counts
                .rows_outside_range
                .saturating_add(outside_range as u64);
        }
        // What the record selector yielded, as the paginator and pagination
        // tracker count it, with the records a split reset re-sent.
        let page_records = records.len() + dropped_after_reset;
        if !parent && let Some(sample_limit) = self.sample_max_records {
            let remaining = sample_limit.saturating_sub(self.sample_records_taken);
            if records.len() > remaining {
                records.truncate(remaining);
                originals.values.truncate(remaining);
                self.sample_truncated = true;
            }
        }
        crate::sources::failure::set_step("normalize");
        // The raw payload column says the record "as the source sent it": a record the
        // normalization converted keeps its text from before, which rides to the mapper in the
        // record under `AS_SENT_FIELD` and is taken off again before anything else sees it.
        let keeps_as_sent = !parent
            && matches!(self.mode, Mode::Extract)
            && self
                .plan
                .mapper_of(index)
                .is_some_and(|mapper| mapper.has_metadata());
        let mut as_sent: Vec<Option<String>> = Vec::new();
        if stream.schema_normalization == execution::plan::SchemaNormalization::Default
            && let Some(schema) = &stream.schema_document
        {
            let mut coerced = 0_usize;
            for record in &mut records {
                let before = keeps_as_sent.then(|| record.clone());
                let converted = execution::transform::normalize_record(record, schema);
                coerced = coerced.saturating_add(converted);
                if keeps_as_sent {
                    as_sent.push(
                        before
                            .filter(|_| converted > 0)
                            .and_then(|before| crate::mapping::lossless_json(&before).ok()),
                    );
                }
            }
            if coerced > 0 {
                let total = self.report.coerced_values.entry(index).or_default();
                *total = total.saturating_add(coerced);
            }
        }
        // Observe source output after source transformations/normalization, before
        // pipeline filtering and destination mapping can change its field layout.
        // Admit the observation only after the page has successfully reached its sink.
        let source_schema_observation = stream.schema.as_ref().map(|validator| {
            let matching = records
                .iter()
                .filter(|record| validator.is_valid(record))
                .count();
            execution::SourceSchemaObservation {
                examined: records.len(),
                matching,
                mismatching: records.len() - matching,
            }
        });
        crate::sources::failure::set_step("cursor_candidate");
        let (page_cursor_candidate, evictions) = self
            .page_cursor_candidate(index, parent, stream, partition, &records, carried)
            .map_err(|error| error.into_execution_error(&mut *self.sink, index))?;
        self.report.record_partition_evictions(index, evictions);
        // The as-sent text of each converted record rides in the record itself, so it reaches
        // the mapper wherever the mapping happens (here, or in the run for a worker's pages).
        for (record, text) in records.iter_mut().zip(as_sent) {
            if let (Some(text), Some(object)) = (text, record.as_object_mut()) {
                object.insert(crate::mapping::AS_SENT_FIELD.into(), Value::String(text));
            }
        }
        // The source and kept-sidecar vector allocations can outlive individual
        // rows while filtering/mapping. Keep all their charges until both are gone.
        let sidecar_anchor = originals.anchor.take();
        let originals = std::mem::take(&mut originals.values);
        // A closure owns both sidecar vectors, so its error paths release their
        // allocations before the outer anchor releases the associated charge.
        let mapped_result = (|| -> Result<Vec<Value>> {
            self.remaining()?;
            // A worker reading windows in parallel hands its records over unmapped: the run maps
            // them in window order, so each record's position (and raw id) is the sequential one.
            if !parent && !self.defer_mapping && !matches!(self.mode, Mode::Check | Mode::Read) {
                self.map_judged_records(index, records, originals)
            } else {
                drop(originals);
                Ok(records)
            }
        })();
        drop(sidecar_anchor);
        let records = mapped_result?;
        // A repair that asks for it writes only the rows its folder does not hold.
        // In `plan --count source` mode, count source rows and dedup outcomes per cursor day.
        let source_count_rows = records.len();
        let records = if window.repair.is_some() && !parent && self.repair_source_count.is_some() {
            let cursor_path = window
                .repair
                .map(|filter| vec![filter.cursor_field().to_owned()])
                .unwrap_or_default();
            let days: Vec<Option<chrono::NaiveDate>> = records
                .iter()
                .map(|record| {
                    super::super::repair_dedup::value_at_output_path(record, &cursor_path).and_then(
                        |value| {
                            window
                                .repair
                                .and_then(|filter| filter.parse_cursor_day(&value))
                        },
                    )
                })
                .collect();
            let (kept, verdicts) = self.repair_dedup_filter(index, records)?;
            if let Some(count) = self.repair_source_count.as_mut() {
                for (day, would_write) in days.into_iter().zip(verdicts) {
                    if let Some(day) = day {
                        let entry = count.days.entry(day).or_default();
                        entry.source_rows = entry.source_rows.saturating_add(1);
                        if would_write {
                            entry.would_write = entry.would_write.saturating_add(1);
                        } else {
                            entry.would_skip = entry.would_skip.saturating_add(1);
                        }
                    }
                }
            }
            kept
        } else if window.repair.is_some() && !parent && self.repair_dedup.is_some() {
            self.repair_dedup_filter(index, records)?.0
        } else {
            records
        };
        let record_count = records.len();
        let reserved_records = if self.repair_source_count.is_some() {
            source_count_rows.max(record_count)
        } else {
            record_count
        };
        self.usage
            .reserve_records(reserved_records, self.limits.records)?;
        let mut cursor_candidate = None;
        if parent {
            if collected.len() + record_count > self.limits.partitions {
                return Err(ExecutionError::Budget);
            }
            let mut slice = partition.clone();
            slice.remove(crate::expression::EXTRA_FIELDS);
            // Each row is projected (or moved, whole) and charged to the run's parent-row
            // budget before it is retained.
            for record in records {
                let mut record = match projection {
                    Some(projection) => projection.apply(&record),
                    None => record,
                };
                // The child reads this back as its `parent_slice`; it is never emitted.
                if !slice.is_empty()
                    && let Some(object) = record.as_object_mut()
                {
                    object.insert(
                        crate::expression::PARENT_SLICE_TAG.into(),
                        Value::Object(slice.clone()),
                    );
                }
                collected.push(record)?;
            }
        } else if matches!(self.mode, Mode::Extract | Mode::Read) {
            self.before_effect()?;
            crate::sources::failure::set_step("sink_page");
            if self.parallel_worker {
                self.sink
                    .owned_page(index, records)
                    .map_err(ExecutionError::from_sink_page)?;
            } else {
                super::super::write_sink_page(self.sink, stream, index, records)?;
            }
            cursor_candidate = page_cursor_candidate;
        }
        self.report.records += record_count;
        if !parent && self.sample_max_records.is_some() {
            self.sample_records_taken = self.sample_records_taken.saturating_add(record_count);
        }
        // A source-schema mismatch does not suppress a record.
        if let Some(observation) = source_schema_observation {
            self.report.schemas_validated += observation.matching;
            self.report
                .source_schema_observations
                .entry(index)
                .or_default()
                .merge(observation);
        }
        Ok(Delivered {
            page_records,
            record_count,
            cursor_candidate,
        })
    }
}

/// One page held whole, as the buffered path reads it.
pub(in super::super) struct BufferedPage {
    pub(in super::super) response: HttpResponse,
    /// The page's decoded tree when the caller already has it (the response body is then unused).
    pub(in super::super) json_override: Option<Value>,
    pub(in super::super) request_id: Option<Value>,
    /// Whether the page counts in the report's `pages` (a part of an async download does not).
    pub(in super::super) counts_page: bool,
}

/// What the page loop does after a page was read or a request answered.
pub(in super::super) enum PageFlow {
    /// Read the next page (or the restarted first one).
    Reread,
    /// The window is read to its last page.
    Done,
    /// The stream has read all it needs (a sample, a check, a schema sample).
    Stop,
    /// A rule ignored the response: the window ends and the next one is read.
    Ignored,
    /// The source asked for the window to be split; its halves are queued in its place.
    Split,
}

/// What a finished page offers the code that decides whether another follows.
pub(in super::super) struct PageEnd<'a> {
    pub(in super::super) json: &'a Value,
    pub(in super::super) headers: &'a BTreeMap<String, String>,
    pub(in super::super) last_record: &'a Value,
    pub(in super::super) records: usize,
}
