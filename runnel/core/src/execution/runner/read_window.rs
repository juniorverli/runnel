//! Reading one request window of a stream: its pages, their records and the window's
//! splits and pagination resets, handed to the sink page by page.
mod conditional;
mod deliver;
mod page_batch;
mod page_outcome;
pub(super) use deliver::{BufferedPage, PageEnd, PageFlow};
pub(super) use page_batch::{Batch, OriginalSidecar, PageView};

use super::super as execution;
use super::reset::{SplitCursor, restart_pagination, split_request_window};
use super::stream::Sent;
use super::{Runner, deep_merge_json, replace_json_path};
use crate::expression::{Context, Page};
use execution::cursor::parse_cursor_datetime;
use execution::pagination::{PageResponse, PageState, Reduction};
use execution::{
    Clock, ExecutionError, HttpPort, HttpResponse, Mode, RecordSink, Result, Stream, safe_url,
};
use serde_json::{Map, Value};
use sha2::Digest;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

/// What a window is read for: the stream (its dynamic properties resolved), its partition
/// and committed state, and how its records are used.
#[derive(Clone, Copy)]
pub(super) struct Window<'w> {
    pub(super) stream: &'w Stream,
    pub(super) index: usize,
    pub(super) partition: &'w Map<String, Value>,
    pub(super) state: &'w Map<String, Value>,
    pub(super) parent: bool,
    pub(super) auxiliary: bool,
    pub(super) schema_sample: bool,
    pub(super) client_window:
        Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)>,
    /// The repair window the records are kept for, when this read is a repair's.
    pub(super) repair: Option<super::repair::RepairFilter<'w>>,
    /// The fields of a parent's rows worth keeping; `None` keeps them whole.
    pub(super) projection: Option<&'w super::parent_rows::ParentProjection>,
}

/// How reading a window ended.
pub(super) enum WindowRead {
    /// Read to its last page; `split` when it was split into two windows queued in its place.
    Read { split: bool, ignored: bool },
    /// The stream has read all it needs (a sample, a check, a schema sample).
    Stop,
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Read every subdivision before exposing a checkpoint for the original window.
    pub(super) fn read_window_group(
        &mut self,
        window: &Window<'_>,
        interval: Map<String, Value>,
        split_depth: usize,
        collected: &mut super::parent_rows::ParentRows,
        reject_replay: bool,
    ) -> Result<bool> {
        let mut queue = VecDeque::from([(interval, split_depth)]);
        while let Some((mut interval, split_depth)) = queue.pop_front() {
            let records_before = self.report.records;
            match self.read_window(window, &mut interval, split_depth, &mut queue, collected)? {
                WindowRead::Stop => return Ok(true),
                WindowRead::Read { split: true, .. }
                    if reject_replay && self.report.records > records_before =>
                {
                    return Err(ExecutionError::RequestWindowSplitAfterDelivery);
                }
                WindowRead::Read { .. } => (),
            }
        }
        Ok(false)
    }

    /// Whether a window the source splits after one of its pages was delivered must fail instead
    /// of reading its halves. The halves read the window again from its first page, so a record
    /// of the delivered page reaches the sink twice. No write mode makes that safe: `runnel read`
    /// and the append modes keep both copies, and a deduplicating mode reduces by a key the
    /// destination document names, which need not be independent of the request interval, so the
    /// request and its halves can carry different keys for one record. A parent's rows are held
    /// for its children and never reach the sink, so a repeat there is not a delivered record.
    pub(super) fn reject_window_replay(&self, window: &Window<'_>) -> bool {
        !window.parent && matches!(self.mode, Mode::Extract | Mode::Read)
    }

    /// One page of `stream` was read: it counts in the run's report and, with an observer, in the
    /// per-stream page counter. Only the stream name crosses the observer port.
    fn note_page(&mut self, stream: &Stream) {
        self.report.pages += 1;
        if let Some(observer) = &self.plan.request_observer {
            observer.pages_read(&stream.metric_stream, 1);
        }
    }

    /// Read one window to its last page. A window split by the source queues its two halves
    /// at the front of `intervals`; a parent's records are collected into `collected`.
    pub(super) fn read_window_pages(
        &mut self,
        window: &Window<'_>,
        interval: &mut Map<String, Value>,
        split_depth: usize,
        intervals: &mut VecDeque<(Map<String, Value>, usize)>,
        collected: &mut super::parent_rows::ParentRows,
    ) -> Result<WindowRead> {
        let Window {
            stream,
            index,
            partition,
            state,
            auxiliary,
            ..
        } = *window;
        self.before_effect()?;
        self.remaining()?;
        self.usage.reserve_partition(self.limits.partitions)?;
        self.report.partitions += 1;
        // A stream the server keeps open is read one micro-batch per call, not page by page.
        if let Some(streaming) = stream.streaming.as_deref() {
            return self.read_streaming_window(window, interval, collected, &streaming.settings);
        }
        // A full-refresh stream that continues starts after the last page an earlier attempt
        // saved, or at its first page.
        let mut page_state = self.continuation_begin(window)?.unwrap_or_default();
        let mut interval_split = false;
        let parent_rows_before = collected.len();
        let mut ignored = false;
        let mut split = SplitCursor::default();
        let mut reset_attempts = 0usize;
        let mut records_since_reset = 0usize;
        'pages: loop {
            crate::sources::failure::set_step("window_pages");
            let pages_left = self.limits.pages.saturating_sub(self.usage.pages());
            if pages_left == 0 {
                return Err(ExecutionError::Budget);
            }
            let chunks_count = stream
                .property_chunks()
                .map_or(1, |(chunks, _)| chunks.len());
            if !auxiliary
                && let Mode::Sample { pages } = self.mode
                && !self.usage.reserve_sample_pages(chunks_count, pages)
            {
                self.report.incomplete_sampling = true;
                return Ok(WindowRead::Stop);
            }
            if chunks_count > 1 {
                self.usage.reserve_pages(chunks_count, self.limits.pages)?;
            } else {
                self.usage.reserve_pages(1, self.limits.pages)?;
            }
            if self.streams_pages(window) {
                let mut attempts = 0usize;
                let remaining_records = self.limits.records.saturating_sub(self.usage.records());
                let mut replay = super::streamed_page::PageReplay::new(remaining_records);
                let page = loop {
                    let mut request = {
                        let context = Context {
                            config: &self.config,
                            partition,
                            interval,
                            state,
                            now: self.now,
                        };
                        stream.request(&context, &page_state, None)?
                    };
                    let url_digest = self.conditional_request(stream, index, &mut request);
                    let sent = match self.send_stream_request_as(stream, request, true) {
                        Ok(sent) => sent,
                        // A replay cannot change the request or end the window early once
                        // that window contains records from an incomplete page.
                        Err(error) if replay.records != 0 => return Err(error),
                        Err(error) => match self.page_request_failed(
                            error,
                            index,
                            stream,
                            interval,
                            split_depth,
                            intervals,
                            &mut page_state,
                            &mut split,
                            &mut reset_attempts,
                        )? {
                            PageFlow::Reread => {
                                records_since_reset = 0;
                                continue;
                            }
                            PageFlow::Split => {
                                interval_split = true;
                                break None;
                            }
                            PageFlow::Ignored => {
                                ignored = true;
                                break None;
                            }
                            PageFlow::Done | PageFlow::Stop => break None,
                        },
                    };
                    // `streams_pages` ruled out a port that buffers, so the body is a reader.
                    let body = match sent {
                        Sent::Streamed(body) => {
                            if replay.records != 0 && body.status == 202 {
                                return Err(ExecutionError::Response);
                            }
                            ignored |= window.parent && body.status == 202;
                            if self.note_partition_accepted(window.index, body.status) {
                                self.note_page(stream);
                                break None;
                            }
                            self.note_validators(
                                index,
                                url_digest.as_deref(),
                                body.status,
                                &body.headers,
                            );
                            body
                        }
                        Sent::Reduce(_) if replay.records != 0 => {
                            return Err(ExecutionError::Response);
                        }
                        Sent::Reduce(diagnostic) => {
                            self.reduce_page(stream, &mut page_state, diagnostic)?;
                            continue;
                        }
                        Sent::Buffered(_) => return Err(ExecutionError::Configuration),
                    };
                    match self.read_streamed_page(
                        window,
                        interval,
                        &mut split,
                        collected,
                        body,
                        &mut replay,
                    ) {
                        Ok(page) => break Some(page),
                        Err(ExecutionError::Http) if replay.transport_failed => {
                            let Some(rule) = stream.rules.iter().find(|rule| rule.transport) else {
                                return Err(ExecutionError::Http);
                            };
                            let diagnostic = super::super::retry::transport_diagnostic(
                                u32::try_from(attempts + 1).unwrap_or(u32::MAX),
                            );
                            self.back_off_source(
                                Some(&stream.metric_stream),
                                rule,
                                &mut attempts,
                                None,
                                diagnostic,
                            )?;
                        }
                        Err(error) => return Err(error),
                    }
                };
                // An ignored or split response ends the window (a split queued its halves).
                let Some(page) = page else { break };
                records_since_reset = records_since_reset
                    .checked_add(page.page_records)
                    .ok_or(ExecutionError::Budget)?;
                self.note_page(stream);
                match self.after_page(
                    window,
                    interval,
                    &mut page_state,
                    &mut split,
                    &mut reset_attempts,
                    &mut records_since_reset,
                    collected,
                    &PageEnd {
                        // The response keys the paginator reads, as the body was read; `Null`
                        // when it reads none (see `StreamedPage::response_probe`).
                        json: &page.response_probe,
                        headers: &page.headers,
                        last_record: &page.last_record,
                        records: page.response_record_count,
                        items: page.response_item_count,
                    },
                )? {
                    PageFlow::Reread => {
                        self.continuation_confirm(window, &page_state)?;
                        continue;
                    }
                    PageFlow::Stop => return Ok(WindowRead::Stop),
                    PageFlow::Ignored => {
                        ignored = true;
                        break;
                    }
                    PageFlow::Done | PageFlow::Split => break,
                }
            }
            let (response, json_override, request_id) = if let Some(async_plan) =
                &stream.async_retriever
            {
                let Some(download) =
                    self.run_async_retriever(async_plan, index, partition, interval, state)?
                else {
                    // An ignored job ends this window only, as an ignored response does.
                    ignored = true;
                    break;
                };
                if let Some(paging) = download.paging {
                    // The pages of the job's results reach the sink one at a time.
                    let flow = self.read_paged_download(
                        window,
                        interval,
                        &mut page_state,
                        &mut split,
                        &mut reset_attempts,
                        &mut records_since_reset,
                        collected,
                        download.body,
                        paging,
                    )?;
                    match flow {
                        PageFlow::Reread => {
                            self.continuation_confirm(window, &page_state)?;
                            continue;
                        }
                        PageFlow::Stop => return Ok(WindowRead::Stop),
                        PageFlow::Ignored => {
                            ignored = true;
                            break;
                        }
                        PageFlow::Done | PageFlow::Split => break,
                    }
                }
                (
                    HttpResponse {
                        status: 200,
                        headers: BTreeMap::new(),
                        body: download.body,
                    },
                    None,
                    None,
                )
            } else if let Some((chunks, merge_keys)) = stream
                .property_chunks()
                .filter(|(chunks, _)| chunks.len() > 1)
            {
                if pages_left < chunks.len() {
                    return Err(ExecutionError::Budget);
                }
                let mut passthrough_records = Vec::<Value>::new();
                let mut grouped_records = Vec::<Value>::new();
                let mut key_indices = BTreeMap::<Vec<Vec<u8>>, usize>::new();
                let mut merged_json = None;
                let mut last_response = None;
                for (chunk_index, _) in chunks.iter().enumerate() {
                    let request = {
                        let context = Context {
                            config: &self.config,
                            partition,
                            interval,
                            state,
                            now: self.now,
                        };
                        stream.request(&context, &page_state, Some(chunk_index))?
                    };
                    let response = self.send_stream_request(stream, request)?;
                    self.note_page(stream);
                    let mut expanded_bytes = 0;
                    let json = stream.decoder.decode(
                        &response.body,
                        self.limits.records.saturating_sub(self.usage.records()),
                        self.limits.response_bytes,
                        &mut expanded_bytes,
                    )?;
                    let extracted = stream.extraction.extract(
                        &json,
                        self.limits.records.saturating_sub(self.usage.records()),
                    )?;
                    if merged_json.is_none() {
                        merged_json = Some(json.clone());
                    }
                    for source_record in extracted {
                        let source_record =
                            source_record.as_object().ok_or(ExecutionError::Response)?;
                        let composite_key = merge_keys
                            .iter()
                            .map(|key| source_record.get(key).filter(|value| !value.is_null()))
                            .collect::<Option<Vec<_>>>()
                            .map(|values| {
                                values
                                    .into_iter()
                                    .map(|value| {
                                        crate::mapping::lossless_json(value)
                                            .map(String::into_bytes)
                                            .map_err(|_| ExecutionError::Response)
                                    })
                                    .collect::<Result<Vec<_>>>()
                            })
                            .transpose()?;
                        if let Some(composite_key) = composite_key {
                            if let Some(index) = key_indices.get(&composite_key).copied() {
                                let existing = grouped_records
                                    .get_mut(index)
                                    .ok_or(ExecutionError::Response)?;
                                deep_merge_json(existing, &Value::Object(source_record.clone()));
                                continue;
                            }
                            let index = grouped_records.len();
                            key_indices.insert(composite_key, index);
                        } else {
                            if passthrough_records
                                .len()
                                .saturating_add(grouped_records.len())
                                >= self.limits.records.saturating_sub(self.usage.records())
                            {
                                return Err(ExecutionError::Budget);
                            }
                            passthrough_records.push(Value::Object(source_record.clone()));
                            continue;
                        }
                        if passthrough_records
                            .len()
                            .saturating_add(grouped_records.len())
                            >= self.limits.records.saturating_sub(self.usage.records())
                        {
                            return Err(ExecutionError::Budget);
                        }
                        grouped_records.push(Value::Object(source_record.clone()));
                    }
                    last_response = Some(response);
                }
                let mut records = passthrough_records;
                records.extend(grouped_records);
                let mut json_template = merged_json.ok_or(ExecutionError::Response)?;
                if let execution::extractor::RecordExtractor::Dpath { path, .. } =
                    &stream.extraction
                {
                    replace_json_path(&mut json_template, path, Value::Array(records))?;
                }
                let merged_size = serde_json::to_vec(&json_template)
                    .map_err(|_| ExecutionError::Response)?
                    .len();
                if merged_size > self.limits.response_bytes {
                    return Err(ExecutionError::Budget);
                }
                (
                    last_response.ok_or(ExecutionError::Response)?,
                    Some(json_template),
                    None,
                )
            } else {
                // A page the API refuses as too big is asked for again, smaller, here: it
                // costs no page of the run's quota.
                let (response, request_id) = loop {
                    let mut request = {
                        let context = Context {
                            config: &self.config,
                            partition,
                            interval,
                            state,
                            now: self.now,
                        };
                        stream.request(&context, &page_state, None)?
                    };
                    let request_id = request.json_rpc_id.clone();
                    let url_digest = self.conditional_request(stream, index, &mut request);
                    match self.send_stream_request_as(stream, request, false) {
                        Ok(Sent::Buffered(response)) => {
                            ignored |= window.parent && response.status == 202;
                            if self.note_partition_accepted(window.index, response.status) {
                                self.note_page(stream);
                                break 'pages;
                            }
                            self.note_validators(
                                index,
                                url_digest.as_deref(),
                                response.status,
                                &response.headers,
                            );
                            break (response, request_id);
                        }
                        Ok(Sent::Reduce(diagnostic)) => {
                            self.reduce_page(stream, &mut page_state, diagnostic)?;
                        }
                        // A buffered request never yields a reader.
                        Ok(Sent::Streamed(_)) => return Err(ExecutionError::Configuration),
                        Err(error) => match self.page_request_failed(
                            error,
                            index,
                            stream,
                            interval,
                            split_depth,
                            intervals,
                            &mut page_state,
                            &mut split,
                            &mut reset_attempts,
                        )? {
                            PageFlow::Reread => {
                                records_since_reset = 0;
                                continue 'pages;
                            }
                            PageFlow::Split => {
                                interval_split = true;
                                break 'pages;
                            }
                            PageFlow::Ignored => {
                                ignored = true;
                                break 'pages;
                            }
                            PageFlow::Done | PageFlow::Stop => break 'pages,
                        },
                    }
                };
                (response, None, request_id)
            };
            let flow = self.handle_buffered_page(
                window,
                interval,
                &mut page_state,
                &mut split,
                &mut reset_attempts,
                &mut records_since_reset,
                collected,
                BufferedPage {
                    response,
                    json_override,
                    request_id,
                    counts_page: true,
                },
            )?;
            match flow {
                PageFlow::Reread => self.continuation_confirm(window, &page_state)?,
                PageFlow::Stop => return Ok(WindowRead::Stop),
                PageFlow::Ignored => {
                    ignored = true;
                    break;
                }
                PageFlow::Done | PageFlow::Split => break,
            }
        }
        // The halves of a split window read it again from its first page. The rows a parent's
        // window gave before the split are read again with them, so only the halves' rows stay:
        // a child would otherwise read the same parent twice.
        if interval_split && window.parent {
            collected.truncate(parent_rows_before);
        }
        Ok(WindowRead::Read {
            split: interval_split,
            ignored,
        })
    }

    /// Handle one page that is held whole: decode it (unless its tree is `json_override`), pick its
    /// records out, hand them to the sink and say what the page loop does next.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_buffered_page(
        &mut self,
        window: &Window<'_>,
        interval: &mut Map<String, Value>,
        page_state: &mut PageState,
        split: &mut SplitCursor,
        reset_attempts: &mut usize,
        records_since_reset: &mut usize,
        collected: &mut super::parent_rows::ParentRows,
        page: BufferedPage,
    ) -> Result<PageFlow> {
        let Window { stream, .. } = *window;
        let BufferedPage {
            response,
            json_override,
            request_id,
            counts_page,
        } = page;
        // What the buffered page holds is charged to the run's memory budget for as long
        // as the page is handled: the response body, and the decoded tree as it is built.
        let mut page_memory: Vec<execution::MemoryPermit> = Vec::new();
        let json = if let Some(json) = json_override {
            json
        } else {
            crate::sources::failure::set_step("decode");
            let mut expanded_bytes = 0;
            // An async job's report is one file, bounded by its own (larger) limit.
            let expanded_limit = if stream.async_retriever.is_some() {
                execution::limits::async_report_bytes(self.limits, 0)
            } else {
                self.limits.response_bytes
            };
            let memory = Arc::clone(self.usage.memory());
            // The body is already here: it is counted, not waited for.
            page_memory.push(memory.acquire_forced(response.body.len())?);
            let (json, tree) = stream.decoder.decode_budgeted(
                &response.body,
                // A schema sample is the first record a stream's filter keeps, so
                // the page is read as any other is, and the run stops after it.
                self.limits.records.saturating_sub(self.usage.records()),
                expanded_limit,
                &mut expanded_bytes,
                &memory,
            )?;
            page_memory.push(tree);
            memory.note_page(false);
            json
        };
        if let Some(expected_id) = &request_id {
            let object = json.as_object().ok_or(ExecutionError::Response)?;
            if object.get("jsonrpc") != Some(&Value::String("2.0".into()))
                || object.get("id") != Some(expected_id)
                || object.get("error").is_some_and(|error| !error.is_null())
                || !object.contains_key("result")
            {
                return Err(ExecutionError::Response);
            }
        }
        crate::sources::failure::set_step("extract");
        let (extracted_records, response_item_count) = stream.extraction.extract_counted(
            &json,
            self.limits.records.saturating_sub(self.usage.records()),
        )?;
        let response_record_count = extracted_records.len();
        let last_record = extracted_records
            .last()
            .map(|record| (*record).clone())
            .unwrap_or(Value::Null);
        let view = PageView {
            json: &json,
            headers: &serde_json::to_value(&response.headers)
                .map_err(|_| ExecutionError::Response)?,
            last_record: &last_record,
            response_record_count,
        };
        crate::sources::failure::set_step("judge");
        let Delivered {
            page_records,
            record_count,
            cursor_candidate,
        } = self.deliver_records(window, interval, split, &view, extracted_records, collected)?;
        if let Some(candidate) = cursor_candidate {
            self.cursor_candidates.insert(window.index, candidate);
        }
        *records_since_reset = records_since_reset
            .checked_add(page_records)
            .ok_or(ExecutionError::Budget)?;
        if counts_page
            && !stream
                .property_chunks()
                .is_some_and(|(chunks, _)| chunks.len() > 1)
        {
            self.note_page(stream);
        }
        let _ = record_count;
        let flow = self.after_page(
            window,
            interval,
            page_state,
            split,
            reset_attempts,
            records_since_reset,
            collected,
            &PageEnd {
                json: &json,
                headers: &response.headers,
                last_record: &last_record,
                records: response_record_count,
                items: response_item_count,
            },
        )?;
        if matches!(flow, PageFlow::Done)
            || (matches!(flow, PageFlow::Stop)
                && self.sample_max_records.is_some()
                && !self.sample_truncated)
        {
            self.observe_terminal_sync_token(window, interval, &json, &response.headers)?;
        }
        Ok(flow)
    }

    /// Map one page of a selected stream's records to the destination's output, numbering
    /// them after the stream's records mapped so far. Without a mapper the records pass as is.
    pub(super) fn map_records(&mut self, index: usize, records: Vec<Value>) -> Result<Vec<Value>> {
        self.map_judged_records(index, records, Vec::new())
    }

    fn map_judged_records(
        &mut self,
        index: usize,
        records: Vec<Value>,
        originals: Vec<Value>,
    ) -> Result<Vec<Value>> {
        if !originals.is_empty() && originals.len() != records.len() {
            return Err(ExecutionError::Configuration);
        }
        let (mut records, originals) = if let Some((_, boundary)) =
            self.cursor_boundary.as_mut().filter(|(i, _)| *i == index)
            && let Some(ref cursor) = self
                .plan
                .execution_stream(index, &self.cursor_states, self.now)
                .cursor
        {
            let mut originals = originals.into_iter();
            let mut retained = Vec::new();
            let mut retained_originals = Vec::new();
            for record in records {
                let original = originals.next();
                if boundary.retain(cursor, &record, original.as_ref().unwrap_or(&record)) {
                    retained.push(record);
                    retained_originals.extend(original);
                }
            }
            (retained, retained_originals)
        } else {
            (records, originals)
        };
        // The files land before the records are mapped, and their columns join the mapped rows:
        // the raw payload a row keeps is the record as the source sent it.
        crate::sources::failure::set_step("map");
        // A worker that landed the files of its own pages sent their columns with the records.
        let (file_columns, _file_memory) =
            match super::file_landing::take_landed_files(&mut records)? {
                Some(columns) => (columns, None),
                None => self.land_files(index, &records)?,
            };
        self.note_partition_rows(index, records.len(), &file_columns);
        // Do not emit duplicate `skipped (no_url)` rows while retrying an already-owed partition.
        let (records, originals, file_columns) = if self.is_retrying_partition(index)
            && !file_columns.is_empty()
            && file_columns.len() == records.len()
        {
            let mut originals = originals.into_iter();
            let mut retained_records = Vec::new();
            let mut retained_originals = Vec::new();
            let mut retained_columns = Vec::new();
            for (record, cols) in records.into_iter().zip(file_columns) {
                let original = originals.next();
                // A row whose files name nothing but missing URLs, or no file at all, is kept
                // from the first pass already.
                let still_no_url =
                    execution::file_stage::file_states(&cols)
                        .iter()
                        .all(|(status, reason)| {
                            status == "skipped" && reason.as_deref() == Some("no_url")
                        });
                if !still_no_url {
                    retained_records.push(record);
                    retained_originals.extend(original);
                    retained_columns.push(cols);
                }
            }
            (retained_records, retained_originals, retained_columns)
        } else {
            (records, originals, file_columns)
        };
        // Nothing left to map: an empty page asks for no record context, so a run whose every
        // record was already published reserves no record metadata.
        if records.is_empty() {
            return Ok(records);
        }
        let mut originals = originals.into_iter();
        let Some(mapper) = self.plan.mapper_of(index) else {
            let mut records = records;
            for record in &mut records {
                crate::mapping::take_as_sent(record);
            }
            execution::file_stage::attach_columns(&mut records, file_columns);
            return Ok(records);
        };
        // The stream's primary key and cursor rank deduplicated rows: never nulled.
        let descriptor = self
            .plan
            .selected_stream_descriptors()
            .into_iter()
            .find(|descriptor| descriptor.source_index == index);
        let key_fields = descriptor
            .iter()
            .flat_map(|descriptor| {
                descriptor
                    .primary_key_paths
                    .iter()
                    .filter_map(|path| path.first())
                    .chain(&descriptor.cursor_field)
            })
            .map(String::as_str)
            .collect::<Vec<_>>();
        let observed_write_at = self.clock.now();
        let partition_policy = self.plan.date_partitioning_of(index);
        crate::sources::failure::set_step("record_context");
        let context = if mapper.has_metadata() || partition_policy.is_some() {
            match (descriptor.as_ref(), self.lease_supervisor.as_deref_mut()) {
                (Some(stream), Some(supervisor)) => {
                    // The context is the stream's allocation under this run's lease: it does not
                    // change within one pointer generation. Reading it is a round trip to the
                    // control store, so it is read once and again only when the generation moves
                    // (a lease renewal, which also checks the run still owns the pointer, or a
                    // checkpoint commit). A supervisor that reports no generation is asked each time.
                    let generation = supervisor.pointer_generation();
                    match (generation, self.record_contexts.get(&stream.stream_key)) {
                        (Some(now), Some((cached, context))) if *cached == now => context.clone(),
                        _ => {
                            let context =
                                supervisor.record_context(&stream.stream_key, observed_write_at)?;
                            // A reservation deferred to the run's first record writes the
                            // pointer: cache under the generation it left.
                            if let Some(generation) = supervisor.pointer_generation() {
                                self.record_contexts.insert(
                                    stream.stream_key.clone(),
                                    (generation, context.clone()),
                                );
                            }
                            context
                        }
                    }
                }
                _ => None,
            }
        } else {
            None
        };
        if mapper.has_metadata() && self.lease_supervisor.is_some() && context.is_none() {
            return Err(ExecutionError::Configuration);
        }
        if partition_policy.is_some() && context.is_none() {
            return Err(ExecutionError::Configuration);
        }
        let first_ordinal = self.mapped_record_ordinals.get(&index).copied().unwrap_or(
            usize::try_from(context.as_ref().map_or(0, |context| context.record_offset))
                .map_err(|_| ExecutionError::Budget)?,
        );
        let next_ordinal = first_ordinal
            .checked_add(records.len())
            .ok_or(ExecutionError::Budget)?;
        self.mapped_record_ordinals.insert(index, next_ordinal);
        // `schema_drift.undeclared`: the field names the records carry that no column holds are
        // counted for the commit unit, which decides when it ends. Names only, never a value.
        if self.plan.schema_drift_of(index).undeclared
            != crate::schema_drift::UndeclaredPolicy::Ignore
        {
            let undeclared = self.report.undeclared_fields.entry(index).or_default();
            for (offset, record) in records.iter().enumerate() {
                undeclared.observe(first_ordinal + offset, mapper.undeclared_fields(record));
            }
        }
        crate::sources::failure::set_step("map");
        let mut nulled = execution::NulledValues::default();
        let mapped = records
            .into_iter()
            .enumerate()
            .map(|(offset, mut record)| {
                let original = originals.next();
                // The text of a record a normalization converted, as the source sent it: the raw
                // payload keeps it. Off the record before anything else reads the record.
                let as_sent = crate::mapping::take_as_sent(&mut record);
                if let Some(policy) = partition_policy {
                    let context = context.as_ref().expect("partition context checked");
                    if let Some(original) = original.as_ref() {
                        policy
                            .prepare_mapped_record_in_place(
                                original,
                                &mut record,
                                context,
                                index,
                                first_ordinal + offset,
                            )
                            .map_err(ExecutionError::Mapping)?;
                    } else {
                        // No composition can change this row: retain the historical
                        // uncomposed partition path and its memory behavior.
                        record = policy
                            .prepare_mapped_record(&record, context, index, first_ordinal + offset)
                            .map_err(ExecutionError::Mapping)?;
                    }
                }
                let record = &record;
                let (mapped, nulled_fields) = if let Some(context) = &context {
                    mapper.map_record_with_context_as_sent(
                        index,
                        first_ordinal + offset,
                        record,
                        context,
                        &key_fields,
                        as_sent.as_deref(),
                    )
                } else {
                    mapper.map_record_with_metadata_as_sent(
                        index,
                        first_ordinal + offset,
                        record,
                        self.now,
                        &key_fields,
                        as_sent.as_deref(),
                    )
                }
                .map_err(ExecutionError::Mapping)?;
                nulled.note_row(&nulled_fields);
                Ok::<_, ExecutionError>(mapped)
            })
            .collect::<Result<Vec<Value>>>()?;
        // Values written as null are counted for the run's result, event and metrics.
        if !nulled.is_empty() {
            self.report
                .nulled_values
                .entry(index)
                .or_default()
                .merge(&nulled);
        }
        let mut mapped = mapped;
        execution::file_stage::attach_columns(&mut mapped, file_columns);
        Ok(mapped)
    }
}

/// What handing one batch of a page's records on produced.
pub(super) struct Delivered {
    /// What the record selector yielded, as the paginator counts it: the records kept
    /// plus those a split reset dropped.
    pub(super) page_records: usize,
    pub(super) record_count: usize,
    /// The stream's cursor after this batch, to adopt once the page is complete.
    pub(super) cursor_candidate: Option<Value>,
}

/// Judges a page's records one at a time: the client-side window, the record filter and the
/// transformations, and the split-reset bookkeeping.
pub(super) struct Judge<'a> {
    pub(super) stream: &'a Stream,
    pub(super) client_window:
        Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)>,
    pub(super) repair: Option<super::repair::RepairFilter<'a>>,
    pub(super) context: &'a Context<'a>,
    pub(super) view: PageView<'a>,
    pub(super) provenance: Option<(&'a Arc<execution::MemoryBudget>, usize)>,
}

impl Judge<'_> {
    /// Judge one extracted record and add it to `batch` when it is kept.
    pub(super) fn judge(
        &self,
        split: &mut SplitCursor,
        batch: &mut Batch,
        source_record: Value,
    ) -> Result<()> {
        let Self {
            stream,
            client_window,
            repair,
            context: filter_context,
            view:
                PageView {
                    json,
                    headers,
                    last_record,
                    response_record_count,
                },
            ..
        } = *self;
        if !source_record.is_object() {
            return Err(ExecutionError::Response);
        }
        let snapshot = |record: &Value| -> Result<Option<(Value, execution::MemoryPermit)>> {
            self.provenance
                .map(|(memory, limit)| {
                    let bytes = execution::limits::retained_value_bytes(record);
                    if bytes > limit {
                        memory.note_rejection();
                        return Err(ExecutionError::Budget);
                    }
                    // Include sidecar slots and permit storage as well as the original
                    // JSON tree; spare slots cover capacity growth and the temporary
                    // second sidecar when pipeline mappings filter a batch.
                    let charge = bytes.saturating_add(8 * std::mem::size_of::<Value>());
                    let permit = memory.try_acquire(charge).ok_or_else(|| {
                        memory.note_rejection();
                        ExecutionError::Budget
                    })?;
                    Ok((record.clone(), permit))
                })
                .transpose()
        };
        let splits_by_cursor = stream.cursor.is_some()
            && stream
                .paging_reset
                .as_ref()
                .is_some_and(|reset| reset.split_using_cursor);
        // Only a split reset reads the record as the API sent it, after transformations.
        let original = splits_by_cursor.then(|| source_record.clone());
        let mut record = source_record;
        let outside_range = std::cell::Cell::new(0usize);
        let keep_record = |record: &Value| -> Result<bool> {
            // A repair keeps the records of its window: one outside the range is counted, one
            // elsewhere in the range belongs to another window, and one without a date the
            // repair can read stops it, since the window it belongs to is unknown.
            if let (Some(repair), Some(cursor)) = (repair, stream.cursor.as_ref()) {
                let verdict = record
                    .get(&cursor.field)
                    .filter(|value| !value.is_null())
                    .and_then(|value| repair.judge(value))
                    .ok_or(ExecutionError::RepairCursorMissing)?;
                match verdict {
                    execution::RecordVerdict::Keep => {}
                    execution::RecordVerdict::Elsewhere => return Ok(false),
                    execution::RecordVerdict::Outside => {
                        outside_range.set(outside_range.get() + 1);
                        return Ok(false);
                    }
                }
            }
            // The client-side filter drops a record outside the window
            // before the `record_filter` condition runs; a record with no
            // readable cursor value is kept.
            if let (Some(cursor), Some((from, to))) = (stream.cursor.as_ref(), client_window)
                && let Some(value) = record.get(&cursor.field).filter(|value| !value.is_null())
                && let Ok(at) = parse_cursor_datetime(cursor, value)
                && !(from <= at && at <= to)
            {
                return Ok(false);
            }
            let Some(filter) = &stream.record_filter else {
                return Ok(true);
            };
            let page = Page {
                response: json,
                headers,
                last_record,
                record,
                last_page_size: response_record_count,
                last_page_token_value: None,
                page_size: None,
                parameters: &stream.record_filter_parameters,
            };
            // A condition reads so: a value that is not a boolean keeps
            // the record unless it is empty, zero or null
            // (`record.get('permissionLevel')`).
            Ok(crate::expression::condition_holds(
                &filter.page_value(filter_context, &page)?,
            ))
        };
        let apply_transformations = |record: &mut Value| -> Result<()> {
            for transformation in &stream.transformations {
                transformation.apply(
                    record,
                    filter_context,
                    json,
                    headers,
                    last_record,
                    response_record_count,
                )?;
            }
            Ok(())
        };
        let provenance = if stream.transform_before_filtering {
            let original = snapshot(&record)?;
            apply_transformations(&mut record)?;
            if !keep_record(&record)? {
                batch.outside_range += outside_range.get();
                return Ok(());
            }
            original
        } else {
            if !keep_record(&record)? {
                batch.outside_range += outside_range.get();
                return Ok(());
            }
            let original = snapshot(&record)?;
            apply_transformations(&mut record)?;
            original
        };
        if let (Some(reset), Some(cursor), Some(original)) =
            (&stream.paging_reset, stream.cursor.as_ref(), &original)
            && reset.split_using_cursor
        {
            let value = record
                .get(&cursor.field)
                .filter(|value| !value.is_null())
                .ok_or(ExecutionError::Response)?;
            let candidate = parse_cursor_datetime(cursor, value)?;
            let previous = split
                .last
                .as_ref()
                .map(|previous| parse_cursor_datetime(cursor, previous))
                .transpose()?;
            if previous.is_some_and(|previous| candidate < previous) {
                return Err(ExecutionError::Response);
            }
            let floor = split
                .floor
                .as_ref()
                .map(|floor| parse_cursor_datetime(cursor, floor))
                .transpose()?;
            // The paginator and the reset limit still count a dropped record,
            // as every record the selector yields is counted.
            if floor.is_some_and(|floor| candidate < floor) {
                batch.dropped_after_reset += 1;
                return Ok(());
            }
            // Keyed by what the API sent, so a transformation that stamps the
            // time of the run cannot make a re-sent record look new.
            let content: [u8; 32] = sha2::Sha256::digest(
                crate::mapping::lossless_json(original).map_err(|_| ExecutionError::Response)?,
            )
            .into();
            if floor == Some(candidate)
                && let Some(copies) = split.floor_records.get_mut(&content)
            {
                *copies -= 1;
                if *copies == 0 {
                    split.floor_records.remove(&content);
                }
                batch.dropped_after_reset += 1;
                return Ok(());
            }
            if previous != Some(candidate) {
                split.last_records.clear();
            }
            *split.last_records.entry(content).or_default() += 1;
            split.last = Some(value.clone());
        }
        batch.records.push(record);
        if let Some((original, permit)) = provenance {
            batch.originals.push(original, permit);
        }
        Ok(())
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Keep a separate original only when a partitioned row can change before mapping.
    pub(super) fn partition_requires_provenance(&self, window: &Window<'_>) -> bool {
        self.plan.date_partitioning_of(window.index).is_some()
            && !window.parent
            && matches!(self.mode, Mode::Extract)
            && (!window.stream.transformations.is_empty()
                || !matches!(
                    window.stream.schema_normalization,
                    execution::plan::SchemaNormalization::None
                ))
    }

    /// Judge, transform, map and hand on `extracted`, the records of a whole page, in order.
    pub(super) fn deliver_records(
        &mut self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
        split: &mut SplitCursor,
        view: &PageView<'_>,
        extracted: Vec<Value>,
        collected: &mut super::parent_rows::ParentRows,
    ) -> Result<Delivered> {
        let mut batch = Batch {
            records: Vec::with_capacity(extracted.len()),
            originals: OriginalSidecar::default(),
            dropped_after_reset: 0,
            outside_range: 0,
        };
        {
            let context = Context {
                config: &self.config,
                partition: window.partition,
                interval,
                state: window.state,
                now: self.now,
            };
            let judge = Judge {
                stream: window.stream,
                client_window: window.client_window,
                repair: window.repair,
                context: &context,
                view: *view,
                provenance: self
                    .partition_requires_provenance(window)
                    .then_some((self.usage.memory(), self.plan.resources.record_bytes)),
            };
            for source_record in extracted {
                judge.judge(split, &mut batch, source_record)?;
            }
        }
        self.deliver_batch(window, batch, None, collected)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/read_window/partition_provenance_tests.rs"]
mod partition_provenance_tests;
