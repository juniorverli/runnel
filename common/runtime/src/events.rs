//! Publishes a committed run's domain events to Pub/Sub. The composition root wires the
//! core's publication to the committed objects (decoded with the destination's format) and to the
//! Pub/Sub publisher. It runs after the commit, and only once the run's Iceberg snapshot, when the
//! destination declares one, is in the catalog. Its outcome is logged as one structured event and never changes the run.
use crate::budget::AfterRunBudget;
use crate::log;
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{
    CommitControlPort, MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS, ObjectRef, RunManifest,
    TerminalStatus, read_schema_document,
};
use runnel_core::events::{
    EventError, EventPublisher, EventReport, EventSpec, PublicationBudget, RowDecoder,
    publish_after_commit as publish_events,
};
use runnel_core::execution::{DestinationFormat, ExecutionError};
use runnel_core::mapping::OutputIdentity;
use runnel_pubsub::PubSubPublisher;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// Installs the Pub/Sub topic and attribute rules in the validation of a GCS destination's `events`
/// block. The GCS adapter links no message service, so a build with events calls this once beside
/// the destination registration; a build without it refuses the block as not compiled. Idempotent.
pub fn register_validation() {
    runnel_gcs::register_events_validator(runnel_pubsub::validate_events_for_pubsub);
}

/// The longest any one schema read may take.
const SCHEMA_TIMEOUT: Duration = Duration::from_secs(60);
/// The memory one object's decode may use. The events of a run are built one object at a time.
const DECODE_MEMORY_BYTES: usize = 128 * 1024 * 1024;

/// Before the run commits: records the connection's event cursor when it has none, anchored at the
/// newest committed run. Every event of this run is then covered by a later publication, even when
/// this run's publication never happens. Returns where the cursor stood, so a run that commits
/// nothing can tell whether earlier events wait. A destination without an `events` block does
/// nothing and returns `None`.
///
/// # Errors
/// The registered code of the failure, when the baseline cannot be recorded. The run must not start,
/// because its events could not be covered; nothing was committed.
pub fn prepare_run<C: CommitControlPort>(
    control: &mut C,
    connection_id: &str,
    destination_bytes: &[u8],
) -> Result<Option<runnel_core::events::CursorBefore>, &'static str> {
    let Some(destination) = runnel_core::destinations::destination_document(destination_bytes)
    else {
        return Ok(None);
    };
    if destination.get("events").is_none() {
        return Ok(None);
    }
    // The block is checked before the store is touched: a refused block costs no effect at all.
    if let Err(errors) = EventSpec::from_destination(&destination) {
        return Err(errors
            .first()
            .map_or("RNL-DESTINATION-EVENTS-INVALID", |error| error.code));
    }
    runnel_core::events::prepare_run(control, connection_id)
        .map(Some)
        .map_err(runnel_core::events::EventError::code)
}

/// Publishes the run's events when the destination declares an `events` block and the run committed.
/// Logs the outcome as one `runnel_events_publication` event; a failure leaves the events pending for
/// the next successful run. `durable_through` is the newest run whose Iceberg snapshot is in the catalog, or
/// `None` when every committed run is durable: no event goes out for a run after it. Returns how
/// many events were published.
pub fn publish_after_commit<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    durable_through: Option<&str>,
) -> u64 {
    publish_after_commit_within(
        control,
        loaded,
        manifest,
        run_id,
        durable_through,
        AfterRunBudget::unbounded(),
    )
}

/// [`publish_after_commit`] that ends by `budget`: no control-store read or Pub/Sub request
/// outlasts it, and the events not sent by then wait for the next run. A publication that gets no
/// budget makes no call.
pub fn publish_after_commit_within<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    durable_through: Option<&str>,
    budget: AfterRunBudget,
) -> u64 {
    if budget.is_exhausted() {
        log::emit(&pending_event(run_id, crate::flat_parts::BUDGET_EXHAUSTED));
        return 0;
    }
    let mut publisher = PubSubPublisher::production();
    publish_after_commit_with(
        &mut budget.bound(control),
        loaded,
        manifest,
        run_id,
        durable_through,
        &mut budget.bound(&mut publisher),
    )
}

/// [`publish_after_commit`] using caller-supplied `publisher` (production uses Pub/Sub; tests
/// pass an in-memory publisher).
pub fn publish_after_commit_with<C: CommitControlPort, P: EventPublisher>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    durable_through: Option<&str>,
    publisher: &mut P,
) -> u64 {
    if manifest.status != TerminalStatus::Succeeded {
        return 0;
    }
    let Some(destination) =
        runnel_core::destinations::destination_document(&loaded.destination_bytes)
    else {
        return 0;
    };
    let spec = match EventSpec::from_destination(&destination) {
        Ok(Some(spec)) => spec,
        Ok(None) => return 0,
        Err(_) => {
            eprintln!("events: the destination's events block is invalid; no event was published");
            return 0;
        }
    };
    let format = match destination.get("format").and_then(Value::as_str) {
        Some("avro") => DestinationFormat::Avro,
        Some("parquet") => DestinationFormat::Parquet,
        Some("csv") => DestinationFormat::Csv,
        Some("orc") => DestinationFormat::Orc,
        _ => {
            eprintln!(
                "events: the destination's format is not avro, parquet, csv or orc; no event was published"
            );
            return 0;
        }
    };
    let mut rows = CommittedRows {
        connection_id: loaded.connection_id.clone(),
        format,
        schemas: BTreeMap::new(),
    };
    let report = publish_events(
        control,
        publisher,
        &mut rows,
        &spec,
        &loaded.connection_id,
        PublicationBudget::default(),
        durable_through,
    );
    let mut event = publication_event(run_id, &report);
    event["connection_id"] = serde_json::json!(loaded.connection_id);
    log::emit(&event);
    report.published
}

/// What announcing a domain event did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announced {
    /// The destination declares no `events` block: nothing is sent, and that is no failure.
    NotConfigured,
    /// The message was accepted by the topic.
    Sent,
}

/// Announces a domain event that is not one committed row's, through the destination's `events`
/// block: the same topic, the same CloudEvents `source` and the same publisher as the rows' events.
/// The event identity is derived from the event type, `key` and `version` (`event_id`), so a repeat
/// of the same announcement carries the same `ce-id`. Logs the outcome as one `runnel_domain_event`
/// event.
///
/// # Errors
/// `EventError` when the block is invalid or the topic does not take the message. Nothing is retried
/// beyond what the publisher does itself.
pub fn announce_with<P: EventPublisher>(
    loaded: &ValidatedConfiguration,
    event_type: &str,
    key: &str,
    version: &str,
    data: &Value,
    publisher: &mut P,
) -> Result<Announced, EventError> {
    let Some(destination) =
        runnel_core::destinations::destination_document(&loaded.destination_bytes)
    else {
        return Ok(Announced::NotConfigured);
    };
    let spec = match EventSpec::from_destination(&destination) {
        Ok(Some(spec)) => spec,
        Ok(None) => return Ok(Announced::NotConfigured),
        Err(_) => return Err(EventError::RowInvalid),
    };
    let id = runnel_core::events::event_id(event_type, key, version);
    let message = spec.domain_message(event_type, &id, data)?;
    let outcome = publisher
        .publish(spec.topic(), std::slice::from_ref(&message))
        .map_err(EventError::Publish);
    log::emit(&serde_json::json!({
        "severity": if outcome.is_ok() { "INFO" } else { "WARNING" },
        "message": "runnel_domain_event",
        "connection_id": loaded.connection_id,
        "event_type": event_type,
        "published": outcome.is_ok(),
        "error_code": outcome.as_ref().err().map(|error| error.code()),
    }));
    outcome.map(|()| Announced::Sent)
}

/// [`announce_with`] over the production Pub/Sub publisher.
///
/// # Errors
/// As [`announce_with`].
pub fn announce(
    loaded: &ValidatedConfiguration,
    event_type: &str,
    key: &str,
    version: &str,
    data: &Value,
) -> Result<Announced, EventError> {
    announce_with(
        loaded,
        event_type,
        key,
        version,
        data,
        &mut PubSubPublisher::production(),
    )
}

/// The event a run logs while its Iceberg snapshot is not in the catalog: its events wait for the snapshot,
/// and the next successful run publishes them. It carries the same name as a publication and `pending` set.
pub fn pending_event(run_id: &str, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "severity": "WARNING",
        "message": "runnel_events_publication",
        "run_id": run_id,
        "pending": true,
        "reason": reason,
    })
}

/// The event a publication logs: the published count, the skipped rows with the first reason, the work
/// still pending as an upper bound, the run the cursor names and the code of any failure. Severity is
/// `WARNING` when a row was skipped or the publication stopped, so an operator alerts on it.
pub fn publication_event(run_id: &str, report: &EventReport) -> serde_json::Value {
    let severity = if report.error.is_some() || report.skipped > 0 {
        "WARNING"
    } else {
        "INFO"
    };
    let mut event = serde_json::json!({
        "severity": severity,
        "message": "runnel_events_publication",
        "run_id": run_id,
        "published": report.published,
        "skipped": report.skipped,
        "skip_reason": report.skip_reason.map(EventError::code),
        "pending_runs": report.pending_runs,
        "pending_rows": report.pending_rows,
        "pending": false,
        "cursor_run_id": report.cursor_run_id,
        "error_code": report.error.map(EventError::code),
        "error_object": report.error_object,
        "error_run_id": report.error_run,
        // Where the publication resumed inside a run that an earlier publication left partly sent.
        "resumed_from": report.resumed_from.as_ref().map(|position| serde_json::json!({
            "run_id": position.run_id,
            "object": position.object,
            "row": position.row,
        })),
    });
    // The operator's next step is named only when the publication stopped, so a clean event keeps its shape.
    if let Some(error) = report.error {
        event["operator_action"] = failure_note(error).into();
    }
    event
}

/// The event error of a failed decode. A decode that runs over its memory, row or byte budget is
/// `ObjectTooLarge`, so the log names an object that is too big rather than one that is corrupt. A decode the
/// format refuses as unsupported is `SchemaMismatch`: the object's columns are not the stream's current schema.
fn decode_error(error: ExecutionError) -> EventError {
    match error {
        ExecutionError::Budget => EventError::ObjectTooLarge,
        ExecutionError::Unsupported => EventError::SchemaMismatch,
        _ => EventError::DecodeFailed,
    }
}

/// What the operator does next after a publication stopped on `error`. An invalid cursor blocks
/// every later publication until someone repairs it, so it never heals by itself.
fn failure_note(error: EventError) -> &'static str {
    match error {
        EventError::CursorInvalid => {
            "An operator must repair the event cursor, and nothing is published until then."
        }
        EventError::SchemaMismatch => {
            "Restore the schema the named run committed with, or move the event cursor past that run to skip its events. Nothing at or after that run is published until then."
        }
        EventError::StreamRemoved => {
            "Restore the stream to the connection, or move the event cursor past the named run to skip its events. Nothing at or after that run is published until then."
        }
        EventError::CursorPositionStale => {
            "The cursor's position no longer matches the named run. Remove the position from the event cursor to publish the run again, or move run_id to the named run to skip its events. Nothing is published until then."
        }
        _ => "The next successful run publishes the pending events.",
    }
}

/// Decodes each committed object of the connection with the destination's format. A stream's schema
/// is read from the control store once, under the identity its view names.
struct CommittedRows {
    connection_id: String,
    format: DestinationFormat,
    schemas: BTreeMap<String, Value>,
}

const EVENTS_DECODE_BATCH_SIZE: usize = 1024;

impl CommittedRows {
    fn ensure_schema<C: CommitControlPort + ?Sized>(
        &mut self,
        control: &mut C,
        identity: &OutputIdentity,
    ) -> Result<(), EventError> {
        if !self.schemas.contains_key(&identity.schema) {
            let schema = read_schema_document(
                control,
                &self.connection_id,
                &identity.schema,
                SCHEMA_TIMEOUT,
            )
            .map_err(|_| EventError::ReadFailed)?
            .ok_or(EventError::DecodeFailed)?;
            self.schemas.insert(identity.schema.clone(), schema);
        }
        Ok(())
    }
}

impl<C: CommitControlPort> RowDecoder<C> for CommittedRows {
    fn prepare(&mut self, control: &mut C, identity: &OutputIdentity) -> Result<(), EventError> {
        self.ensure_schema(control, identity)
    }

    fn decode_batches(
        &mut self,
        _stream: &str,
        identity: &OutputIdentity,
        _object: &ObjectRef,
        bytes: &[u8],
        on_batch: &mut dyn FnMut(&[Value]) -> Result<(), EventError>,
    ) -> Result<bool, EventError> {
        let schema = self
            .schemas
            .get(&identity.schema)
            .ok_or(EventError::DecodeFailed)?;
        let mut callback_error: Option<EventError> = None;
        let decode_result = runnel_formats::decode_committed_records_batched(
            self.format,
            bytes,
            schema,
            identity,
            MAX_OBJECT_BYTES,
            MAX_OBJECT_RECORDS,
            DECODE_MEMORY_BYTES,
            EVENTS_DECODE_BATCH_SIZE,
            |batch| {
                if let Err(err) = on_batch(batch) {
                    callback_error = Some(err);
                    return Err(ExecutionError::Sink);
                }
                Ok(())
            },
        );
        if let Some(err) = callback_error {
            return Err(err);
        }
        decode_result.map(|()| true).map_err(decode_error)
    }

    fn rows(
        &mut self,
        control: &mut C,
        _stream: &str,
        identity: &OutputIdentity,
        _object: &ObjectRef,
        bytes: &[u8],
    ) -> Result<Vec<Value>, EventError> {
        self.ensure_schema(control, identity)?;
        let schema = self
            .schemas
            .get(&identity.schema)
            .ok_or(EventError::DecodeFailed)?;
        runnel_formats::decode_committed_records(
            self.format,
            bytes,
            schema,
            identity,
            MAX_OBJECT_BYTES,
            MAX_OBJECT_RECORDS,
            DECODE_MEMORY_BYTES,
        )
        .map_err(decode_error)
    }
}

#[cfg(test)]
#[path = "../tests/unit/events/tests.rs"]
mod tests;
