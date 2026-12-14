//! Where a run's Iceberg tables are and what they hold: the table settings of the destination
//! document, the selected streams with the table each publishes to, the schema and location of
//! each table, and the partition day of a data file.
//!
//! A plain `iceberg.table` is the table of the one selected stream. A `{stream}` template gives each
//! selected stream a table of its own in the namespace, with its own schema, field IDs and snapshot.
use chrono::NaiveDate;
use runnel_core::ValidatedConfiguration;
use runnel_core::date_partitioning::{DatePartitionPolicy, PartitionDate};
use runnel_iceberg::TableSettings;
use runnel_iceberg::contract::{table_names, with_control_columns};
use runnel_iceberg::publish::PublishError;
use serde_json::Value;

/// Where the table is and what it holds, from the destination document.
pub(super) fn settings(loaded: &ValidatedConfiguration) -> Result<TableSettings, String> {
    let destination = runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .ok_or_else(|| "destination unreadable".to_owned())?;
    TableSettings::from_destination(&destination)
}

/// One selected stream of an Iceberg run: where the pointer keeps it, which writer index and name it
/// has, and the table it publishes to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamTarget {
    /// The stream's key in the commit pointer.
    pub key: String,
    /// The stream's index in the source, which the writer's columns are keyed by.
    pub source_index: usize,
    /// The stream's name: what `stream_schemas` and the table template are keyed by.
    pub name: String,
    pub table: String,
}

/// The code a refused table name carries. The registry names it as the identifier rule.
const TABLE_NAME_CODE: &str = "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID";

/// The selected streams in declaration order, each with its table. A table name that cannot be made,
/// or that two streams share, is refused here, so the run stops before any request.
pub(super) fn stream_targets(
    loaded: &ValidatedConfiguration,
    settings: &TableSettings,
) -> Result<Vec<StreamTarget>, String> {
    let discovered = loaded.plan.discover_streams_by_index();
    let streams = loaded.plan.selected_stream_descriptors();
    let names = streams
        .iter()
        .map(|stream| {
            discovered
                .get(&stream.source_index)
                .map(|stream| stream.name.clone())
                .ok_or_else(|| "selected stream unknown".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let tables = table_names(&settings.table, &names)
        .map_err(|error| format!("{TABLE_NAME_CODE} at /iceberg/table: {}", error.message()))?;
    Ok(streams
        .into_iter()
        .zip(names)
        .zip(tables)
        .map(|((stream, name), table)| StreamTarget {
            key: stream.stream_key,
            source_index: stream.source_index,
            name,
            table,
        })
        .collect())
}

/// The date partition policy of the destination, or `None` for a destination that does not partition.
pub(super) fn date_partition_policy(
    destination: &Value,
) -> Result<Option<DatePartitionPolicy>, String> {
    match destination.get("date_partitioning") {
        Some(value) => DatePartitionPolicy::from_configuration(value)
            .map(Some)
            .map_err(|_| "date_partitioning unreadable".to_owned()),
        None => Ok(None),
    }
}

/// The JSON schema of one stream's table, as the run's sink writes its records: the stream's own schema when the
/// destination has one for its name, else the destination's; the partition day when the destination partitions;
/// and the control columns of the destination's column profile. The run and the publication both use it, so the
/// table the run creates and the table the publication commits to have one schema.
pub(super) fn stream_table_schema(
    destination: &Value,
    settings: &TableSettings,
    stream_name: &str,
    partition: Option<&DatePartitionPolicy>,
) -> Result<Value, String> {
    let stream_schema = destination
        .get("stream_schemas")
        .and_then(|schemas| schemas.get(stream_name))
        .unwrap_or(&settings.schema);
    let json_schema = match partition {
        Some(policy) => policy
            .output_schema(stream_schema)
            .map_err(|_| "date partition schema".to_owned())?,
        None => stream_schema.clone(),
    };
    Ok(with_control_columns(&json_schema))
}

/// The location a stream's table is created at: the document's `table_location` for a plain table, and that
/// location's child named after the table for a template's table. `None` when the document gives none.
pub(super) fn table_location(settings: &TableSettings, target: &StreamTarget) -> Option<String> {
    match (&settings.table_location, settings.table == target.table) {
        (Some(location), true) => Some(location.clone()),
        (Some(location), false) => Some(format!(
            "{}/{}",
            location.trim_end_matches('/'),
            target.table
        )),
        (None, _) => None,
    }
}

/// The partition day of an object path: the day of its one `partition_date=` segment. A path without
/// exactly one such segment, or with a date that is not canonical, fails the publication as `Invalid`.
pub(super) fn partition_day(path: &str) -> Result<i32, String> {
    let invalid = || PublishError::Invalid.code().to_owned();
    let mut segments = path
        .split('/')
        .filter(|segment| segment.starts_with("partition_date="));
    let (Some(segment), None) = (segments.next(), segments.next()) else {
        return Err(invalid());
    };
    let date = PartitionDate::parse_path_segment(segment).ok_or_else(invalid)?;
    let day = NaiveDate::parse_from_str(&date.column_value(), "%Y-%m-%d").map_err(|_| invalid())?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(invalid)?;
    i32::try_from((day - epoch).num_days()).map_err(|_| invalid())
}
